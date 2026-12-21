import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerRecord;

public class SpeedAlerts {
    private static final String RULE_ID = "high_speed";
    // Keep previously emitted keys across completed windows and checkpoint restores.
    // The event-time watermark still rejects older events during normal operation.
    private static final long DEDUP_RETENTION_MS = Duration.ofHours(24).toMillis();
    private static final MapStateDescriptor<String, Double> THRESHOLDS =
        new MapStateDescriptor<>("speed-thresholds", String.class, Double.class);
    private static final OutputTag<String> INVALID_OBSERVATIONS = new OutputTag<String>("invalid-observations") {};
    private static final OutputTag<String> LATE_OBSERVATIONS = new OutputTag<String>("late-observations") {};
    private static final OutputTag<String> INVALID_RULES = new OutputTag<String>("invalid-rules") {};
    private static final OutputTag<String> ALERTS = new OutputTag<String>("alerts") {};

    public static void main(String[] args) throws Exception {
        String bootstrap = setting("AEROWATCH_KAFKA_BOOTSTRAP", "kafka:9092");
        String rawTopic = setting("AEROWATCH_RAW_TOPIC", "opensky.states.raw");
        String rulesTopic = setting("AEROWATCH_RULES_TOPIC", "aerowatch.public.alert_rules");
        String prefix = setting("AEROWATCH_OUTPUT_PREFIX", "aviation");
        String group = setting("AEROWATCH_FLINK_GROUP", "aerowatch-flink-v2");
        String origin = setting("AEROWATCH_INPUT_ORIGIN", "raw_topic");
        String checkpointDir = setting("AEROWATCH_FLINK_CHECKPOINT_DIR", "file:///opt/flink/state/production");
        long latenessSeconds = Long.parseLong(setting("AEROWATCH_WATERMARK_SECONDS", "30"));
        if (latenessSeconds < 0) throw new IllegalArgumentException("Watermark delay must be non-negative");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(120_000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2_000);
        env.getCheckpointConfig().setCheckpointStorage(checkpointDir);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Time.seconds(5)));

        var rules = source(bootstrap, rulesTopic, group + "-rules", OffsetsInitializer.earliest());
        var start = "earliest".equals(setting("AEROWATCH_RAW_OFFSET", "latest"))
            ? OffsetsInitializer.earliest() : OffsetsInitializer.latest();
        var observations = source(bootstrap, rawTopic, group + "-observations", start);

        var updates = env.fromSource(rules, WatermarkStrategy.noWatermarks(), "Debezium rules")
            .uid("rules-source").broadcast(THRESHOLDS);
        var parsed = env.fromSource(observations, WatermarkStrategy.noWatermarks(), "OpenSky raw")
            .uid("raw-source")
            .process(new ParseObservations(origin)).name("Validate raw observation").uid("parse-observation");

        // Assign event timestamps only after validating the OpenSky state vector.
        var timed = parsed.assignTimestampsAndWatermarks(
            WatermarkStrategy.<FlightEvents.Observation>forBoundedOutOfOrderness(Duration.ofSeconds(latenessSeconds))
                .withTimestampAssigner((observation, previousTimestamp) -> observation.eventTimeMs())
                .withIdleness(Duration.ofSeconds(60)))
            .name("OpenSky event time").uid("observation-watermark");
        var unique = timed.keyBy(FlightEvents.Observation::id)
            .process(new Deduplicate()).name("Deduplicate and route late observations").uid("observation-dedup");

        var decisions = unique.connect(updates).process(new ApplyThreshold(origin))
            .name("Dynamic threshold").uid("dynamic-threshold");
        decisions.sinkTo(sink(bootstrap, prefix + ".flights.enriched"))
            .name("Enriched Kafka").uid("enriched-sink");
        decisions.getSideOutput(ALERTS).sinkTo(sink(bootstrap, prefix + ".alerts"))
            .name("Alert Kafka").uid("alert-sink");

        // Windows branch from the observation stream before CDC broadcast so that
        // idle rule updates cannot hold back observation watermarks.
        DataStream<String> windows = trafficWindows(unique, 5, origin)
            .union(trafficWindows(unique, 15, origin), trafficWindows(unique, 60, origin));
        windows.sinkTo(sink(bootstrap, prefix + ".traffic.windows"))
            .name("Traffic windows Kafka").uid("windows-sink");

        parsed.getSideOutput(INVALID_OBSERVATIONS)
            .union(unique.getSideOutput(LATE_OBSERVATIONS), decisions.getSideOutput(INVALID_RULES))
            .sinkTo(sink(bootstrap, prefix + ".dlq")).name("DLQ Kafka").uid("dlq-sink");
        env.execute("AeroWatch - Alertes dynamiques et fenêtres");
    }

    private static String setting(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static KafkaSource<FlightEvents.RawRecord> source(
            String bootstrap, String topic, String group, OffsetsInitializer offsets) {
        return KafkaSource.<FlightEvents.RawRecord>builder()
            .setBootstrapServers(bootstrap)
            .setTopics(topic)
            .setGroupId(group)
            .setStartingOffsets(offsets)
            .setDeserializer(new FlightEvents.RecordDeserializer())
            .build();
    }

    private static KafkaSink<String> sink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
            .setBootstrapServers(bootstrap)
            .setRecordSerializer(new EventSerializer(topic))
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build();
    }

    private static class EventSerializer implements KafkaRecordSerializationSchema<String> {
        private final String topic;

        EventSerializer(String topic) { this.topic = topic; }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(String event, KafkaSinkContext context, Long timestamp) {
            try {
                JsonNode json = FlightEvents.JSON.readTree(event);
                byte[] key = json.path("event_id").asText().getBytes(StandardCharsets.UTF_8);
                return new ProducerRecord<>(topic, key, event.getBytes(StandardCharsets.UTF_8));
            } catch (IOException exception) {
                throw new IllegalStateException("Internal event serialization failed", exception);
            }
        }
    }

    public static class ParseObservations extends ProcessFunction<FlightEvents.RawRecord, FlightEvents.Observation> {
        private final String origin;

        ParseObservations(String origin) { this.origin = origin; }

        @Override
        public void processElement(FlightEvents.RawRecord raw, Context context,
                Collector<FlightEvents.Observation> out) {
            try {
                out.collect(FlightEvents.parseObservation(raw, origin));
            } catch (IOException exception) {
                context.output(INVALID_OBSERVATIONS, FlightEvents.deadLetter(raw, origin, "INVALID_JSON"));
            } catch (IllegalArgumentException exception) {
                context.output(INVALID_OBSERVATIONS, FlightEvents.deadLetter(raw, origin, exception.getMessage()));
            }
        }
    }

    public static class Deduplicate extends KeyedProcessFunction<String, FlightEvents.Observation, FlightEvents.Observation> {
        private transient ValueState<Boolean> seen;
        private transient Counter duplicateKeys;
        private transient Counter expiredKeys;

        @Override
        public void open(Configuration parameters) {
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen-observation", Boolean.class));
            duplicateKeys = getRuntimeContext().getMetricGroup().counter("aerowatch_duplicate_keys");
            expiredKeys = getRuntimeContext().getMetricGroup().counter("aerowatch_expired_keys");
        }

        @Override
        public void processElement(FlightEvents.Observation observation, Context context,
                Collector<FlightEvents.Observation> out) throws Exception {
            if (isLate(observation.eventTimeMs(), context.timerService().currentWatermark())) {
                context.output(LATE_OBSERVATIONS,
                    FlightEvents.deadLetter(observation.raw, observation.origin, "LATE_EVENT"));
                return;
            }
            if (!Boolean.TRUE.equals(seen.value())) {
                seen.update(true);
                context.timerService().registerEventTimeTimer(
                    observation.eventTimeMs() + DEDUP_RETENTION_MS);
                out.collect(observation);
            } else {
                duplicateKeys.inc();
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context,
                Collector<FlightEvents.Observation> out) throws Exception {
            seen.clear();
            expiredKeys.inc();
        }
    }

    static boolean isLate(long timestamp, long watermark) {
        return timestamp <= watermark;
    }

    public static class ApplyThreshold
            extends BroadcastProcessFunction<FlightEvents.Observation, FlightEvents.RawRecord, String> {
        private final String origin;

        ApplyThreshold(String origin) { this.origin = origin; }

        @Override
        public void processBroadcastElement(FlightEvents.RawRecord raw, Context context,
                Collector<String> out) throws Exception {
            FlightEvents.RuleChange change;
            try {
                change = FlightEvents.parseRule(raw);
            } catch (IOException exception) {
                context.output(INVALID_RULES, FlightEvents.deadLetter(raw, origin, "INVALID_CDC_JSON"));
                return;
            } catch (IllegalArgumentException exception) {
                context.output(INVALID_RULES, FlightEvents.deadLetter(raw, origin, exception.getMessage()));
                return;
            }
            if (change.operation == FlightEvents.RuleOperation.UPSERT) {
                context.getBroadcastState(THRESHOLDS).put(change.ruleId, change.threshold);
                System.out.println("REGLE ACTIVE : " + change.threshold + " m/s | " + change.ruleId);
            } else if (change.operation == FlightEvents.RuleOperation.DELETE) {
                context.getBroadcastState(THRESHOLDS).remove(change.ruleId);
                System.out.println("REGLE SUPPRIMEE : " + change.ruleId);
            }
        }

        @Override
        public void processElement(FlightEvents.Observation observation, ReadOnlyContext context,
                Collector<String> out) throws Exception {
            Double threshold = context.getBroadcastState(THRESHOLDS).get(RULE_ID);
            var event = FlightEvents.observationEvent(observation, threshold, "enriched");
            out.collect(event.toString());
            if ("ALERT".equals(FlightEvents.decision(observation.speed, threshold))) {
                context.output(ALERTS, FlightEvents.observationEvent(observation, threshold, "alert").toString());
            }
            // Keep the operational diagnostic in TaskManager logs.
            System.out.println(event.path("decision").asText() + " | avion=" + observation.icao24
                + " | vitesse=" + observation.speed + " | seuil=" + threshold);
        }
    }

    private static DataStream<String> trafficWindows(DataStream<FlightEvents.Observation> unique, int minutes, String origin) {
        return unique.keyBy(FlightEvents.Observation::zone)
            .window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.minutes(minutes)))
            .aggregate(new TrafficAggregate(), new FormatWindow(minutes, origin))
            .name("Traffic " + minutes + " min").uid("window-" + minutes);
    }

    public static class TrafficAggregate implements AggregateFunction<
            FlightEvents.Observation, FlightEvents.TrafficStats, FlightEvents.TrafficStats> {
        @Override public FlightEvents.TrafficStats createAccumulator() { return new FlightEvents.TrafficStats(); }
        @Override public FlightEvents.TrafficStats add(FlightEvents.Observation observation, FlightEvents.TrafficStats stats) {
            stats.add(observation);
            return stats;
        }
        @Override public FlightEvents.TrafficStats getResult(FlightEvents.TrafficStats stats) { return stats; }
        @Override public FlightEvents.TrafficStats merge(FlightEvents.TrafficStats left, FlightEvents.TrafficStats right) {
            return left.merge(right);
        }
    }

    public static class FormatWindow extends ProcessWindowFunction<FlightEvents.TrafficStats, String, String, TimeWindow> {
        private final int minutes;
        private final String origin;

        FormatWindow(int minutes, String origin) {
            this.minutes = minutes;
            this.origin = origin;
        }

        @Override
        public void process(String zone, Context context, Iterable<FlightEvents.TrafficStats> elements,
                Collector<String> out) {
            out.collect(elements.iterator().next().event(zone, context.window().getStart(),
                context.window().getEnd(), minutes, origin).toString());
        }
    }
}
