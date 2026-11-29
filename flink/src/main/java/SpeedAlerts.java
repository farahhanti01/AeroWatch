import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

public class SpeedAlerts {
    private static final String RULE_ID = "high_speed";

    private static final MapStateDescriptor<String, Double> THRESHOLDS =
        new MapStateDescriptor<>("speed-thresholds", String.class, Double.class);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> rules = KafkaSource.<String>builder()
            .setBootstrapServers("kafka:9092")
            .setTopics("aerowatch.public.alert_rules")
            .setGroupId("aerowatch-flink-rules")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        KafkaSource<String> observations = KafkaSource.<String>builder()
            .setBootstrapServers("kafka:9092")
            .setTopics("opensky.states.raw", "opensky.states.alert-test")
            .setGroupId("aerowatch-flink-observations")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        var ruleUpdates = env.fromSource(
            rules, WatermarkStrategy.noWatermarks(), "Debezium alert_rules"
        ).broadcast(THRESHOLDS);

        env.fromSource(
            observations, WatermarkStrategy.noWatermarks(), "OpenSky observations"
        )
        .connect(ruleUpdates)
        .process(new ApplyThreshold())
        .print();

        env.execute("AeroWatch - Alertes dynamiques");
    }

    public static class ApplyThreshold
            extends BroadcastProcessFunction<String, String, String> {
        private transient ObjectMapper mapper;

        private JsonNode parse(String message) throws Exception {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper.readTree(message);
        }

        @Override
        public void processBroadcastElement(
                String message, Context context, Collector<String> out
        ) throws Exception {
            if (message == null || message.isBlank()) {
                return;
            }

            JsonNode payload = parse(message).path("payload");
            JsonNode rule = payload.path("after");
            JsonNode threshold = rule.path("threshold_mps");

            if (RULE_ID.equals(rule.path("rule_id").asText()) && threshold.isNumber()) {
                context.getBroadcastState(THRESHOLDS)
                    .put(RULE_ID, threshold.asDouble());
                out.collect("REGLE ACTIVE : " + threshold.asDouble() + " m/s");
            }
        }

        @Override
        public void processElement(
                String message, ReadOnlyContext context, Collector<String> out
        ) throws Exception {
            Double threshold = context.getBroadcastState(THRESHOLDS).get(RULE_ID);
            JsonNode state = parse(message).path("state");
            JsonNode speed = state.path(9);

            if (threshold == null || !speed.isNumber()) {
                return;
            }

            double speedMps = speed.asDouble();
            boolean alert = speedMps > threshold;
            out.collect(
                (alert ? "ALERTE" : "OK")
                + " | avion=" + state.path(0).asText()
                + " | vitesse=" + speedMps
                + " | seuil=" + threshold
            );
        }
    }
}