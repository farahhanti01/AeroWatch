import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Kafka envelopes and contracts shared by the Flink operators. */
public final class FlightEvents {
    static final ObjectMapper JSON = new ObjectMapper();

    private FlightEvents() {}

    public static class RawRecord {
        public String topic;
        public int partition;
        public long offset;
        public long kafkaTimestamp;
        public String key;
        public String value;

        public RawRecord() {}

        public String sourceId() {
            return topic + ":" + partition + ":" + offset;
        }
    }

    /** Preserve Kafka tombstones and source metadata instead of decoding null with SimpleStringSchema. */
    public static class RecordDeserializer implements KafkaRecordDeserializationSchema<RawRecord> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<RawRecord> out) {
            RawRecord raw = new RawRecord();
            raw.topic = record.topic();
            raw.partition = record.partition();
            raw.offset = record.offset();
            raw.kafkaTimestamp = record.timestamp();
            raw.key = decode(record.key());
            raw.value = decode(record.value());
            out.collect(raw);
        }

        private static String decode(byte[] value) {
            return value == null ? null : new String(value, StandardCharsets.UTF_8);
        }

        @Override
        public TypeInformation<RawRecord> getProducedType() {
            return TypeInformation.of(RawRecord.class);
        }
    }

    public static class Observation {
        public String icao24;
        public String callsign;
        public long positionTime;
        public Long snapshotTime;
        public double latitude;
        public double longitude;
        public Double altitude;
        public Double speed;
        public Double heading;
        public String origin;
        public RawRecord raw;

        public Observation() {}

        public String id() { return icao24 + ":" + positionTime; }
        public long eventTimeMs() { return positionTime * 1000; }
        public String zone() { return (int) Math.floor(latitude) + ":" + (int) Math.floor(longitude); }
    }

    static Observation parseObservation(RawRecord raw, String origin) throws IOException {
        if (raw.value == null) {
            throw new IllegalArgumentException("NULL_OBSERVATION");
        }
        JsonNode root = JSON.readTree(raw.value);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("INVALID_OBSERVATION_JSON");
        }
        JsonNode state = root.path("state");
        if (!state.isArray() || state.size() < 10) {
            throw new IllegalArgumentException("INVALID_STATE_VECTOR");
        }
        String icao = state.path(0).asText("").trim().toLowerCase(Locale.ROOT);
        if (!icao.matches("[0-9a-f]{6}")) {
            throw new IllegalArgumentException("INVALID_ICAO24");
        }
        JsonNode positionTime = state.path(3);
        if (!positionTime.isIntegralNumber() || !positionTime.canConvertToLong()
                || positionTime.longValue() <= 0 || positionTime.longValue() > 253402300799L) {
            throw new IllegalArgumentException("INVALID_POSITION_TIME");
        }
        Double latitude = number(state.path(6));
        Double longitude = number(state.path(5));
        if (latitude == null || longitude == null || Math.abs(latitude) > 90 || Math.abs(longitude) > 180) {
            throw new IllegalArgumentException("INVALID_COORDINATES");
        }
        Observation observation = new Observation();
        observation.icao24 = icao;
        observation.callsign = state.path(1).isTextual() ? state.path(1).textValue().trim() : null;
        observation.positionTime = positionTime.longValue();
        observation.snapshotTime = root.path("time").isIntegralNumber() ? root.path("time").longValue() : null;
        observation.latitude = latitude;
        observation.longitude = longitude;
        observation.altitude = number(state.path(7));
        observation.speed = number(state.path(9));
        observation.heading = number(state.path(10));
        if (observation.speed != null && observation.speed < 0) {
            throw new IllegalArgumentException("INVALID_SPEED");
        }
        observation.origin = origin;
        observation.raw = raw;
        return observation;
    }

    private static Double number(JsonNode node) {
        if (node.isNull() || node.isMissingNode()) return null;
        if (!node.isNumber() || !Double.isFinite(node.doubleValue())) {
            throw new IllegalArgumentException("INVALID_NUMERIC_FIELD");
        }
        return node.doubleValue();
    }

    enum RuleOperation { UPSERT, DELETE, IGNORE }

    static class RuleChange {
        final RuleOperation operation;
        final String ruleId;
        final Double threshold;

        RuleChange(RuleOperation operation, String ruleId, Double threshold) {
            this.operation = operation;
            this.ruleId = ruleId;
            this.threshold = threshold;
        }
    }

    static RuleChange parseRule(RawRecord raw) throws IOException {
        if (raw.value == null) {
            // Debezium sends a tombstone after DELETE. Also handle a compacted
            // topic where only the keyed tombstone remains.
            String id = ruleKey(raw.key);
            return new RuleChange(id.isEmpty() ? RuleOperation.IGNORE : RuleOperation.DELETE, id, null);
        }
        JsonNode root = JSON.readTree(raw.value);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("INVALID_CDC_JSON");
        }
        JsonNode payload = root.has("payload") ? root.path("payload") : root;
        if (payload.isNull()) {
            String id = ruleKey(raw.key);
            return new RuleChange(id.isEmpty() ? RuleOperation.IGNORE : RuleOperation.DELETE, id, null);
        }
        String operation = payload.path("op").asText();
        if ("d".equals(operation)) {
            String id = payload.path("before").path("rule_id").asText("");
            if (id.isBlank()) id = ruleKey(raw.key);
            if (id.isBlank()) throw new IllegalArgumentException("MISSING_DELETED_RULE_ID");
            return new RuleChange(RuleOperation.DELETE, id, null);
        }
        if ("r".equals(operation) || "c".equals(operation) || "u".equals(operation)) {
            JsonNode after = payload.path("after");
            String id = after.path("rule_id").asText("");
            Double threshold = number(after.path("threshold_mps"));
            if (id.isBlank() || threshold == null || threshold < 0) {
                throw new IllegalArgumentException("INVALID_RULE");
            }
            return new RuleChange(RuleOperation.UPSERT, id, threshold);
        }
        throw new IllegalArgumentException("UNSUPPORTED_CDC_OPERATION");
    }

    private static String ruleKey(String key) throws IOException {
        if (key == null || key.isBlank()) return "";
        JsonNode root = JSON.readTree(key);
        if (root == null) return "";
        JsonNode payload = root.has("payload") ? root.path("payload") : root;
        return payload.path("rule_id").asText("");
    }

    static String decision(Double speed, Double threshold) {
        if (threshold == null) return "RULE_UNAVAILABLE";
        if (speed == null) return "SPEED_UNAVAILABLE";
        return speed > threshold ? "ALERT" : "OK";
    }

    static ObjectNode provenance(RawRecord raw, String origin) {
        ObjectNode event = JSON.createObjectNode();
        event.put("schema_version", 1);
        event.put("data_origin", origin);
        event.put("source_topic", raw.topic);
        event.put("source_partition", raw.partition);
        event.put("source_offset", raw.offset);
        event.put("kafka_timestamp_ms", raw.kafkaTimestamp);
        return event;
    }

    static ObjectNode observationEvent(Observation observation, Double threshold, String type) {
        ObjectNode event = provenance(observation.raw, observation.origin);
        event.put("event_type", type);
        event.put("event_id", "alert".equals(type) ? observation.id() + ":high_speed" : observation.id());
        event.put("observation_id", observation.id());
        event.put("icao24", observation.icao24);
        event.put("callsign", observation.callsign);
        event.put("position_time", observation.positionTime);
        event.put("event_time_ms", observation.eventTimeMs());
        event.put("snapshot_time", observation.snapshotTime);
        event.put("latitude", observation.latitude);
        event.put("longitude", observation.longitude);
        event.put("altitude_m", observation.altitude);
        event.put("speed_mps", observation.speed);
        event.put("heading_deg", observation.heading);
        event.put("zone", observation.zone());
        event.put("rule_id", "high_speed");
        event.put("threshold_mps", threshold);
        event.put("decision", decision(observation.speed, threshold));
        return event;
    }

    static String deadLetter(RawRecord raw, String origin, String reason) {
        ObjectNode event = provenance(raw, origin);
        event.put("event_type", "dead_letter");
        event.put("event_id", raw.sourceId());
        event.put("reason", reason);
        event.put("payload", raw.value);
        return event.toString();
    }

    public static class TrafficStats {
        public long positions;
        public long speedCount;
        public double speedSum;
        public HashSet<String> aircraft = new HashSet<>();

        public TrafficStats() {}

        public void add(Observation observation) {
            positions++;
            aircraft.add(observation.icao24);
            if (observation.speed != null) {
                speedCount++;
                speedSum += observation.speed;
            }
        }

        public TrafficStats merge(TrafficStats other) {
            positions += other.positions;
            speedCount += other.speedCount;
            speedSum += other.speedSum;
            aircraft.addAll(other.aircraft);
            return this;
        }

        public ObjectNode event(String zone, long start, long end, int minutes, String origin) {
            ObjectNode event = JSON.createObjectNode();
            event.put("schema_version", 1);
            event.put("event_type", "traffic_window");
            event.put("data_origin", origin);
            event.put("event_id", minutes + ":" + zone + ":" + start);
            event.put("zone", zone);
            event.put("window_minutes", minutes);
            event.put("window_start_ms", start);
            event.put("window_end_ms", end);
            event.put("position_count", positions);
            event.put("distinct_aircraft", aircraft.size());
            event.put("speed_count", speedCount);
            if (speedCount == 0) event.putNull("average_speed_mps");
            else event.put("average_speed_mps", speedSum / speedCount);
            return event;
        }
    }
}
