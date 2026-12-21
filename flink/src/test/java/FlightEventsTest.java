import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FlightEventsTest {
    private static FlightEvents.RawRecord raw(String value, String key) {
        FlightEvents.RawRecord raw = new FlightEvents.RawRecord();
        raw.topic = "fixture";
        raw.partition = 0;
        raw.offset = 7;
        raw.kafkaTimestamp = 1234;
        raw.value = value;
        raw.key = key;
        return raw;
    }

    private static FlightEvents.Observation observation(String id, long epoch, String speed) throws Exception {
        return FlightEvents.parseObservation(raw(
            "{\"time\":" + epoch + ",\"state\":[\"" + id
                + "\",\"TEST\",null," + epoch + ",null,-6.1,33.2,1000,null,"
                + speed + ",90]}", null), "controlled_test");
    }

    @Test
    void kafkaTombstoneAndMetadataArePreserved() throws Exception {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("rules", 2, 9,
            "{\"payload\":{\"rule_id\":\"high_speed\"}}".getBytes(StandardCharsets.UTF_8), null);
        List<FlightEvents.RawRecord> result = new ArrayList<>();
        new FlightEvents.RecordDeserializer().deserialize(record, new Collector<>() {
            public void collect(FlightEvents.RawRecord raw) { result.add(raw); }
            public void close() {}
        });
        assertEquals(1, result.size());
        assertNull(result.get(0).value);
        assertEquals("rules:2:9", result.get(0).sourceId());
        assertEquals(FlightEvents.RuleOperation.DELETE, FlightEvents.parseRule(result.get(0)).operation);
    }

    @Test
    void cdcSnapshotInsertUpdateDeleteAndTombstones() throws Exception {
        for (String op : List.of("r", "c", "u")) {
            var change = FlightEvents.parseRule(raw(
                "{\"payload\":{\"op\":\"" + op + "\",\"after\":{\"rule_id\":\"high_speed\",\"threshold_mps\":220}}}", null));
            assertEquals(FlightEvents.RuleOperation.UPSERT, change.operation);
            assertEquals("high_speed", change.ruleId);
            assertEquals(220.0, change.threshold);
        }
        var deletion = FlightEvents.parseRule(raw(
            "{\"payload\":{\"op\":\"d\",\"before\":{\"rule_id\":\"high_speed\"},\"after\":null}}", null));
        assertEquals(FlightEvents.RuleOperation.DELETE, deletion.operation);
        assertEquals("high_speed", deletion.ruleId);
        assertEquals(FlightEvents.RuleOperation.DELETE,
            FlightEvents.parseRule(raw(null, "{\"rule_id\":\"high_speed\"}")).operation);
        assertEquals(FlightEvents.RuleOperation.IGNORE, FlightEvents.parseRule(raw(null, null)).operation);
    }

    @Test
    void invalidJsonAndRuleAreRejected() {
        assertThrows(Exception.class, () -> FlightEvents.parseRule(raw("{broken", null)));
        assertThrows(IllegalArgumentException.class, () -> FlightEvents.parseRule(raw(
            "{\"op\":\"u\",\"after\":{\"rule_id\":\"high_speed\",\"threshold_mps\":\"220\"}}", null)));
        assertThrows(IllegalArgumentException.class, () -> FlightEvents.parseObservation(raw(null, null), "test"));
        assertThrows(Exception.class, () -> FlightEvents.parseObservation(raw("{broken", null), "test"));
        assertThrows(IllegalArgumentException.class, () -> FlightEvents.parseObservation(
            raw("{\"state\":[\"a0e001\",null,null,100,null,0,95,null,null,230]}", null), "test"));
    }

    @Test
    void normalizedIdentityAndDecisions() throws Exception {
        var observation = observation(" A0E001 ", 100, "230");
        assertEquals("a0e001:100", observation.id());
        assertEquals(100000L, observation.eventTimeMs());
        assertEquals("33:-7", observation.zone());
        assertEquals("ALERT", FlightEvents.decision(230.0, 220.0));
        assertEquals("OK", FlightEvents.decision(230.0, 250.0));
        assertEquals("OK", FlightEvents.decision(230.0, 230.0));
        assertEquals("RULE_UNAVAILABLE", FlightEvents.decision(230.0, null));
        assertEquals("SPEED_UNAVAILABLE", FlightEvents.decision(null, 220.0));
        JsonNode event = FlightEvents.observationEvent(observation, 220.0, "alert");
        assertEquals("a0e001:100:high_speed", event.path("event_id").asText());
        assertEquals(7, event.path("source_offset").asLong());
        assertEquals("ALERT", event.path("decision").asText());
        assertTrue(FlightEvents.observationEvent(observation, null, "enriched").path("threshold_mps").isNull());
    }

    @Test
    void windowAccumulatorCountsDistinctAndMissingSpeed() throws Exception {
        var aggregate = new SpeedAlerts.TrafficAggregate();
        var stats = aggregate.createAccumulator();
        aggregate.add(observation("a0e001", 100, "200"), stats);
        aggregate.add(observation("a0e001", 120, "240"), stats);
        aggregate.add(observation("a0e002", 130, "null"), stats);
        for (int minutes : List.of(5, 15, 60)) {
            JsonNode event = stats.event("33:-7", 0, minutes * 60000L, minutes, "test");
            assertEquals(3, event.path("position_count").asLong());
            assertEquals(2, event.path("distinct_aircraft").asLong());
            assertEquals(2, event.path("speed_count").asLong());
            assertEquals(220.0, event.path("average_speed_mps").asDouble());
            assertEquals(minutes + ":33:-7:0", event.path("event_id").asText());
        }
    }

    @Test
    void watermarkBoundaryAndDeadLetterContract() throws Exception {
        assertFalse(SpeedAlerts.isLate(1001, 1000));
        assertTrue(SpeedAlerts.isLate(1000, 1000));
        assertTrue(SpeedAlerts.isLate(999, 1000));
        JsonNode dlq = FlightEvents.JSON.readTree(FlightEvents.deadLetter(raw("{broken", null), "test", "INVALID_JSON"));
        assertEquals("fixture:0:7", dlq.path("event_id").asText());
        assertEquals("INVALID_JSON", dlq.path("reason").asText());
        assertEquals("{broken", dlq.path("payload").asText());
    }
}
