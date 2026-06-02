package com.challenge.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommitLogProducerTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private static MockProducer<String, String> newMockProducer() {
        return new MockProducer<String, String>(
                true, new StringSerializer(), new StringSerializer());
    }

    @Test
    void producesRequestedNumberOfRecords() {
        MockProducer<String, String> mock = newMockProducer();
        try (CommitLogProducer producer = new CommitLogProducer(mock, "commit-log", "primary")) {
            long acked = producer.produce(25);
            assertEquals(25, acked);
            assertEquals(25, mock.history().size());
        }
    }

    @Test
    void emitsValidJsonWithRequiredFields() {
        MockProducer<String, String> mock = newMockProducer();
        try (CommitLogProducer producer = new CommitLogProducer(mock, "commit-log", "primary")) {
            producer.produce(5);
        }

        List<ProducerRecord<String, String>> history = mock.history();
        assertEquals(5, history.size());

        for (ProducerRecord<String, String> record : history) {
            JsonNode node = assertDoesNotThrow(() -> mapper.readTree(record.value()));
            assertTrue(node.has("event_id"),   "event_id missing");
            assertTrue(node.has("timestamp"),  "timestamp missing");
            assertTrue(node.has("event_type"), "event_type missing");
            assertTrue(node.has("sequence"),   "sequence missing");
            assertTrue(node.has("payload"),    "payload missing");

            String eventId = node.get("event_id").asText();
            assertEquals(eventId, record.key(), "record key must equal event_id");
            assertNotNull(UUID.fromString(eventId));
            assertTrue(node.get("timestamp").asLong() > 0, "timestamp must be positive");
        }
    }

    @Test
    void eventFactoryGeneratesUniqueIds() {
        EventFactory factory = new EventFactory("primary");
        CommitLogEvent first  = factory.create(0);
        CommitLogEvent second = factory.create(1);
        assertTrue(!first.getEventId().equals(second.getEventId()));
        assertEquals(0, first.getSequence());
        assertEquals(1, second.getSequence());
    }
}
