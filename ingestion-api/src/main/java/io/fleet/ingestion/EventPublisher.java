package io.fleet.ingestion;

import io.fleet.common.DeadLetter;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class EventPublisher {

    /** Kafka did not confirm every message, so the sender must retry the whole request. */
    static class UnavailableException extends RuntimeException {
        UnavailableException(Throwable cause) {
            super("Kafka did not confirm the events", cause);
        }
    }

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    EventPublisher(KafkaTemplate<String, String> kafka, JsonMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    /** Returns only after Kafka has confirmed every message. */
    void publish(List<TelemetryEvent> events, List<DeadLetter> deadLetters) {
        try {
            var sends = new ArrayList<CompletableFuture<?>>();
            // The vehicle ID as key keeps each vehicle's events in one partition, in order.
            events.forEach(e -> sends.add(kafka.send(Topics.RAW, e.vehicleId(), json.writeValueAsString(e))));
            deadLetters.forEach(d -> sends.add(kafka.send(Topics.DEAD_LETTER, json.writeValueAsString(d))));
            // The producer's delivery timeout limits how long this can wait.
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
        } catch (CompletionException | KafkaException | org.apache.kafka.common.KafkaException e) {
            throw new UnavailableException(e);
        }
    }
}
