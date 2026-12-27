package io.fleet.ingestion;

import io.fleet.common.DeadLetter;
import io.fleet.common.TelemetryEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Accepts a JSON array of events. Valid events go to the raw topic and invalid ones to the dead-letter
 * topic, so one bad event does not block the rest of its batch.
 */
@RestController
class EventController {

    private static final Logger log = LoggerFactory.getLogger(EventController.class);
    private static final String SOURCE = "ingestion-api";

    record Rejection(int index, List<String> errors) {
    }

    record Response(int accepted, List<Rejection> rejected) {
    }

    private final EventParser parser;
    private final EventPublisher publisher;
    private final IngestionProperties properties;
    private final JsonMapper json;
    private final Clock clock;
    private final Counter accepted;
    private final Counter rejected;

    EventController(EventParser parser, EventPublisher publisher, IngestionProperties properties,
            JsonMapper json, Clock clock, MeterRegistry metrics) {
        this.parser = parser;
        this.publisher = publisher;
        this.properties = properties;
        this.json = json;
        this.clock = clock;
        this.accepted = metrics.counter("ingestion.events", "result", "accepted");
        this.rejected = metrics.counter("ingestion.events", "result", "rejected");
    }

    /** 202: all accepted. 207: some accepted. 400: none accepted. */
    @PostMapping(path = "/api/v1/events", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<Response> ingest(InputStream body) throws IOException {
        byte[] bytes = body.readNBytes(properties.maxBodyBytes() + 1);
        if (bytes.length > properties.maxBodyBytes()) {
            throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE, "Request body is too large");
        }

        JsonNode batch;
        try {
            batch = json.readTree(bytes);
        } catch (JacksonException e) {
            return rejectBody(bytes, "body is not valid JSON");
        }
        if (!batch.isArray() || batch.isEmpty()) {
            return rejectBody(bytes, "body must be a non-empty JSON array");
        }
        if (batch.size() > properties.maxBatchSize()) {
            throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE,
                    "A batch can have at most " + properties.maxBatchSize() + " events");
        }

        List<TelemetryEvent> events = new ArrayList<>();
        List<DeadLetter> deadLetters = new ArrayList<>();
        List<Rejection> rejections = new ArrayList<>();
        for (int i = 0; i < batch.size(); i++) {
            EventParser.Result result = parser.parse(batch.get(i));
            if (result.valid()) {
                events.add(result.event());
            } else {
                rejections.add(new Rejection(i, result.errors()));
                deadLetters.add(new DeadLetter(SOURCE, clock.instant(), result.errors(), batch.get(i).toString()));
            }
        }
        return publish(events, deadLetters, rejections);
    }

    private ResponseEntity<Response> rejectBody(byte[] bytes, String reason) {
        var letter = new DeadLetter(SOURCE, clock.instant(), List.of(reason),
                new String(bytes, StandardCharsets.UTF_8));
        return publish(List.of(), List.of(letter), List.of(new Rejection(0, List.of(reason))));
    }

    private ResponseEntity<Response> publish(List<TelemetryEvent> events, List<DeadLetter> deadLetters,
            List<Rejection> rejections) {
        publisher.publish(events, deadLetters);
        accepted.increment(events.size());
        rejected.increment(rejections.size());
        HttpStatus status = rejections.isEmpty() ? HttpStatus.ACCEPTED
                : events.isEmpty() ? HttpStatus.BAD_REQUEST : HttpStatus.MULTI_STATUS;
        return ResponseEntity.status(status).body(new Response(events.size(), rejections));
    }

    @ExceptionHandler
    ResponseEntity<ProblemDetail> unavailable(EventPublisher.UnavailableException e) {
        log.error("Could not publish events", e);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "1")
                .body(ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                        "Events were not confirmed. Retry with the same event IDs."));
    }
}
