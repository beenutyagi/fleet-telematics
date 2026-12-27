package io.fleet.query;

import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.json.JsonMapper;

/**
 * Streams changes to browsers: "vehicles" once a second with the newest reading of each vehicle that
 * changed, and "alert" at once when an alert opens or is resolved.
 *
 * <p>Nothing is replayed after a lost connection. On every "ready" event, the browser loads the current
 * data from the REST API, then applies updates that are newer.
 */
@RestController
class LiveUpdates {

    private final LiveClients clients;
    private final JsonMapper json;
    private final Map<String, Instant> newestTimes = new HashMap<>();
    private final Map<String, VehicleView> changed = new HashMap<>();

    LiveUpdates(LiveClients clients, JsonMapper json) {
        this.clients = clients;
        this.json = json;
    }

    @GetMapping(path = "/api/v1/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter stream() {
        return clients.connect();
    }

    // Every instance needs every message for its own browsers, so each has its own consumer group.

    @KafkaListener(topics = Topics.CLEAN, groupId = "query-live-${random.uuid}")
    void vehicles(List<String> messages) {
        List<TelemetryEvent> events = messages.stream().map(m -> json.readValue(m, TelemetryEvent.class)).toList();
        synchronized (this) {
            for (TelemetryEvent event : events) {
                Instant newest = newestTimes.get(event.vehicleId());
                if (newest == null || event.eventTime().isAfter(newest)) {
                    newestTimes.put(event.vehicleId(), event.eventTime());
                    changed.put(event.vehicleId(), VehicleView.of(event));
                }
            }
        }
    }

    @KafkaListener(topics = Topics.ALERTS, groupId = "query-live-${random.uuid}")
    void alerts(List<String> messages) {
        messages.forEach(alert -> clients.send("alert", alert));
    }

    /** Sending every reading separately would mean 50 messages a second to each browser. */
    @Scheduled(fixedRate = 1000)
    void sendVehicles() {
        List<VehicleView> updates;
        synchronized (this) {
            if (changed.isEmpty()) {
                return;
            }
            updates = List.copyOf(changed.values());
            changed.clear();
        }
        clients.send("vehicles", json.writeValueAsString(updates));
    }

    @Scheduled(fixedRate = 15_000)
    void heartbeat() {
        clients.heartbeat();
    }
}
