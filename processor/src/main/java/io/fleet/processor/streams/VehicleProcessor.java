package io.fleet.processor.streams;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.DeadLetter;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import io.fleet.processor.ProcessorProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

/**
 * Removes duplicates, then keeps statistics, trips and alerts for each vehicle.
 *
 * <p>Kafka Streams' own windows judge lateness by the newest event in the whole partition, so one vehicle
 * with a fast clock would make its neighbours look late. This class keeps a separate clock per vehicle.
 */
class VehicleProcessor implements Processor<String, IncomingEvent, String, Outgoing> {

    static final String SEEN_STORE = "seen-events";
    static final String STATE_STORE = "vehicle-state";

    private static final Duration SILENCE_CHECK = Duration.ofSeconds(10);
    private static final byte[] PRESENT = {1};

    private final ProcessorProperties properties;
    private final MeterRegistry metrics;
    private final AlertRules rules;
    private final long windowLength;
    private final long lateLimit;
    private final long tripGap;

    private ProcessorContext<String, Outgoing> context;
    private WindowStore<String, byte[]> seen;
    private KeyValueStore<String, VehicleState> states;
    private long startedAt;

    VehicleProcessor(ProcessorProperties properties, MeterRegistry metrics) {
        this.properties = properties;
        this.metrics = metrics;
        this.rules = new AlertRules(properties.alerts());
        this.windowLength = properties.statsWindow().toMillis();
        this.lateLimit = properties.lateLimit().toMillis();
        this.tripGap = properties.tripGap().toMillis();
    }

    @Override
    public void init(ProcessorContext<String, Outgoing> context) {
        this.context = context;
        this.seen = context.getStateStore(SEEN_STORE);
        this.states = context.getStateStore(STATE_STORE);
        this.startedAt = context.currentSystemTimeMs();
        context.schedule(SILENCE_CHECK, PunctuationType.WALL_CLOCK_TIME, this::checkSilentVehicles);
    }

    @Override
    public void process(Record<String, IncomingEvent> record) {
        IncomingEvent incoming = record.value();
        if (incoming.error() != null) {
            reject(record, incoming.payload(), incoming.error());
            return;
        }
        TelemetryEvent event = incoming.event();
        if (!event.vehicleId().equals(record.key())) {
            reject(record, JsonSerdes.JSON.writeValueAsString(event), "message key is not the vehicle ID");
            return;
        }

        long now = context.currentSystemTimeMs();
        if (alreadySeen(event.eventId(), now)) {
            count("duplicate");
            return;
        }
        // Every unique event goes to history, however late it is.
        send(Topics.CLEAN, event.vehicleId(), event);

        VehicleState state = states.get(event.vehicleId());
        if (state == null) {
            state = new VehicleState();
        }
        update(state, event, now);
        states.put(event.vehicleId(), state);
    }

    private boolean alreadySeen(String eventId, long now) {
        try (var found = seen.fetch(eventId, now - properties.deduplicationWindow().toMillis(), now)) {
            if (found.hasNext()) {
                return true;
            }
        }
        seen.put(eventId, PRESENT, now);
        return false;
    }

    private void update(VehicleState state, TelemetryEvent event, long now) {
        long time = event.eventTime().toEpochMilli();
        // Capped at real time, so an event from a fast clock cannot make the following ones look late.
        state.watermark = Math.max(state.watermark, Math.min(time, now));
        state.lastArrival = now;
        state.silenceReported = false;

        rules.resolveOffline(state, this::sendAlert, now);
        if (time > state.lastEventTime) {
            state.lastEventTime = time;
            state.latitude = event.latitude();
            state.longitude = event.longitude();
            rules.check(event, state, this::sendAlert);
        }

        long windowStart = Math.floorDiv(time, windowLength) * windowLength;
        if (windowClosed(windowStart, state)) {
            count("late");
        } else {
            state.windows.computeIfAbsent(windowStart, start -> new VehicleState.Window()).add(event);
            count("processed");
        }
        // A finished trip ended more than gap + limit ago, so an event within the limit never belongs to one.
        if (event.speedKmh() >= properties.movingSpeedKmh() && time > state.watermark - lateLimit) {
            state.addMovement(event, tripGap);
        }
        publishFinished(event.vehicleId(), state);
    }

    private boolean windowClosed(long windowStart, VehicleState state) {
        return windowStart + windowLength + lateLimit <= state.watermark;
    }

    private void publishFinished(String vehicleId, VehicleState state) {
        while (!state.windows.isEmpty() && windowClosed(state.windows.firstKey(), state)) {
            var window = state.windows.pollFirstEntry();
            send(Topics.VEHICLE_STATS, vehicleId,
                    window.getValue().toStats(vehicleId, window.getKey(), windowLength, false));
        }
        state.trips.removeIf(trip -> {
            boolean finished = trip.end + tripGap + lateLimit <= state.watermark;
            if (finished) {
                send(Topics.TRIPS, vehicleId, trip.toTrip(vehicleId, false));
            }
            return finished;
        });
    }

    private void checkSilentVehicles(long now) {
        List<KeyValue<String, VehicleState>> all = new ArrayList<>();
        try (var iterator = states.all()) {
            iterator.forEachRemaining(all::add);
        }
        for (var entry : all) {
            VehicleState state = entry.value;
            // After a restart, give the backlog time to arrive before calling a vehicle silent.
            long quiet = now - Math.max(state.lastArrival, startedAt);
            boolean goneOffline = rules.offlineTooLong(quiet) && !state.alerts.containsKey(AlertType.OFFLINE);
            boolean publish = quiet >= properties.silenceLimit().toMillis() && !state.silenceReported;
            if (goneOffline) {
                rules.openOffline(entry.key, state, this::sendAlert, now, quiet);
            }
            if (publish) {
                publishProvisional(entry.key, state);
            }
            if (goneOffline || publish) {
                states.put(entry.key, state);
            }
        }
    }

    /**
     * A silent vehicle never moves its own clock forward, so its last results would stay hidden. Publish
     * them as provisional but keep them open: buffered events may still arrive and correct them.
     */
    private void publishProvisional(String vehicleId, VehicleState state) {
        state.windows.forEach((start, window) -> send(Topics.VEHICLE_STATS, vehicleId,
                window.toStats(vehicleId, start, windowLength, true)));
        state.trips.forEach(trip -> send(Topics.TRIPS, vehicleId, trip.toTrip(vehicleId, true)));
        state.silenceReported = true;
    }

    private void sendAlert(Alert alert) {
        send(Topics.ALERTS, alert.vehicleId(), alert);
    }

    private void reject(Record<String, IncomingEvent> record, String payload, String reason) {
        count("invalid");
        send(Topics.DEAD_LETTER, record.key(), new DeadLetter("processor",
                Instant.ofEpochMilli(context.currentSystemTimeMs()), List.of(reason), payload));
    }

    private void send(String topic, String key, Object value) {
        context.forward(new Record<>(key, new Outgoing(topic, JsonSerdes.JSON.writeValueAsString(value)),
                context.currentSystemTimeMs()));
    }

    /** For monitoring only: after a crash, work that is repeated is counted again here. */
    private void count(String result) {
        metrics.counter("processor.events", "result", result).increment();
    }
}
