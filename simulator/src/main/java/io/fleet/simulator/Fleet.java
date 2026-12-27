package io.fleet.simulator;

import io.fleet.common.TelemetryEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Produces the messages to send at each tick, faults included. It never reads the clock or does I/O,
 * so the same settings always give the same messages.
 */
class Fleet {

    enum Fault { DUPLICATE, OUT_OF_ORDER, LATE, INVALID }

    private record Held(long dueTick, long order, Vehicle vehicle, String message) {
    }

    private final Instant start;
    private final Duration interval;
    private final SimulatorProperties.Faults faults;
    private final List<Vehicle> vehicles;
    private final Random random;
    private final JsonMapper json;
    private final PriorityQueue<Held> held =
            new PriorityQueue<>(Comparator.comparingLong(Held::dueTick).thenComparingLong(Held::order));
    private final Map<Fault, Long> injected = new EnumMap<>(Fault.class);
    private long tick;
    private long order;

    Fleet(int vehicleCount, long seed, Instant start, Duration interval, SimulatorProperties.Faults faults,
            Duration incidentInterval, JsonMapper json) {
        this.start = start;
        this.interval = interval;
        this.faults = faults;
        this.json = json;
        this.random = new Random(~seed);
        this.vehicles = IntStream.rangeClosed(1, vehicleCount).mapToObj(n -> new Vehicle(n, seed, start, incidentInterval)).toList();
        for (Fault fault : Fault.values()) {
            injected.put(fault, 0L);
        }
    }

    Instant nextTickTime() {
        return start.plus(interval.multipliedBy(tick));
    }

    Map<Fault, Long> injected() {
        return Map.copyOf(injected);
    }

    List<String> nextTick() {
        Instant time = nextTickTime();
        List<String> messages = new ArrayList<>();
        List<TelemetryEvent> events = vehicles.stream().map(v -> v.next(tick, time, interval)).toList();
        while (!held.isEmpty() && held.peek().dueTick() <= tick) {
            Held message = held.poll();
            if (offline(message.vehicle())) {
                hold(message.vehicle(), message.message(), ticksOffline(message.vehicle()));
            } else {
                messages.add(message.message());
            }
        }
        for (int i = 0; i < events.size(); i++) {
            Vehicle vehicle = vehicles.get(i);
            TelemetryEvent event = events.get(i);
            String message = json.writeValueAsString(event);
            if (offline(vehicle)) {
                // The vehicle buffers its readings and sends them when the connection returns.
                hold(vehicle, message, ticksOffline(vehicle));
                continue;
            }
            Fault fault = pickFault();
            if (fault == null) {
                messages.add(message);
                continue;
            }
            injected.merge(fault, 1L, Long::sum);
            switch (fault) {
                case DUPLICATE -> {
                    messages.add(message);
                    hold(vehicle, message, 1 + random.nextInt(5));
                }
                case OUT_OF_ORDER -> hold(vehicle, message, 2 + random.nextInt(4));
                // 30 to 180 seconds, so some arrive after the processor's 2-minute limit.
                case LATE -> hold(vehicle, message, Math.ceilDiv(30_000 + random.nextInt(150_001), interval.toMillis()));
                // The real reading is still sent. Only an extra, broken copy is added.
                case INVALID -> {
                    messages.add(message);
                    messages.add(corrupt(event));
                }
            }
        }
        tick++;
        return messages;
    }

    private static boolean offline(Vehicle vehicle) {
        return vehicle.incident() == Vehicle.Incident.OFFLINE;
    }

    private long ticksOffline(Vehicle vehicle) {
        return Math.max(1, (long) Math.ceil(vehicle.incidentSecondsLeft() * 1000 / interval.toMillis()));
    }

    private void hold(Vehicle vehicle, String message, long ticks) {
        held.add(new Held(tick + ticks, order++, vehicle, message));
    }

    private Fault pickFault() {
        double value = random.nextDouble();
        if ((value -= faults.duplicate()) < 0) {
            return Fault.DUPLICATE;
        }
        if ((value -= faults.outOfOrder()) < 0) {
            return Fault.OUT_OF_ORDER;
        }
        if ((value -= faults.late()) < 0) {
            return Fault.LATE;
        }
        return value - faults.invalid() < 0 ? Fault.INVALID : null;
    }

    private String corrupt(TelemetryEvent event) {
        ObjectNode node = json.valueToTree(event);
        node.put("eventId", UUID.nameUUIDFromBytes(
                (event.eventId() + "/invalid").getBytes(StandardCharsets.UTF_8)).toString());
        switch (random.nextInt(5)) {
            case 0 -> node.put("fuelLevelPct", -5);
            case 1 -> node.put("latitude", 512.0);
            case 2 -> node.remove("vehicleId");
            case 3 -> node.put("speedKmh", "fast");
            default -> node.put("eventTime", event.eventTime().plus(Duration.ofDays(365)).toString());
        }
        return node.toString();
    }
}
