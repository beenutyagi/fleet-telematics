package io.fleet.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleet.common.TelemetryEvent;
import io.fleet.simulator.SimulatorProperties.Faults;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class FleetTest {

    private static final JsonMapper JSON = new JsonMapper();
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final Faults SOME = new Faults(0.02, 0.02, 0.01, 0.005);

    private static List<String> run(long seed, Instant start, Faults faults, int ticks) {
        var fleet = new Fleet(10, seed, start, Duration.ofSeconds(1), faults, Duration.ZERO, JSON);
        List<String> messages = new ArrayList<>();
        for (int i = 0; i < ticks; i++) {
            messages.addAll(fleet.nextTick());
        }
        return messages;
    }

    private static List<TelemetryEvent> events(Faults faults, int ticks) {
        return run(42, START, faults, ticks).stream().map(m -> JSON.readValue(m, TelemetryEvent.class)).toList();
    }

    @Test
    void sameSeedGivesTheSameMessages() {
        assertThat(run(42, START, SOME, 600)).isEqualTo(run(42, START, SOME, 600));
        assertThat(run(42, START, SOME, 600)).isNotEqualTo(run(43, START, SOME, 600));
    }

    @Test
    void aLaterRunHasTheSameReadingsButNewEventIds() {
        var first = run(42, START, Faults.NONE, 1).stream().map(m -> JSON.readValue(m, TelemetryEvent.class)).toList();
        var second = run(42, START.plusSeconds(60), Faults.NONE, 1).stream()
                .map(m -> JSON.readValue(m, TelemetryEvent.class)).toList();
        assertThat(second).extracting(TelemetryEvent::latitude)
                .isEqualTo(first.stream().map(TelemetryEvent::latitude).toList());
        assertThat(second).extracting(TelemetryEvent::eventId)
                .doesNotContainAnyElementsOf(first.stream().map(TelemetryEvent::eventId).toList());
    }

    @Test
    void readingsStayRealisticForThreeHours() {
        var events = events(Faults.NONE, 10_800);
        assertThat(events).hasSize(108_000).allSatisfy(e -> {
            assertThat(e.speedKmh()).isBetween(0.0, 80.0);
            assertThat(e.fuelLevelPct()).isBetween(0.0, 100.0);
            assertThat(e.engineTempC()).isBetween(20.0, 100.0);
            assertThat(Math.abs(e.latitude() - Vehicle.CENTRE_LAT)).isLessThan(0.14);
            assertThat(Math.abs(e.longitude() - Vehicle.CENTRE_LON)).isLessThan(0.14);
        });
        assertThat(events).anyMatch(e -> e.speedKmh() == 0);
        var one = events.stream().filter(e -> e.vehicleId().equals("VEH-001")).toList();
        assertThat(one).extracting(TelemetryEvent::odometerKm).isSorted();
    }

    @Test
    void vehiclesDoNotMisbehaveTogether() {
        var starts = new ArrayList<Integer>();
        for (int n = 1; n <= 50; n++) {
            var vehicle = new Vehicle(n, 42, START, Duration.ofMinutes(10));
            int second = 0;
            while (vehicle.incident() == null) {
                vehicle.next(second++, START, Duration.ofSeconds(1));
            }
            starts.add(second);
        }
        // With an average of 600 seconds, about a tenth start in the first minute and a third after 11 minutes.
        assertThat(starts).filteredOn(s -> s <= 60).hasSizeBetween(1, 12);
        assertThat(starts).filteredOn(s -> s > 660).hasSizeBetween(8, 27);
    }

    @Test
    void incidentsCrossEveryAlertLimitAndEnd() {
        var fleet = new Fleet(20, 42, START, Duration.ofSeconds(1), Faults.NONE, Duration.ofMinutes(10), JSON);
        List<TelemetryEvent> events = new ArrayList<>();
        int emptyVehicleTicks = 0;
        for (int i = 0; i < 7200; i++) {
            var tick = fleet.nextTick();
            emptyVehicleTicks += tick.size() < 20 ? 1 : 0;
            tick.forEach(m -> events.add(JSON.readValue(m, TelemetryEvent.class)));
        }
        assertThat(events).anyMatch(e -> e.speedKmh() > 90).anyMatch(e -> e.engineTempC() > 115)
                .anyMatch(e -> Math.hypot((e.latitude() - Vehicle.CENTRE_LAT) * 111.3,
                        (e.longitude() - Vehicle.CENTRE_LON) * 108.5) > 21);
        assertThat(emptyVehicleTicks).isGreaterThan(90);
        // Buffered readings are delivered, apart from those of vehicles still offline at the end.
        assertThat(events.size()).isGreaterThan(20 * 7200 - 20 * 180);
        assertThat(new HashSet<>(events)).hasSameSizeAs(events);
        for (int v = 1; v <= 20; v++) {
            String id = "VEH-%03d".formatted(v);
            assertThat(events.stream().filter(e -> e.vehicleId().equals(id)).map(TelemetryEvent::eventTime)).isSorted();
        }
    }

    @Test
    void duplicatesRepeatTheSameMessage() {
        var messages = run(42, START, new Faults(1, 0, 0, 0), 100);
        assertThat(messages.size()).isGreaterThan(1900);
        assertThat(new HashSet<>(messages)).hasSize(1000);
    }

    @Test
    void outOfOrderEventsArriveAfterNewerOnes() {
        var times = events(new Faults(0, 0.2, 0, 0), 100).stream().filter(e -> e.vehicleId().equals("VEH-001"))
                .map(TelemetryEvent::eventTime).toList();
        assertThat(times).isNotEqualTo(times.stream().sorted().toList());
        assertThat(times).doesNotHaveDuplicates();
    }

    @Test
    void lateEventsWaitBetween30And180Seconds() {
        var faults = new Faults(0, 0, 1, 0);
        assertThat(run(42, START, faults, 30)).isEmpty();
        // Everything from the first 100 ticks has been sent after 180 more.
        assertThat(events(faults, 281)).filteredOn(e -> e.eventTime().isBefore(START.plusSeconds(100))).hasSize(1000);
    }

    @Test
    void invalidMessagesAreExtraCopies() {
        var messages = run(42, START, new Faults(0, 0, 0, 1), 10);
        assertThat(messages).hasSize(200);
        assertThat(messages).filteredOn(m -> m.contains("\"fast\"") || m.contains("512.0")
                || m.contains("\"fuelLevelPct\":-5") || m.contains("2027-01-01") || !m.contains("vehicleId"))
                .hasSize(100);
    }
}
