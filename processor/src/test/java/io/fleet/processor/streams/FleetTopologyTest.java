package io.fleet.processor.streams;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.DeadLetter;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import io.fleet.processor.ProcessorProperties;
import io.fleet.processor.ProcessorProperties.Alerts;
import io.fleet.processor.ProcessorProperties.Geofence;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Seconds in these tests are event times counted from {@link #T0}. Real time starts one hour later. */
class FleetTopologyTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant REAL_START = T0.plusSeconds(3600);

    @TempDir
    Path stateDir;

    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> raw;

    @BeforeEach
    void start() {
        var builder = new StreamsBuilder();
        FleetTopology.build(builder, new ProcessorProperties(Duration.ofMinutes(10), Duration.ofMinutes(1),
                Duration.ofMinutes(2), Duration.ofMinutes(5), 5, Duration.ofMinutes(3), 7,
                new Alerts(80, 75, 110, 105, 8, Duration.ofMinutes(1),
                        new Geofence(12.9, 77.6, 20, 19.5), Duration.ofMinutes(1))), metrics);
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        config.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        config.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedMemoryRocksDb.class);
        driver = new TopologyTestDriver(builder.build(), config, REAL_START);
        raw = driver.createInputTopic(Topics.RAW, new StringSerializer(), new StringSerializer());
    }

    @AfterEach
    void stop() {
        driver.close();
    }

    private static TelemetryEvent event(String vehicle, long second, double speed) {
        return new TelemetryEvent(UUID.randomUUID().toString(), vehicle, T0.plusSeconds(second), speed,
                12.9 + second * 1e-5, 77.6, 80, 90, 1000 + second * 0.01);
    }

    private void send(TelemetryEvent event) {
        raw.pipeInput(event.vehicleId(), JsonSerdes.JSON.writeValueAsString(event));
    }

    private void send(String vehicle, long second, double speed) {
        send(event(vehicle, second, speed));
    }

    private <T> List<T> read(String topic, Class<T> type) {
        return driver.createOutputTopic(topic, new StringDeserializer(), new StringDeserializer())
                .readValuesToList().stream().map(v -> JsonSerdes.JSON.readValue(v, type)).toList();
    }

    private double count(String result) {
        return metrics.counter("processor.events", "result", result).count();
    }

    @Test
    void dropsADuplicateUntilTheWindowPasses() {
        var event = event("A", 0, 50);
        send(event);
        driver.advanceWallClockTime(Duration.ofMinutes(9));
        send(event);
        assertThat(read(Topics.CLEAN, TelemetryEvent.class)).containsExactly(event);
        assertThat(count("duplicate")).isEqualTo(1);

        driver.advanceWallClockTime(Duration.ofMinutes(2));
        send(event);
        assertThat(read(Topics.CLEAN, TelemetryEvent.class)).containsExactly(event);
    }

    @Test
    void publishesAWindowOnceItCanNoLongerChange() {
        send("A", 0, 40);
        send("A", 59, 60);
        send("A", 179, 50);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).isEmpty();

        send("A", 180, 50);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).containsExactly(
                new VehicleStats("A", T0, T0.plusSeconds(60), 2, 50, 60, 90, 80, 0.59, false));
    }

    @Test
    void arrivalOrderDoesNotChangeTheResults() {
        List<TelemetryEvent> events = new ArrayList<>();
        for (int s = 0; s < 1200; s++) {
            events.add(event("A", s, s < 600 ? 50 : 0));
        }
        events.forEach(this::send);
        var expectedStats = read(Topics.VEHICLE_STATS, VehicleStats.class);
        var expectedTrips = read(Topics.TRIPS, Trip.class);
        assertThat(expectedStats).hasSize(17).allMatch(s -> s.events() == 60);
        assertThat(expectedTrips).hasSize(1);

        driver.close();
        start();
        var random = new Random(1);
        // Shuffle inside blocks of 100 seconds, which stays within the 2-minute limit.
        for (int from = 0; from < events.size(); from += 100) {
            Collections.shuffle(events.subList(from, from + 100), random);
        }
        events.forEach(this::send);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).isEqualTo(expectedStats);
        assertThat(read(Topics.TRIPS, Trip.class)).usingRecursiveFieldByFieldElementComparatorIgnoringFields("tripId")
                .isEqualTo(expectedTrips);
    }

    @Test
    void anEventThatIsTooLateGoesToHistoryOnly() {
        send("A", 30, 50);
        send("A", 200, 50);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).hasSize(1);
        read(Topics.CLEAN, TelemetryEvent.class);

        var late = event("A", 40, 120);
        send(late);
        assertThat(read(Topics.CLEAN, TelemetryEvent.class)).containsExactly(late);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).isEmpty();
        assertThat(count("late")).isEqualTo(1);
    }

    @Test
    void oneVehiclesClockDoesNotAffectAnother() {
        send("A", 3000, 50);
        send("B", 0, 50);
        send("B", 180, 50);
        assertThat(count("late")).isZero();
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).extracting(VehicleStats::vehicleId)
                .containsExactly("B");
    }

    @Test
    void anEventFromTheFutureDoesNotMakeTheNextOnesLate() {
        send("A", 3600, 50);
        send("A", 3900, 50);
        send("A", 3601, 50);
        assertThat(count("late")).isZero();
    }

    @Test
    void splitsTripsAtLongStopsOnly() {
        for (int s = 0; s <= 100; s++) {
            send("A", s, 50);
        }
        // Stops for just under 5 minutes, then drives on: the same trip.
        send("A", 399, 50);
        // Stops for 10 minutes: a new trip.
        send("A", 999, 50);
        var trips = read(Topics.TRIPS, Trip.class);
        assertThat(trips).hasSize(1);
        assertThat(trips.getFirst().startTime()).isEqualTo(T0);
        assertThat(trips.getFirst().endTime()).isEqualTo(T0.plusSeconds(399));
        assertThat(trips.getFirst().distanceKm()).isEqualTo(3.99);
        assertThat(trips.getFirst().provisional()).isFalse();
    }

    @Test
    void standingStillIsNotATrip() {
        for (int s = 0; s < 1000; s += 10) {
            send("A", s, 0);
        }
        assertThat(read(Topics.TRIPS, Trip.class)).isEmpty();
    }

    @Test
    void publishesProvisionalResultsForASilentVehicleAndCorrectsThemLater() {
        send("A", 0, 50);
        driver.advanceWallClockTime(Duration.ofSeconds(170));
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).isEmpty();
        driver.advanceWallClockTime(Duration.ofSeconds(20));
        driver.advanceWallClockTime(Duration.ofSeconds(20));

        var stats = read(Topics.VEHICLE_STATS, VehicleStats.class);
        assertThat(stats).singleElement().matches(s -> s.provisional() && s.events() == 1);
        var trips = read(Topics.TRIPS, Trip.class);
        assertThat(trips).singleElement().matches(Trip::provisional);

        // The vehicle reconnects and sends the readings it had buffered.
        send("A", 1, 50);
        send("A", 600, 0);
        assertThat(read(Topics.VEHICLE_STATS, VehicleStats.class)).singleElement()
                .matches(s -> !s.provisional() && s.events() == 2 && s.windowStart().equals(T0));
        assertThat(read(Topics.TRIPS, Trip.class)).singleElement()
                .matches(t -> !t.provisional() && t.tripId().equals(trips.getFirst().tripId())
                        && t.endTime().equals(T0.plusSeconds(1)));
    }

    @Test
    void sendsUnreadableMessagesToTheDeadLetterTopic() {
        raw.pipeInput("A", "not json");
        raw.pipeInput("A", "{\"vehicleId\":\"A\"}");
        raw.pipeInput("A", "null");
        raw.pipeInput("B", JsonSerdes.JSON.writeValueAsString(event("A", 0, 50)));
        send("A", 0, 50);

        var letters = read(Topics.DEAD_LETTER, DeadLetter.class);
        assertThat(letters).hasSize(4).allMatch(l -> l.source().equals("processor"));
        assertThat(letters.getFirst().payload()).isEqualTo("not json");
        assertThat(letters.getLast().reasons()).containsExactly("message key is not the vehicle ID");
        assertThat(read(Topics.CLEAN, TelemetryEvent.class)).hasSize(1);
    }

    private void reading(long second, double speed, double temperature, double fuel, double latitude) {
        send(new TelemetryEvent(UUID.randomUUID().toString(), "A", T0.plusSeconds(second), speed, latitude, 77.6,
                fuel, temperature, 1000));
    }

    /** Alerts as "TYPE open" or "TYPE resolved", in the order they were published. */
    private List<String> alerts() {
        return read(Topics.ALERTS, Alert.class).stream()
                .map(a -> a.type() + (a.resolvedAt() == null ? " open" : " resolved")).toList();
    }

    @Test
    void oneOngoingProblemGivesOneAlert() {
        for (double speed : new double[] {70, 81, 95, 79, 82, 76, 81}) {
            reading((long) (count("processed")), speed, 90, 80, 12.9);
        }
        var opened = read(Topics.ALERTS, Alert.class);
        assertThat(opened).singleElement().matches(a -> a.type() == AlertType.OVERSPEED && a.value() == 81
                && a.threshold() == 80 && a.openedAt().equals(T0.plusSeconds(1)) && a.resolvedAt() == null);

        reading(7, 74, 90, 80, 12.9);
        assertThat(read(Topics.ALERTS, Alert.class)).singleElement()
                .isEqualTo(opened.getFirst().resolve(T0.plusSeconds(7)));

        reading(8, 90, 90, 80, 12.9);
        assertThat(read(Topics.ALERTS, Alert.class)).singleElement()
                .matches(a -> !a.alertId().equals(opened.getFirst().alertId()));
    }

    @Test
    void detectsOverheatingAndLeavingTheGeofence() {
        reading(0, 50, 111, 80, 12.9);
        // 0.18 degrees of latitude is about 20.02 km, and 0.177 is about 19.7 km.
        reading(1, 50, 106, 80, 13.08);
        reading(2, 50, 104, 80, 13.077);
        reading(3, 50, 90, 80, 13.07);
        assertThat(alerts()).containsExactly("ENGINE_OVERHEAT open", "GEOFENCE_EXIT open",
                "ENGINE_OVERHEAT resolved", "GEOFENCE_EXIT resolved");
    }

    @Test
    void detectsASuddenFuelDropButNotNormalUse() {
        for (int s = 0; s < 600; s++) {
            reading(s, 50, 90, 80 - s * 0.05, 12.9);
        }
        assertThat(alerts()).isEmpty();
        // Falls just after a bucket starts, so the earlier level comes from the previous bucket.
        for (int s = 600; s < 800; s++) {
            reading(s, 50, 90, 38, 12.9);
        }
        assertThat(alerts()).containsExactly("FUEL_DROP open", "FUEL_DROP resolved");
        reading(800, 0, 90, 95, 12.9);
        assertThat(alerts()).isEmpty();
    }

    @Test
    void anOldReadingDoesNotChangeAlerts() {
        reading(10, 50, 90, 80, 12.9);
        reading(5, 120, 90, 80, 12.9);
        assertThat(alerts()).isEmpty();
        reading(11, 90, 90, 80, 12.9);
        reading(6, 20, 90, 80, 12.9);
        assertThat(alerts()).containsExactly("OVERSPEED open");
    }

    @Test
    void reportsAVehicleOfflineOnceUntilItReturns() {
        send("A", 0, 50);
        for (int i = 0; i < 30; i++) {
            driver.advanceWallClockTime(Duration.ofSeconds(10));
        }
        assertThat(alerts()).containsExactly("OFFLINE open");
        send("A", 1, 50);
        assertThat(alerts()).containsExactly("OFFLINE resolved");
    }
}
