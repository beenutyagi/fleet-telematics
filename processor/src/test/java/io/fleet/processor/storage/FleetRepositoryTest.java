package io.fleet.processor.storage;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import io.fleet.processor.ProcessorProperties;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class FleetRepositoryTest {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine")
            // The same setting as in application.yml. It changes which batches PostgreSQL accepts.
            .withUrlParam("reWriteBatchedInserts", "true");

    private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    private static final LocalDate TODAY = LocalDate.ofInstant(NOW, ZoneOffset.UTC);

    private JdbcTemplate jdbc;
    private FleetRepository repository;
    private TelemetryPartitions partitions;

    @BeforeEach
    void setUp() {
        var source = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var flyway = Flyway.configure().dataSource(source).cleanDisabled(false).load();
        flyway.clean();
        flyway.migrate();
        jdbc = new JdbcTemplate(source);
        repository = new FleetRepository(jdbc);
        partitions = new TelemetryPartitions(jdbc, new TransactionTemplate(new JdbcTransactionManager(source)),
                new ProcessorProperties(null, null, null, null, 5, null, 7, null));
        partitions.ensure(TODAY);
        partitions.ensure(TODAY.minusDays(1));
    }

    private static TelemetryEvent event(Instant time, double speed) {
        return new TelemetryEvent(UUID.randomUUID().toString(), "A", time, speed, 12.9, 77.6, 80, 90, 1000);
    }

    private long rows(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Long.class);
    }

    @Test
    void repeatingABatchChangesNothingAndStateKeepsTheNewestEvent() {
        var newest = event(NOW, 70);
        var older = event(NOW.minusSeconds(5), 30);
        repository.saveEvents(List.of(newest, older));
        repository.saveEvents(List.of(newest, older));
        repository.saveEvents(List.of(event(NOW.minusSeconds(9), 10)));
        assertThat(rows("telemetry")).isEqualTo(3);
        assertThat(jdbc.queryForObject("select speed_kmh from vehicle_state", Double.class)).isEqualTo(70);
    }

    @Test
    void aFinalResultReplacesAProvisionalOneButNotTheReverse() {
        for (boolean[] step : new boolean[][] {{true, false}, {false, false}, {true, true}}) {
            boolean provisional = step[0];
            long events = provisional ? 1 : 60;
            repository.saveStats(List.of(new VehicleStats("A", NOW, NOW.plusSeconds(60), events, 1, 1, 1, 1, 1,
                    provisional)));
            repository.saveTrips(List.of(new Trip("7f3b0e2c-3f0e-4a53-9d53-0c3f1f5f2f11", "A", NOW, NOW, 1, 1, 1, 1,
                    events, 1, provisional)));
        }
        assertThat(jdbc.queryForObject("select events from vehicle_stats where not provisional", Long.class))
                .isEqualTo(60);
        assertThat(jdbc.queryForObject("select distance_km from trips where not provisional", Double.class))
                .isEqualTo(60);
    }

    @Test
    void aBatchMayContainSeveralVersionsOfOneResult() {
        var versions = List.of(stats(10, true), stats(60, false), stats(20, true));
        repository.saveStats(versions);
        var trip = new Trip("7f3b0e2c-3f0e-4a53-9d53-0c3f1f5f2f11", "A", NOW, NOW, 1, 1, 1, 1, 5, 1, true);
        var other = new Trip("8f3b0e2c-3f0e-4a53-9d53-0c3f1f5f2f11", "A", NOW, NOW, 1, 1, 1, 1, 5, 1, true);
        repository.saveTrips(List.of(trip, other, trip));
        assertThat(jdbc.queryForObject("select events from vehicle_stats", Long.class)).isEqualTo(60);
        assertThat(rows("trips")).isEqualTo(2);
    }

    private static VehicleStats stats(long events, boolean provisional) {
        return new VehicleStats("A", NOW, NOW.plusSeconds(60), events, 1, 1, 1, 1, 1, provisional);
    }

    @Test
    void repeatedAlertMessagesDoNotReopenAnAlert() {
        var first = alert(NOW.minusSeconds(60));
        var second = alert(NOW);
        var messages = List.of(first, first.resolve(NOW.minusSeconds(30)), second);
        repository.saveAlerts(messages);
        repository.saveAlerts(messages);
        assertThat(rows("alerts")).isEqualTo(2);
        assertThat(jdbc.queryForObject("select alert_id::text from alerts where resolved_at is null", String.class))
                .isEqualTo(second.alertId());
    }

    @Test
    void aNewAlertClosesOneThatNeverGotItsEnd() {
        repository.saveAlerts(List.of(alert(NOW.minusSeconds(60)), alert(NOW)));
        assertThat(jdbc.queryForObject("select count(*) from alerts where resolved_at is null", Long.class))
                .isEqualTo(1);
    }

    private static Alert alert(Instant time) {
        return new Alert(UUID.randomUUID().toString(), "A", AlertType.OVERSPEED, time, null, 90, 80, 12.9, 77.6);
    }

    @Test
    void removesOnlyExpiredHistory() {
        Instant expired = NOW.minus(9, ChronoUnit.DAYS);
        partitions.ensure(TODAY.minusDays(9));
        repository.saveEvents(List.of(event(NOW, 1), event(expired, 1)));
        repository.saveAlerts(List.of(alert(expired).resolve(expired.plusSeconds(1)), alert(NOW)));
        partitions.maintain();
        assertThat(rows("telemetry")).isEqualTo(1);
        assertThat(rows("alerts")).isEqualTo(1);
    }
}
