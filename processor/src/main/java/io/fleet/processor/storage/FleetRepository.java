package io.fleet.processor.storage;

import io.fleet.common.Alert;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** Saves results. Every statement can safely be repeated, because Kafka may deliver a batch twice. */
@Repository
class FleetRepository {

    private final JdbcTemplate jdbc;

    FleetRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @FunctionalInterface
    private interface Binder<T> {
        void bind(Row row, T item) throws SQLException;
    }

    /** Sets statement parameters in order. */
    private static class Row {
        private final PreparedStatement statement;
        private int index = 1;

        Row(PreparedStatement statement) {
            this.statement = statement;
        }

        Row add(Object value) throws SQLException {
            statement.setObject(index++, value instanceof Instant time ? time.atOffset(ZoneOffset.UTC) : value);
            return this;
        }
    }

    private <T> void batch(String sql, Collection<T> items, Binder<T> binder) {
        jdbc.batchUpdate(sql, items, 500, (statement, item) -> binder.bind(new Row(statement), item));
    }

    @Transactional
    public void saveEvents(List<TelemetryEvent> events) {
        batch("""
                insert into telemetry (vehicle_id, event_time, event_id, speed_kmh, latitude, longitude,
                                       fuel_level_pct, engine_temp_c, odometer_km)
                values (?, ?, ?, ?, ?, ?, ?, ?, ?)
                on conflict do nothing
                """, events, (row, e) -> {
            row.add(e.vehicleId()).add(e.eventTime()).add(UUID.fromString(e.eventId()));
            addReadings(row, e);
        });

        BinaryOperator<TelemetryEvent> newer = (a, b) -> b.eventTime().isAfter(a.eventTime()) ? b : a;
        var newest = events.stream().collect(Collectors.toMap(TelemetryEvent::vehicleId, e -> e, newer));
        batch("""
                insert into vehicle_state as current (vehicle_id, event_time, speed_kmh, latitude, longitude,
                                                      fuel_level_pct, engine_temp_c, odometer_km)
                values (?, ?, ?, ?, ?, ?, ?, ?)
                on conflict (vehicle_id) do update set
                    event_time = excluded.event_time, speed_kmh = excluded.speed_kmh,
                    latitude = excluded.latitude, longitude = excluded.longitude,
                    fuel_level_pct = excluded.fuel_level_pct, engine_temp_c = excluded.engine_temp_c,
                    odometer_km = excluded.odometer_km
                where excluded.event_time > current.event_time
                """, newest.values(), (row, e) -> {
            row.add(e.vehicleId()).add(e.eventTime());
            addReadings(row, e);
        });
    }

    private static void addReadings(Row row, TelemetryEvent e) throws SQLException {
        row.add(e.speedKmh()).add(e.latitude()).add(e.longitude())
                .add(e.fuelLevelPct()).add(e.engineTempC()).add(e.odometerKm());
    }

    /**
     * Keeps one version of each result, because one statement cannot update the same row twice. The last
     * version wins, except that a final result is never replaced by a provisional one.
     */
    private static <T> Collection<T> lastVersions(List<T> items, Function<T, Object> key, Predicate<T> provisional) {
        return items.stream().collect(Collectors.toMap(key, item -> item,
                (earlier, later) -> provisional.test(earlier) ? later : earlier)).values();
    }

    /** A final result in the table is never replaced either. */
    @Transactional
    public void saveStats(List<VehicleStats> stats) {
        batch("""
                insert into vehicle_stats as current (vehicle_id, window_start, window_end, events, avg_speed_kmh,
                        max_speed_kmh, max_engine_temp_c, min_fuel_level_pct, distance_km, provisional)
                values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                on conflict (vehicle_id, window_start) do update set
                    events = excluded.events, avg_speed_kmh = excluded.avg_speed_kmh,
                    max_speed_kmh = excluded.max_speed_kmh, max_engine_temp_c = excluded.max_engine_temp_c,
                    min_fuel_level_pct = excluded.min_fuel_level_pct, distance_km = excluded.distance_km,
                    provisional = excluded.provisional
                where current.provisional
                """, lastVersions(stats, s -> List.of(s.vehicleId(), s.windowStart()), VehicleStats::provisional), (row, s) -> row.add(s.vehicleId()).add(s.windowStart()).add(s.windowEnd())
                .add(s.events()).add(s.avgSpeedKmh()).add(s.maxSpeedKmh()).add(s.maxEngineTempC())
                .add(s.minFuelLevelPct()).add(s.distanceKm()).add(s.provisional()));
    }

    @Transactional
    public void saveTrips(List<Trip> trips) {
        batch("""
                insert into trips as current (trip_id, vehicle_id, start_time, end_time, start_latitude,
                        start_longitude, end_latitude, end_longitude, distance_km, max_speed_kmh, provisional)
                values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                on conflict (trip_id) do update set
                    start_time = excluded.start_time, end_time = excluded.end_time,
                    start_latitude = excluded.start_latitude, start_longitude = excluded.start_longitude,
                    end_latitude = excluded.end_latitude, end_longitude = excluded.end_longitude,
                    distance_km = excluded.distance_km, max_speed_kmh = excluded.max_speed_kmh,
                    provisional = excluded.provisional
                where current.provisional
                """, lastVersions(trips, Trip::tripId, Trip::provisional), (row, t) -> row.add(UUID.fromString(t.tripId())).add(t.vehicleId())
                .add(t.startTime()).add(t.endTime()).add(t.startLatitude()).add(t.startLongitude())
                .add(t.endLatitude()).add(t.endLongitude()).add(t.distanceKm()).add(t.maxSpeedKmh())
                .add(t.provisional()));
    }

    /** Alerts are saved one by one, because an alert's end can follow its start in the same batch. */
    @Transactional
    public void saveAlerts(List<Alert> alerts) {
        for (Alert a : alerts) {
            // Only matters if Kafka's data was deleted while an alert was open: its end would never arrive.
            jdbc.update("""
                    update alerts set resolved_at = ?
                    where vehicle_id = ? and type = ? and resolved_at is null and alert_id <> ? and opened_at < ?
                    """, utc(a.openedAt()), a.vehicleId(), a.type().name(), UUID.fromString(a.alertId()),
                    utc(a.openedAt()));
            jdbc.update("""
                    insert into alerts as current (alert_id, vehicle_id, type, opened_at, resolved_at, value,
                                                   threshold, latitude, longitude)
                    values (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    on conflict (alert_id) do update set resolved_at = excluded.resolved_at
                    where current.resolved_at is null and excluded.resolved_at is not null
                    """, UUID.fromString(a.alertId()), a.vehicleId(), a.type().name(), utc(a.openedAt()),
                    utc(a.resolvedAt()), a.value(), a.threshold(), a.latitude(), a.longitude());
        }
    }

    private static Object utc(Instant time) {
        return time == null ? null : time.atOffset(ZoneOffset.UTC);
    }
}
