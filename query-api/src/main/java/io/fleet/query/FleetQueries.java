package io.fleet.query;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

/**
 * Database reads. Lists fetch one row more than the limit, so {@link Page} can tell whether more exist.
 */
@Repository
class FleetQueries {

    private final JdbcTemplate jdbc;

    FleetQueries(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Builds a query from fixed SQL text. Values are only ever passed as parameters. */
    private class Query {
        private final StringBuilder sql;
        private final List<Object> values = new ArrayList<>();
        private String joiner = " where ";

        Query(String select) {
            sql = new StringBuilder(select);
        }

        Query where(String condition, Object... parameters) {
            sql.append(joiner).append(condition);
            joiner = " and ";
            for (Object value : parameters) {
                values.add(value instanceof Instant time ? time.atOffset(ZoneOffset.UTC) : value);
            }
            return this;
        }

        Query whereIfPresent(String condition, Object value) {
            return value == null ? this : where(condition, value);
        }

        <T> List<T> list(String order, int limit, RowMapper<T> mapper) {
            sql.append(" order by ").append(order).append(" limit ?");
            values.add(limit + 1);
            return jdbc.query(sql.toString(), mapper, values.toArray());
        }
    }

    List<VehicleView> vehicles(String afterId, int limit) {
        return new Query("select * from vehicle_state").whereIfPresent("vehicle_id > ?", afterId)
                .list("vehicle_id", limit, FleetQueries::vehicle);
    }

    Optional<VehicleView> vehicle(String id) {
        return jdbc.query("select * from vehicle_state where vehicle_id = ?", FleetQueries::vehicle, id)
                .stream().findFirst();
    }

    List<TelemetryEvent> telemetry(String vehicleId, TimeRange range, Cursor after, int limit) {
        var query = new Query("select * from telemetry").where("vehicle_id = ?", vehicleId)
                .whereIfPresent("event_time >= ?", range.from()).whereIfPresent("event_time < ?", range.to());
        if (after != null) {
            query.where("(event_time, event_id) < (?, ?)", after.time(), after.id());
        }
        return query.list("event_time desc, event_id desc", limit, (row, n) -> new TelemetryEvent(
                row.getString("event_id"), row.getString("vehicle_id"), time(row, "event_time"),
                row.getDouble("speed_kmh"), row.getDouble("latitude"), row.getDouble("longitude"),
                row.getDouble("fuel_level_pct"), row.getDouble("engine_temp_c"), row.getDouble("odometer_km")));
    }

    List<VehicleStats> stats(String vehicleId, TimeRange range, int limit) {
        return new Query("select * from vehicle_stats").where("vehicle_id = ?", vehicleId)
                .whereIfPresent("window_start >= ?", range.from()).whereIfPresent("window_start < ?", range.to())
                .list("window_start desc", limit, (row, n) -> new VehicleStats(row.getString("vehicle_id"),
                        time(row, "window_start"), time(row, "window_end"), row.getLong("events"),
                        row.getDouble("avg_speed_kmh"), row.getDouble("max_speed_kmh"),
                        row.getDouble("max_engine_temp_c"), row.getDouble("min_fuel_level_pct"),
                        row.getDouble("distance_km"), row.getBoolean("provisional")));
    }

    List<Trip> trips(String vehicleId, TimeRange range, Cursor after, int limit) {
        var query = new Query("select * from trips").where("vehicle_id = ?", vehicleId)
                .whereIfPresent("start_time >= ?", range.from()).whereIfPresent("start_time < ?", range.to());
        after(query, "start_time", "trip_id", after);
        return query.list("start_time desc, trip_id", limit, (row, n) -> new Trip(row.getString("trip_id"),
                row.getString("vehicle_id"), time(row, "start_time"), time(row, "end_time"),
                row.getDouble("start_latitude"), row.getDouble("start_longitude"),
                row.getDouble("end_latitude"), row.getDouble("end_longitude"),
                row.getDouble("distance_km"), row.getDouble("max_speed_kmh"), row.getBoolean("provisional")));
    }

    /** @param open true for ongoing alerts, false for resolved ones, null for both */
    List<Alert> alerts(String vehicleId, AlertType type, Boolean open, Cursor after, int limit) {
        var query = new Query("select * from alerts").whereIfPresent("vehicle_id = ?", vehicleId)
                .whereIfPresent("type = ?", type == null ? null : type.name());
        if (open != null) {
            query.where(open ? "resolved_at is null" : "resolved_at is not null");
        }
        after(query, "opened_at", "alert_id", after);
        return query.list("opened_at desc, alert_id", limit, (row, n) -> new Alert(row.getString("alert_id"),
                row.getString("vehicle_id"), AlertType.valueOf(row.getString("type")), time(row, "opened_at"),
                time(row, "resolved_at"), row.getDouble("value"), row.getDouble("threshold"),
                row.getDouble("latitude"), row.getDouble("longitude")));
    }

    /** Continues a list sorted by time, newest first, and then by ID. The first condition can use the index. */
    private static void after(Query query, String timeColumn, String idColumn, Cursor cursor) {
        if (cursor != null) {
            query.where(timeColumn + " <= ?", cursor.time());
            query.where("(" + timeColumn + " < ? or " + idColumn + " > ?)", cursor.time(), cursor.id());
        }
    }

    private static VehicleView vehicle(ResultSet row, int number) throws SQLException {
        return new VehicleView(row.getString("vehicle_id"), time(row, "event_time"), row.getDouble("speed_kmh"),
                row.getDouble("latitude"), row.getDouble("longitude"), row.getDouble("fuel_level_pct"),
                row.getDouble("engine_temp_c"), row.getDouble("odometer_km"));
    }

    private static Instant time(ResultSet row, String column) throws SQLException {
        OffsetDateTime value = row.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
