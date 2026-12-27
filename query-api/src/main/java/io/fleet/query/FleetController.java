package io.fleet.query;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import java.time.Instant;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Read-only lists, newest first except for vehicles, which are sorted by ID. */
@RestController
@RequestMapping("/api/v1")
class FleetController {

    enum AlertStatus { OPEN, RESOLVED }

    private static final int MAX_LIMIT = 500;
    /** One hour of one vehicle at one reading per second. */
    private static final int MAX_READINGS = 3600;

    private final FleetQueries queries;

    FleetController(FleetQueries queries) {
        this.queries = queries;
    }

    @GetMapping("/vehicles")
    Page<VehicleView> vehicles(@RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "100") int limit) {
        check(limit, MAX_LIMIT);
        return Page.of(queries.vehicles(cursor, limit), limit, VehicleView::vehicleId);
    }

    @GetMapping("/vehicles/{id}")
    VehicleView vehicle(@PathVariable String id) {
        return queries.vehicle(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Vehicle not found"));
    }

    @GetMapping("/vehicles/{id}/telemetry")
    Page<TelemetryEvent> telemetry(@PathVariable String id, @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to, @RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "600") int limit) {
        check(limit, MAX_READINGS);
        return Page.of(queries.telemetry(id, new TimeRange(from, to), Cursor.decode(cursor), limit), limit,
                e -> Cursor.encode(e.eventTime(), e.eventId()));
    }

    /** One-minute statistics. The cursor is a time, so it can also be used as {@code to}. */
    @GetMapping("/vehicles/{id}/stats")
    Page<VehicleStats> stats(@PathVariable String id, @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to, @RequestParam(required = false) Instant cursor,
            @RequestParam(defaultValue = "60") int limit) {
        check(limit, MAX_LIMIT);
        var range = new TimeRange(from, to);
        if (cursor != null && (to == null || cursor.isBefore(to))) {
            range = new TimeRange(from, cursor);
        }
        return Page.of(queries.stats(id, range, limit), limit, s -> s.windowStart().toString());
    }

    @GetMapping("/vehicles/{id}/trips")
    Page<Trip> trips(@PathVariable String id, @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to, @RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "20") int limit) {
        check(limit, MAX_LIMIT);
        return Page.of(queries.trips(id, new TimeRange(from, to), Cursor.decode(cursor), limit), limit,
                t -> Cursor.encode(t.startTime(), t.tripId()));
    }

    @GetMapping("/alerts")
    Page<Alert> alerts(@RequestParam(required = false) String vehicleId,
            @RequestParam(required = false) AlertType type, @RequestParam(required = false) AlertStatus status,
            @RequestParam(required = false) String cursor, @RequestParam(defaultValue = "50") int limit) {
        check(limit, MAX_LIMIT);
        Boolean open = status == null ? null : status == AlertStatus.OPEN;
        return Page.of(queries.alerts(vehicleId, type, open, Cursor.decode(cursor), limit), limit,
                a -> Cursor.encode(a.openedAt(), a.alertId()));
    }

    private static void check(int limit, int max) {
        if (limit < 1 || limit > max) {
            throw new BadRequestException("limit must be between 1 and " + max);
        }
    }
}
