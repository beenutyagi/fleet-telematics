package io.fleet.processor.streams;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.TelemetryEvent;
import io.fleet.processor.ProcessorProperties;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Consumer;

/** Opens an alert when a problem starts and resolves it when the problem ends. */
class AlertRules {

    private static final double EARTH_RADIUS_KM = 6371;

    private final ProcessorProperties.Alerts limits;

    AlertRules(ProcessorProperties.Alerts limits) {
        this.limits = limits;
    }

    /**
     * Must only be called with events newer than all earlier ones for the vehicle. An old reading says
     * nothing about the vehicle's condition now.
     */
    void check(TelemetryEvent event, VehicleState state, Consumer<Alert> output) {
        apply(event, state, output, AlertType.OVERSPEED, event.speedKmh(),
                limits.overspeedKmh(), limits.overspeedClearKmh());
        apply(event, state, output, AlertType.ENGINE_OVERHEAT, event.engineTempC(),
                limits.overheatC(), limits.overheatClearC());
        // Resolves once the lower level has been stable for longer than the window.
        apply(event, state, output, AlertType.FUEL_DROP, fuelDrop(event, state),
                limits.fuelDropPoints(), limits.fuelDropPoints() / 2);
        var fence = limits.geofence();
        apply(event, state, output, AlertType.GEOFENCE_EXIT,
                distanceKm(fence.latitude(), fence.longitude(), event.latitude(), event.longitude()),
                fence.radiusKm(), fence.clearRadiusKm());
    }

    private void apply(TelemetryEvent event, VehicleState state, Consumer<Alert> output, AlertType type,
            double value, double limit, double clearLimit) {
        if (!state.alerts.containsKey(type)) {
            if (value > limit) {
                open(event.vehicleId(), state, output, type, event.eventTime(), value, limit);
            }
        } else if (value < clearLimit) {
            resolve(state, output, type, event.eventTime());
        }
    }

    boolean offlineTooLong(long quietMillis) {
        return quietMillis >= limits.offlineAfter().toMillis();
    }

    void openOffline(String vehicleId, VehicleState state, Consumer<Alert> output, long now, long quietMillis) {
        open(vehicleId, state, output, AlertType.OFFLINE, Instant.ofEpochMilli(now),
                quietMillis / 1000.0, limits.offlineAfter().toMillis() / 1000.0);
    }

    /** Any arriving event proves that the vehicle is back. */
    void resolveOffline(VehicleState state, Consumer<Alert> output, long now) {
        if (state.alerts.containsKey(AlertType.OFFLINE)) {
            resolve(state, output, AlertType.OFFLINE, Instant.ofEpochMilli(now));
        }
    }

    private static void open(String vehicleId, VehicleState state, Consumer<Alert> output, AlertType type,
            Instant time, double value, double limit) {
        String id = UUID.nameUUIDFromBytes((vehicleId + "/" + type + "/" + time)
                .getBytes(StandardCharsets.UTF_8)).toString();
        var alert = new Alert(id, vehicleId, type, time, null, Math.round(value * 100) / 100.0, limit,
                state.latitude, state.longitude);
        state.alerts.put(type, alert);
        output.accept(alert);
    }

    private static void resolve(VehicleState state, Consumer<Alert> output, AlertType type, Instant time) {
        output.accept(state.alerts.remove(type).resolve(time));
    }

    /**
     * Compares the level with the highest one in this and the previous time bucket. That needs two stored
     * numbers per vehicle instead of every recent reading.
     */
    private double fuelDrop(TelemetryEvent event, VehicleState state) {
        long bucket = Math.floorDiv(event.eventTime().toEpochMilli(), limits.fuelDropWindow().toMillis());
        double level = event.fuelLevelPct();
        if (bucket == state.fuelBucket) {
            state.fuelMax = Math.max(state.fuelMax, level);
        } else {
            state.previousFuelMax = bucket == state.fuelBucket + 1 ? state.fuelMax : level;
            state.fuelMax = level;
            state.fuelBucket = bucket;
        }
        return Math.max(state.fuelMax, state.previousFuelMax) - level;
    }

    static double distanceKm(double lat1, double lon1, double lat2, double lon2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a = Math.pow(Math.sin(dLat / 2), 2) + Math.cos(Math.toRadians(lat1))
                * Math.cos(Math.toRadians(lat2)) * Math.pow(Math.sin(dLon / 2), 2);
        return 2 * EARTH_RADIUS_KM * Math.asin(Math.sqrt(a));
    }
}
