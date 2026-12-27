package io.fleet.common;

import java.time.Instant;

/** One valid reading from one vehicle. The event ID stays the same when a sender retries. */
public record TelemetryEvent(
        String eventId,
        String vehicleId,
        Instant eventTime,
        double speedKmh,
        double latitude,
        double longitude,
        double fuelLevelPct,
        double engineTempC,
        double odometerKm) {
}
