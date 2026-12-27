package io.fleet.common;

import java.time.Instant;

/**
 * Statistics for one vehicle in one time window.
 *
 * @param provisional true if the vehicle went silent before the window could close. A later message for
 *                    the same vehicle and window start replaces this one.
 */
public record VehicleStats(
        String vehicleId,
        Instant windowStart,
        Instant windowEnd,
        long events,
        double avgSpeedKmh,
        double maxSpeedKmh,
        double maxEngineTempC,
        double minFuelLevelPct,
        double distanceKm,
        boolean provisional) {
}
