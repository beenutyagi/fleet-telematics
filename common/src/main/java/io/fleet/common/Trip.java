package io.fleet.common;

import java.time.Instant;

/**
 * A period of movement. It ends at the last moving event before a long enough stop or silence.
 *
 * @param provisional true if the vehicle went silent and may still continue the trip. A later message
 *                    with the same trip ID replaces this one.
 */
public record Trip(
        String tripId,
        String vehicleId,
        Instant startTime,
        Instant endTime,
        double startLatitude,
        double startLongitude,
        double endLatitude,
        double endLongitude,
        double distanceKm,
        double maxSpeedKmh,
        boolean provisional) {
}
