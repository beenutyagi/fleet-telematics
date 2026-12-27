package io.fleet.common;

import java.time.Instant;

/**
 * One problem on one vehicle. It is sent once when it opens and once more, with the same ID, when it ends.
 *
 * @param resolvedAt null while the problem is ongoing
 * @param value      the reading that opened the alert: km/h, degrees C, percentage points lost, km from the
 *                   centre, or seconds of silence
 * @param threshold  the limit it crossed, in the same unit
 */
public record Alert(
        String alertId,
        String vehicleId,
        AlertType type,
        Instant openedAt,
        Instant resolvedAt,
        double value,
        double threshold,
        double latitude,
        double longitude) {

    public Alert resolve(Instant time) {
        return new Alert(alertId, vehicleId, type, openedAt, time, value, threshold, latitude, longitude);
    }
}
