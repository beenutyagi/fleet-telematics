package io.fleet.processor;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param deduplicationWindow how long an event ID is remembered after it is first seen
 * @param statsWindow         length of one statistics window
 * @param lateLimit           how late an event may be, compared with its vehicle's newest event
 * @param tripGap             a trip ends after this long without movement
 * @param movingSpeedKmh      slowest speed that counts as movement
 * @param silenceLimit        real time without events before unfinished results are published
 * @param retentionDays       days of history kept in the database
 */
@ConfigurationProperties("processor")
public record ProcessorProperties(
        Duration deduplicationWindow,
        Duration statsWindow,
        Duration lateLimit,
        Duration tripGap,
        double movingSpeedKmh,
        Duration silenceLimit,
        int retentionDays,
        Alerts alerts) {

    /**
     * Each alert has a limit that opens it and an easier one that closes it, so a reading that hovers
     * around one limit does not open and close alerts repeatedly.
     *
     * @param fuelDropPoints percentage points lost within one to two times fuelDropWindow
     * @param offlineAfter   real time without any event
     */
    public record Alerts(
            double overspeedKmh,
            double overspeedClearKmh,
            double overheatC,
            double overheatClearC,
            double fuelDropPoints,
            Duration fuelDropWindow,
            Geofence geofence,
            Duration offlineAfter) {

        public Alerts {
            if (overspeedClearKmh > overspeedKmh || overheatClearC > overheatC) {
                throw new IllegalArgumentException("An alert must close at or below the value that opens it");
            }
        }
    }

    /** A circle that vehicles should stay inside. */
    public record Geofence(double latitude, double longitude, double radiusKm, double clearRadiusKm) {

        public Geofence {
            if (clearRadiusKm > radiusKm) {
                throw new IllegalArgumentException("The geofence clear radius must not exceed its radius");
            }
        }
    }
}
