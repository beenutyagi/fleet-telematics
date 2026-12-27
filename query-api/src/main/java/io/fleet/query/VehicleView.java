package io.fleet.query;

import io.fleet.common.TelemetryEvent;
import java.time.Instant;

/** The newest reading of one vehicle. The REST API and the live stream use the same shape. */
record VehicleView(
        String vehicleId,
        Instant eventTime,
        double speedKmh,
        double latitude,
        double longitude,
        double fuelLevelPct,
        double engineTempC,
        double odometerKm) {

    static VehicleView of(TelemetryEvent e) {
        return new VehicleView(e.vehicleId(), e.eventTime(), e.speedKmh(), e.latitude(), e.longitude(),
                e.fuelLevelPct(), e.engineTempC(), e.odometerKm());
    }
}
