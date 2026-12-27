package io.fleet.processor.streams;

import io.fleet.common.Alert;
import io.fleet.common.AlertType;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Everything the processor remembers about one vehicle, stored as JSON. Window and trip updates give the
 * same result in any arrival order. Times are epoch milliseconds.
 */
class VehicleState {

    /** Newest event time seen for this vehicle, never ahead of real time. */
    public long watermark = Long.MIN_VALUE;
    /** Real time at which the last event was processed. */
    public long lastArrival;
    /** True once unfinished results were published for the current silence. */
    public boolean silenceReported;
    /** Open statistics windows by start time. */
    public TreeMap<Long, Window> windows = new TreeMap<>();
    /** Trips that can still change. Usually none or one. */
    public List<OpenTrip> trips = new ArrayList<>();

    /** Time and position of the newest event. */
    public long lastEventTime = Long.MIN_VALUE;
    public double latitude;
    public double longitude;
    /** Ongoing problems, at most one of each type. */
    public EnumMap<AlertType, Alert> alerts = new EnumMap<>(AlertType.class);
    /** Highest fuel level in the current and previous time bucket. */
    public long fuelBucket = Long.MIN_VALUE;
    public double fuelMax;
    public double previousFuelMax;

    static class Window {
        public long events;
        public double speedSum;
        public double maxSpeed;
        public double maxTemp = Double.NEGATIVE_INFINITY;
        public double minFuel = Double.POSITIVE_INFINITY;
        public double minOdometer = Double.POSITIVE_INFINITY;
        public double maxOdometer = Double.NEGATIVE_INFINITY;

        void add(TelemetryEvent e) {
            events++;
            speedSum += e.speedKmh();
            maxSpeed = Math.max(maxSpeed, e.speedKmh());
            maxTemp = Math.max(maxTemp, e.engineTempC());
            minFuel = Math.min(minFuel, e.fuelLevelPct());
            minOdometer = Math.min(minOdometer, e.odometerKm());
            maxOdometer = Math.max(maxOdometer, e.odometerKm());
        }

        VehicleStats toStats(String vehicleId, long start, long length, boolean provisional) {
            return new VehicleStats(vehicleId, Instant.ofEpochMilli(start), Instant.ofEpochMilli(start + length),
                    events, round(speedSum / events), maxSpeed, maxTemp, minFuel,
                    round(maxOdometer - minOdometer), provisional);
        }
    }

    static class OpenTrip {
        public String id;
        public long start;
        public long end;
        public double startLat;
        public double startLon;
        public double endLat;
        public double endLon;
        public double minOdometer;
        public double maxOdometer;
        public double maxSpeed;

        static OpenTrip from(TelemetryEvent e) {
            var trip = new OpenTrip();
            trip.id = UUID.nameUUIDFromBytes(("trip/" + e.eventId()).getBytes(StandardCharsets.UTF_8)).toString();
            trip.start = trip.end = e.eventTime().toEpochMilli();
            trip.startLat = trip.endLat = e.latitude();
            trip.startLon = trip.endLon = e.longitude();
            trip.minOdometer = trip.maxOdometer = e.odometerKm();
            trip.maxSpeed = e.speedKmh();
            return trip;
        }

        /** Combines two parts of one trip. The ID of this part is kept. */
        void merge(OpenTrip other) {
            if (other.start < start) {
                start = other.start;
                startLat = other.startLat;
                startLon = other.startLon;
            }
            if (other.end > end) {
                end = other.end;
                endLat = other.endLat;
                endLon = other.endLon;
            }
            minOdometer = Math.min(minOdometer, other.minOdometer);
            maxOdometer = Math.max(maxOdometer, other.maxOdometer);
            maxSpeed = Math.max(maxSpeed, other.maxSpeed);
        }

        Trip toTrip(String vehicleId, boolean provisional) {
            return new Trip(id, vehicleId, Instant.ofEpochMilli(start), Instant.ofEpochMilli(end),
                    startLat, startLon, endLat, endLon, round(maxOdometer - minOdometer), maxSpeed, provisional);
        }
    }

    /** Joins the event to every open trip within the gap. A late event can connect two of them. */
    void addMovement(TelemetryEvent event, long gap) {
        OpenTrip part = OpenTrip.from(event);
        OpenTrip target = null;
        for (var iterator = trips.iterator(); iterator.hasNext();) {
            OpenTrip trip = iterator.next();
            if (part.start < trip.start - gap || part.start > trip.end + gap) {
                continue;
            }
            if (target == null) {
                target = trip;
            } else {
                target.merge(trip);
                iterator.remove();
            }
        }
        if (target == null) {
            trips.add(part);
        } else {
            target.merge(part);
        }
    }

    private static double round(double value) {
        return Math.round(value * 1000) / 1000.0;
    }
}
