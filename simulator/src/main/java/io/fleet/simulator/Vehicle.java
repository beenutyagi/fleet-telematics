package io.fleet.simulator;

import io.fleet.common.TelemetryEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.UUID;

/**
 * One invented vehicle driving between random points around Bengaluru. It moves in straight lines, so
 * it does not follow real roads. Each vehicle has its own random generator, so adding vehicles does not
 * change how the others behave.
 */
class Vehicle {

    static final double CENTRE_LAT = 12.9716;
    static final double CENTRE_LON = 77.5946;
    static final double SERVICE_RADIUS_KM = 15;

    private static final double KM_PER_DEGREE = 111.32;
    private static final double AMBIENT_TEMP = 28;
    private static final double RUNNING_TEMP = 90;

    private final String id;
    private final Random random;
    private final String runId;

    // Kilometres east and north of the city centre.
    private double x;
    private double y;
    private double targetX;
    private double targetY;

    private double speed;
    private double cruiseSpeed;
    private double fuel;
    private double temperature = AMBIENT_TEMP;
    private double odometer;
    private boolean driving = true;
    private double phaseSecondsLeft;

    /** Problems for the alerts to catch. They use their own random numbers. */
    enum Incident { SPEEDING, OVERHEATING, FUEL_LOSS, GEOFENCE_EXIT, OFFLINE }

    private final Random incidentRandom;
    private final double incidentIntervalSeconds;
    private double nextIncident;
    private Incident incident;
    private double incidentSecondsLeft;
    private double fuelToLose;

    /** @param incidentInterval average time between incidents, or zero for none */
    Vehicle(int number, long seed, Instant start, Duration incidentInterval) {
        this.id = "VEH-%03d".formatted(number);
        // Neighbouring seeds give Random nearly the same first numbers, so mix them first.
        var seeds = new SplittableRandom(seed * 1_000_003 + number);
        this.random = new Random(seeds.nextLong());
        this.incidentRandom = new Random(seeds.nextLong());
        // The start time is part of every event ID, so a later run never repeats the IDs of an earlier one.
        this.runId = seed + "/" + start + "/" + id + "/";
        double[] position = randomPoint();
        x = position[0];
        y = position[1];
        fuel = between(40, 100);
        odometer = between(5_000, 120_000);
        phaseSecondsLeft = between(60, 1200);
        pickTarget();
        incidentIntervalSeconds = incidentInterval.toSeconds();
        nextIncident = timeToNextIncident();
    }

    private double timeToNextIncident() {
        return incidentIntervalSeconds == 0 ? Double.POSITIVE_INFINITY
                : -incidentIntervalSeconds * Math.log(1 - incidentRandom.nextDouble());
    }

    String id() {
        return id;
    }

    /** Null when nothing is wrong. While offline, the vehicle still records readings but cannot send them. */
    Incident incident() {
        return incident;
    }

    /** Real seconds until the current incident ends. */
    double incidentSecondsLeft() {
        return incidentSecondsLeft;
    }

    TelemetryEvent next(long tick, Instant time, Duration interval) {
        move(interval.toMillis() / 1000.0);
        String eventId = UUID.nameUUIDFromBytes((runId + tick).getBytes(StandardCharsets.UTF_8)).toString();
        return new TelemetryEvent(eventId, id, time, round(speed, 1),
                round(CENTRE_LAT + y / KM_PER_DEGREE, 6),
                round(CENTRE_LON + x / (KM_PER_DEGREE * Math.cos(Math.toRadians(CENTRE_LAT))), 6),
                round(fuel, 2), round(temperature, 1), round(odometer, 3));
    }

    private void updateIncident(double seconds) {
        if (incident != null) {
            incidentSecondsLeft -= seconds;
            boolean outside = incident == Incident.GEOFENCE_EXIT
                    && Math.hypot(x, y) > SERVICE_RADIUS_KM;
            if (incidentSecondsLeft <= 0 && !outside) {
                incident = null;
                nextIncident = timeToNextIncident();
            }
            return;
        }
        nextIncident -= seconds;
        if (nextIncident > 0) {
            return;
        }
        incident = Incident.values()[incidentRandom.nextInt(Incident.values().length)];
        incidentSecondsLeft = 90 + 90 * incidentRandom.nextDouble();
        switch (incident) {
            case FUEL_LOSS -> fuelToLose = 15 + 15 * incidentRandom.nextDouble();
            case GEOFENCE_EXIT -> {
                // Head for a point beyond the 20 km geofence, in the direction already being driven.
                double angle = Math.atan2(y, x);
                targetX = 24 * Math.cos(angle);
                targetY = 24 * Math.sin(angle);
            }
            default -> { }
        }
        if (incident != Incident.FUEL_LOSS && incident != Incident.OFFLINE && !driving) {
            driving = true;
        }
        if (driving) {
            phaseSecondsLeft = Math.max(phaseSecondsLeft, 600);
        }
    }

    private void move(double seconds) {
        updateIncident(seconds);
        if (fuelToLose > 0) {
            double lost = Math.min(fuelToLose, 3 * seconds);
            fuelToLose -= lost;
            fuel = Math.max(0, fuel - lost);
        }
        phaseSecondsLeft -= seconds;
        // A vehicle outside the fence drives back before it stops.
        if (phaseSecondsLeft <= 0 && incident != Incident.GEOFENCE_EXIT) {
            driving = !driving;
            // Stops last longer than the 5 minutes that end a trip.
            phaseSecondsLeft = driving ? between(600, 1200) : between(360, 600);
            if (!driving && fuel < 25) {
                fuel = between(85, 100);
            }
        }

        double cruise = incident == Incident.SPEEDING ? 100 : cruiseSpeed;
        double wanted = driving ? cruise + random.nextGaussian() * 2 : 0;
        double maxChange = 8 * seconds;
        speed = Math.max(0, speed + Math.clamp(wanted - speed, -maxChange, maxChange));

        double distance = speed * seconds / 3600;
        double dx = targetX - x;
        double dy = targetY - y;
        double remaining = Math.hypot(dx, dy);
        if (remaining <= distance) {
            x = targetX;
            y = targetY;
            distance = remaining;
            pickTarget();
        } else {
            x += dx / remaining * distance;
            y += dy / remaining * distance;
        }
        odometer += distance;
        // About 0.25% of the tank per km, plus a little while idling.
        fuel = Math.max(0, fuel - distance * 0.25 - (driving ? seconds * 0.0002 : 0));

        boolean overheating = incident == Incident.OVERHEATING;
        double targetTemp = overheating ? 125 : driving ? RUNNING_TEMP : AMBIENT_TEMP;
        double rate = overheating ? 1.0 / 30 : driving ? 1.0 / 120 : 1.0 / 900;
        temperature += (targetTemp - temperature) * (1 - Math.exp(-seconds * rate)) + random.nextGaussian() * 0.1;
    }

    private void pickTarget() {
        double[] point = randomPoint();
        targetX = point[0];
        targetY = point[1];
        cruiseSpeed = between(25, 65);
    }

    private double[] randomPoint() {
        double radius = SERVICE_RADIUS_KM * Math.sqrt(random.nextDouble());
        double angle = 2 * Math.PI * random.nextDouble();
        return new double[] {radius * Math.cos(angle), radius * Math.sin(angle)};
    }

    private double between(double min, double max) {
        return min + (max - min) * random.nextDouble();
    }

    private static double round(double value, int places) {
        double factor = Math.pow(10, places);
        return Math.round(value * factor) / factor;
    }
}
