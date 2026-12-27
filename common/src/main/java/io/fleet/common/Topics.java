package io.fleet.common;

/** Kafka topic names shared by all services. */
public final class Topics {

    public static final String RAW = "telemetry.raw";
    public static final String CLEAN = "telemetry.clean";
    public static final String DEAD_LETTER = "telemetry.dlt";
    public static final String VEHICLE_STATS = "vehicle.stats";
    public static final String ALERTS = "alerts";
    public static final String TRIPS = "trips";

    /** Vehicle topics share a partition count, so a vehicle has the same partition number in each. */
    public static final int VEHICLE_PARTITIONS = 6;

    private Topics() {
    }
}
