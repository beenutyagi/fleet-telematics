package io.fleet.ingestion;

import io.fleet.common.TelemetryEvent;
import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/** Turns untrusted JSON into a {@link TelemetryEvent}, or lists everything wrong with it. */
@Component
class EventParser {

    static final Pattern VEHICLE_ID = Pattern.compile("[A-Z0-9-]{1,32}");

    private final IngestionProperties properties;
    private final Clock clock;

    EventParser(IngestionProperties properties, Clock clock) {
        this.properties = properties;
        this.clock = clock;
    }

    /** Exactly one of the two is present: an event, or at least one error. */
    record Result(TelemetryEvent event, List<String> errors) {
        boolean valid() {
            return errors.isEmpty();
        }
    }

    Result parse(JsonNode node) {
        if (!node.isObject()) {
            return new Result(null, List.of("event must be a JSON object"));
        }
        List<String> errors = new ArrayList<>();
        String eventId = eventId(node, errors);
        String vehicleId = vehicleId(node, errors);
        Instant eventTime = eventTime(node, errors);
        double speed = number(node, "speedKmh", 0, 300, errors);
        double latitude = number(node, "latitude", -90, 90, errors);
        double longitude = number(node, "longitude", -180, 180, errors);
        double fuel = number(node, "fuelLevelPct", 0, 100, errors);
        double temperature = number(node, "engineTempC", -50, 200, errors);
        double odometer = number(node, "odometerKm", 0, 5_000_000, errors);
        if (!errors.isEmpty()) {
            return new Result(null, List.copyOf(errors));
        }
        return new Result(new TelemetryEvent(eventId, vehicleId, eventTime, speed, latitude, longitude,
                fuel, temperature, odometer), List.of());
    }

    private static String text(JsonNode node, String field, List<String> errors) {
        JsonNode value = node.get(field);
        if (value == null || !value.isString()) {
            errors.add(field + " must be a string");
            return null;
        }
        return value.stringValue();
    }

    private static String eventId(JsonNode node, List<String> errors) {
        String value = text(node, "eventId", errors);
        if (value == null) {
            return null;
        }
        try {
            // Compare after parsing because UUID.fromString also accepts shortened forms.
            String canonical = UUID.fromString(value).toString();
            if (canonical.equalsIgnoreCase(value)) {
                return canonical;
            }
        } catch (IllegalArgumentException e) {
            // Reported below.
        }
        errors.add("eventId must be a UUID");
        return null;
    }

    private static String vehicleId(JsonNode node, List<String> errors) {
        String value = text(node, "vehicleId", errors);
        if (value != null && !VEHICLE_ID.matcher(value).matches()) {
            errors.add("vehicleId must be 1-32 characters: A-Z, 0-9 or -");
        }
        return value;
    }

    private Instant eventTime(JsonNode node, List<String> errors) {
        String value = text(node, "eventTime", errors);
        if (value == null) {
            return null;
        }
        try {
            Instant time = Instant.parse(value);
            Instant now = clock.instant();
            if (time.isAfter(now.plus(properties.maxClockSkew()))) {
                errors.add("eventTime is in the future");
            } else if (time.isBefore(now.minus(properties.maxEventAge()))) {
                errors.add("eventTime is too old");
            }
            return time;
        } catch (DateTimeParseException e) {
            errors.add("eventTime must be an ISO-8601 UTC time");
            return null;
        }
    }

    private static double number(JsonNode node, String field, double min, double max, List<String> errors) {
        JsonNode value = node.get(field);
        if (value == null || !value.isNumber()) {
            errors.add(field + " must be a number");
            return 0;
        }
        double number = value.doubleValue();
        if (!(number >= min && number <= max)) {
            errors.add("%s must be between %.0f and %.0f".formatted(field, min, max));
        }
        return number;
    }
}
