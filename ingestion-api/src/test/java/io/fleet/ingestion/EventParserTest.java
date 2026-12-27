package io.fleet.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

class EventParserTest {

    private static final Instant NOW = Instant.parse("2026-01-10T00:00:00Z");
    private static final JsonMapper JSON = new JsonMapper();

    private final EventParser parser = new EventParser(
            new IngestionProperties("0123456789abcdef", List.of(), 1000, 10, Duration.ofDays(7),
                    Duration.ofMinutes(5), new IngestionProperties.RateLimit(1, 1)),
            Clock.fixed(NOW, ZoneOffset.UTC));

    private static ObjectNode valid() {
        return (ObjectNode) JSON.readTree("""
                {"eventId":"7f3b0e2c-3f0e-4a53-9d53-0c3f1f5f2f11","vehicleId":"VEH-001",
                 "eventTime":"2026-01-09T23:59:59Z","speedKmh":40.5,"latitude":12.9,"longitude":77.6,
                 "fuelLevelPct":80,"engineTempC":90,"odometerKm":1200.5}""");
    }

    @Test
    void acceptsAValidEvent() {
        var result = parser.parse(valid());
        assertThat(result.errors()).isEmpty();
        assertThat(result.event().vehicleId()).isEqualTo("VEH-001");
        assertThat(result.event().speedKmh()).isEqualTo(40.5);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            eventId      | "1-1-1-1-1"            | eventId must be a UUID
            vehicleId    | "veh 1"                | vehicleId must be 1-32 characters: A-Z, 0-9 or -
            vehicleId    | null                   | vehicleId must be a string
            eventTime    | "yesterday"            | eventTime must be an ISO-8601 UTC time
            eventTime    | "2026-01-10T00:05:01Z" | eventTime is in the future
            eventTime    | "2026-01-02T23:59:59Z" | eventTime is too old
            speedKmh     | "fast"                 | speedKmh must be a number
            speedKmh     | "40"                   | speedKmh must be a number
            speedKmh     | 1e999                  | speedKmh must be between 0 and 300
            latitude     | 90.1                   | latitude must be between -90 and 90
            longitude    | -180.1                 | longitude must be between -180 and 180
            fuelLevelPct | -1                     | fuelLevelPct must be between 0 and 100
            engineTempC  | 201                    | engineTempC must be between -50 and 200
            odometerKm   | -0.1                   | odometerKm must be between 0 and 5000000
            """)
    void rejectsABadField(String field, String value, String error) {
        ObjectNode node = valid();
        node.set(field, JSON.readTree(value));
        assertThat(parser.parse(node).errors()).containsExactly(error);
    }

    @Test
    void reportsEveryProblemAtOnce() {
        assertThat(parser.parse(JSON.readTree("{}")).errors()).hasSize(9);
        assertThat(parser.parse(JSON.readTree("5")).errors()).containsExactly("event must be a JSON object");
    }
}
