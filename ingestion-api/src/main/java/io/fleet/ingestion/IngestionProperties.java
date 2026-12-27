package io.fleet.ingestion;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("ingestion")
public record IngestionProperties(
        String apiKey,
        List<String> allowedOrigins,
        int maxBodyBytes,
        int maxBatchSize,
        Duration maxEventAge,
        Duration maxClockSkew,
        RateLimit rateLimit) {

    /** Requests allowed per client address: a steady rate plus a short burst. */
    public record RateLimit(int requestsPerSecond, int burst) {
    }

    public IngestionProperties {
        if (apiKey == null || apiKey.length() < 16) {
            throw new IllegalArgumentException("INGESTION_API_KEY must have at least 16 characters");
        }
        allowedOrigins = allowedOrigins == null ? List.of() : List.copyOf(allowedOrigins);
    }

    /** Keeps the key out of logs. */
    @Override
    public String toString() {
        return "IngestionProperties[apiKey=***]";
    }
}
