package io.fleet.simulator;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Sends batches and retries with the same event IDs until the ingestion API gives a final answer. */
class IngestionClient {

    private static final Logger log = LoggerFactory.getLogger(IngestionClient.class);
    private static final Duration MAX_WAIT = Duration.ofSeconds(10);

    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(3)).build();
    private final URI uri;
    private final String apiKey;
    private final Duration firstWait;

    IngestionClient(String baseUrl, String apiKey, Duration firstWait) {
        this.uri = URI.create(baseUrl + "/api/v1/events");
        this.apiKey = apiKey;
        this.firstWait = firstWait;
    }

    void send(List<String> messages) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(20))
                .header("Content-Type", "application/json")
                .header("X-API-Key", apiKey)
                .POST(HttpRequest.BodyPublishers.ofString("[" + String.join(",", messages) + "]"))
                .build();
        Duration wait = firstWait;
        while (true) {
            String problem;
            try {
                int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                // 207 and 400 mean that the invalid events are already in the dead-letter topic.
                if (status == 202 || status == 207 || status == 400) {
                    return;
                }
                problem = "HTTP " + status;
            } catch (IOException e) {
                problem = e.toString();
            }
            log.warn("Sending {} events failed ({}); retrying in {} ms", messages.size(), problem, wait.toMillis());
            Thread.sleep(wait);
            wait = wait.multipliedBy(2).compareTo(MAX_WAIT) < 0 ? wait.multipliedBy(2) : MAX_WAIT;
        }
    }
}
