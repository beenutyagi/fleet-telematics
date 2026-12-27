package io.fleet.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleet.common.Topics;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = {
        "ingestion.api-key=" + IngestionApplicationTest.KEY,
        "ingestion.allowed-origins=http://allowed.example"})
class IngestionApplicationTest {

    static final String KEY = "test-key-0123456789";

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @LocalServerPort
    int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void reportsReadyWithoutAnApiKey() throws Exception {
        var request = HttpRequest.newBuilder(uri("/actuator/health/readiness")).build();
        assertThat(send(request).body()).contains("\"status\":\"UP\"");
    }

    @Test
    void sendsValidEventsToRawAndInvalidOnesToTheDeadLetterTopic() throws Exception {
        String good = UUID.randomUUID().toString();
        String bad = UUID.randomUUID().toString();
        var response = send(post("[" + event(good, 50) + "," + event(bad, 999) + "]").build());

        assertThat(response.statusCode()).isEqualTo(207);
        assertThat(response.body()).contains("\"accepted\":1", "\"index\":1", "speedKmh must be between 0 and 300");

        var raw = find(Topics.RAW, good);
        assertThat(raw.key()).isEqualTo("VEH-001");
        assertThat(find(Topics.DEAD_LETTER, bad).value()).contains("speedKmh must be between 0 and 300");
        assertThat(readAll(Topics.RAW)).noneMatch(r -> r.value().contains(bad));
    }

    @Test
    void acceptsAFullyValidBatch() throws Exception {
        var response = send(post("[" + event(UUID.randomUUID().toString(), 50) + "]").build());
        assertThat(response.statusCode()).isEqualTo(202);
    }

    @Test
    void keepsMalformedJsonInTheDeadLetterTopic() throws Exception {
        String marker = "broken-" + UUID.randomUUID();
        assertThat(send(post("[{" + marker).build()).statusCode()).isEqualTo(400);
        assertThat(find(Topics.DEAD_LETTER, marker).value()).contains("body is not valid JSON");
    }

    @Test
    void refusesAMissingOrWrongApiKey() throws Exception {
        var missing = HttpRequest.newBuilder(uri("/api/v1/events")).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("[]")).build();
        assertThat(send(missing).statusCode()).isEqualTo(401);
        assertThat(send(post("[]").setHeader("X-API-Key", "wrong").build()).statusCode()).isEqualTo(401);
    }

    @Test
    void refusesOversizedRequests() throws Exception {
        assertThat(send(post("[" + "1,".repeat(500) + "1]").build()).statusCode()).isEqualTo(413);
        assertThat(send(post(" ".repeat(1_048_577)).build()).statusCode()).isEqualTo(413);
    }

    @Test
    void allowsOnlyListedBrowserOrigins() throws Exception {
        assertThat(preflight("http://evil.example").statusCode()).isEqualTo(403);
        var allowed = preflight("http://allowed.example");
        assertThat(allowed.statusCode()).isEqualTo(200);
        assertThat(allowed.headers().firstValue("Access-Control-Allow-Origin")).contains("http://allowed.example");
    }

    private HttpResponse<String> preflight(String origin) throws Exception {
        return send(HttpRequest.newBuilder(uri("/api/v1/events")).header("Origin", origin)
                .header("Access-Control-Request-Method", "POST")
                .method("OPTIONS", HttpRequest.BodyPublishers.noBody()).build());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private HttpRequest.Builder post(String body) {
        return HttpRequest.newBuilder(uri("/api/v1/events")).header("Content-Type", "application/json")
                .header("X-API-Key", KEY).POST(HttpRequest.BodyPublishers.ofString(body));
    }

    private HttpResponse<String> send(HttpRequest request) throws Exception {
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String event(String id, double speed) {
        return """
                {"eventId":"%s","vehicleId":"VEH-001","eventTime":"%s","speedKmh":%s,"latitude":12.9,
                 "longitude":77.6,"fuelLevelPct":80,"engineTempC":90,"odometerKm":1200.5}"""
                .formatted(id, Instant.now(), speed);
    }

    private static ConsumerRecord<String, String> find(String topic, String text) {
        return readAll(topic).stream().filter(r -> r.value().contains(text)).findFirst().orElseThrow();
    }

    /** Reads up to the current end. The API answers after Kafka confirms, so no waiting is needed. */
    private static List<ConsumerRecord<String, String>> readAll(String topic) {
        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of(
                "bootstrap.servers", KAFKA.getBootstrapServers()), new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new org.apache.kafka.common.TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            var records = new ArrayList<ConsumerRecord<String, String>>();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            return records;
        }
    }
}
