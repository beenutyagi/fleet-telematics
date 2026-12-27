package io.fleet.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleet.common.Topics;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class QueryApplicationTest {

    /** Uses the processor's real migrations, so a schema change that breaks a query fails here. */
    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine")
            .withCopyFileToContainer(MountableFile.forHostPath("../processor/src/main/resources/db/migration"),
                    "/docker-entrypoint-initdb.d/");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @TestConfiguration
    static class TopicsForTest {
        @Bean
        KafkaAdmin.NewTopics topics() {
            return new KafkaAdmin.NewTopics(new NewTopic(Topics.CLEAN, 1, (short) 1),
                    new NewTopic(Topics.ALERTS, 1, (short) 1));
        }
    }

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final JsonMapper JSON = new JsonMapper();

    @LocalServerPort
    int port;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    KafkaTemplate<String, String> kafka;

    private final HttpClient http = HttpClient.newHttpClient();

    /** Uses its own connection, because the application's own connections cannot write. */
    @BeforeAll
    static void insertData() throws Exception {
        try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword()); var sql = connection.createStatement()) {
            sql.execute("""
                    create table telemetry_all partition of telemetry default;
                    insert into vehicle_state select 'V-' || n, '2026-01-01T00:00:00Z', n, 12.9, 77.6, 80, 90, 1000
                    from generate_series(1, 5) n;
                    -- Two readings share each time, so paging must also use the ID.
                    insert into telemetry select 'V-1', '2026-01-01T00:00:00Z'::timestamptz + (n / 2) * interval '1 second',
                        gen_random_uuid(), n, 12.9, 77.6, 80, 90, 1000 from generate_series(0, 9) n;
                    insert into telemetry values ('V-2', '2026-01-01T00:00:00Z', gen_random_uuid(), 1, 1, 1, 1, 1, 1);
                    insert into vehicle_stats select 'V-1', '2026-01-01T00:00:00Z'::timestamptz + n * interval '1 minute',
                        '2026-01-01T00:01:00Z'::timestamptz + n * interval '1 minute', 60, 40, 50, 90, 80, 0.5, false
                    from generate_series(0, 4) n;
                    insert into trips select gen_random_uuid(), 'V-1', '2026-01-01T00:00:00Z'::timestamptz + (n / 2) * interval '1 hour',
                        '2026-01-01T00:30:00Z'::timestamptz + (n / 2) * interval '1 hour', 1, 2, 3, 4, 10, 60, false
                    from generate_series(0, 4) n;
                    insert into alerts select gen_random_uuid(), 'V-' || n, 'OVERSPEED', '2026-01-01T00:00:00Z'::timestamptz,
                        case when n <= 2 then '2026-01-01T00:05:00Z'::timestamptz end, 95, 80, 12.9, 77.6
                    from generate_series(1, 5) n;
                    insert into alerts values (gen_random_uuid(), 'V-1', 'OFFLINE', '2026-01-02T00:00:00Z', null, 60, 60, 1, 1);
                    """);
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode json(String path) throws Exception {
        var response = get(path);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return JSON.readTree(response.body());
    }

    /** Follows every page and returns one field of all items. */
    private List<String> allPages(String path, String field) throws Exception {
        List<String> values = new ArrayList<>();
        String next = "";
        do {
            JsonNode page = json(path + next);
            page.get("items").forEach(item -> values.add(item.get(field).asString()));
            JsonNode cursor = page.get("nextCursor");
            next = cursor.isNull() ? null : "&cursor=" + cursor.stringValue();
        } while (next != null);
        return values;
    }

    @Test
    void isReadyAndAnswersTheDashboardCheck() throws Exception {
        assertThat(get("/actuator/health/readiness").body()).contains("\"status\":\"UP\"");
        assertThat(get("/api/v1/status").body()).contains("\"status\":\"ok\"");
    }

    @Test
    void returnsTheLatestStateOfVehicles() throws Exception {
        assertThat(allPages("/api/v1/vehicles?limit=2", "vehicleId")).containsExactly("V-1", "V-2", "V-3", "V-4", "V-5");
        assertThat(json("/api/v1/vehicles/V-3").get("speedKmh").doubleValue()).isEqualTo(3);
        assertThat(get("/api/v1/vehicles/nope").statusCode()).isEqualTo(404);
    }

    @Test
    void pagingNeverSkipsOrRepeatsRowsWithEqualTimes() throws Exception {
        assertThat(allPages("/api/v1/vehicles/V-1/telemetry?limit=3", "eventId")).hasSize(10).doesNotHaveDuplicates();
        assertThat(allPages("/api/v1/vehicles/V-1/telemetry?limit=3", "eventTime"))
                .isSortedAccordingTo(Comparator.reverseOrder());
        assertThat(allPages("/api/v1/vehicles/V-1/trips?limit=1", "tripId")).hasSize(5).doesNotHaveDuplicates();
        assertThat(allPages("/api/v1/alerts?limit=2", "alertId")).hasSize(6).doesNotHaveDuplicates();
        assertThat(allPages("/api/v1/vehicles/V-1/stats?limit=2", "windowStart")).hasSize(5).doesNotHaveDuplicates();
        // Exactly one full page has no next page.
        assertThat(json("/api/v1/alerts?limit=6").get("nextCursor").isNull()).isTrue();
    }

    @Test
    void filtersByTimeAndAlertFields() throws Exception {
        assertThat(allPages("/api/v1/vehicles/V-1/telemetry?from=2026-01-01T00:00:01Z&to=2026-01-01T00:00:03Z",
                "eventTime")).containsExactly("2026-01-01T00:00:02Z", "2026-01-01T00:00:02Z",
                "2026-01-01T00:00:01Z", "2026-01-01T00:00:01Z");
        assertThat(allPages("/api/v1/alerts?status=OPEN", "vehicleId")).containsExactlyInAnyOrder("V-1", "V-3", "V-4", "V-5");
        assertThat(allPages("/api/v1/alerts?status=RESOLVED&vehicleId=V-1", "type")).containsExactly("OVERSPEED");
        assertThat(allPages("/api/v1/alerts?type=OFFLINE", "vehicleId")).containsExactly("V-1");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/v1/vehicles?limit=0", "/api/v1/vehicles?limit=501", "/api/v1/vehicles?limit=x",
            "/api/v1/alerts?cursor=!!", "/api/v1/alerts?cursor=YWJj", "/api/v1/alerts?type=BAD",
            "/api/v1/vehicles/V-1/trips?from=yesterday",
            "/api/v1/vehicles/V-1/telemetry?from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z"})
    void refusesBadParameters(String path) throws Exception {
        assertThat(get(path).statusCode()).isEqualTo(400);
    }

    @Test
    void treatsSqlInAParameterAsPlainText() throws Exception {
        assertThat(allPages("/api/v1/alerts?vehicleId=x%27%20or%20%271%27=%271", "alertId")).isEmpty();
    }

    @Test
    void cannotWriteToTheDatabase() {
        assertThatThrownBy(() -> jdbc.update("delete from alerts")).hasMessageContaining("read-only");
    }

    @Test
    void streamsNewestReadingsAndAlerts() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/stream")).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("text/event-stream");
        try (var lines = new BufferedReader(new InputStreamReader(response.body()))) {
            assertThat(next(lines, "ready")).isEqualTo("{}");

            String alert = "{\"alertId\":\"" + UUID.randomUUID() + "\"}";
            // The Kafka consumer may still be starting and only sees later messages, so keep sending.
            var received = CompletableFuture.supplyAsync(() -> next(lines, "vehicles"));
            for (int i = 0; i < 100 && !received.isDone(); i++) {
                kafka.send(Topics.CLEAN, "V-9", event(i, i)).get();
                kafka.send(Topics.CLEAN, "V-9", event(i - 5, 199)).get();
                Thread.sleep(200);
            }
            JsonNode update = JSON.readTree(received.get(1, TimeUnit.SECONDS));
            assertThat(update).hasSize(1);
            assertThat(update.get(0).get("vehicleId").stringValue()).isEqualTo("V-9");

            var alertReceived = CompletableFuture.supplyAsync(() -> next(lines, "alert"));
            for (int i = 0; i < 100 && !alertReceived.isDone(); i++) {
                kafka.send(Topics.ALERTS, "V-9", alert).get();
                Thread.sleep(200);
            }
            assertThat(alertReceived.get(1, TimeUnit.SECONDS)).isEqualTo(alert);
        }
    }

    private static String event(int second, double speed) {
        return """
                {"eventId":"%s","vehicleId":"V-9","eventTime":"%s","speedKmh":%s,"latitude":1,"longitude":1,
                 "fuelLevelPct":1,"engineTempC":1,"odometerKm":1}"""
                .formatted(UUID.randomUUID(), T0.plus(Duration.ofSeconds(second)), speed);
    }

    /** Returns the data of the next event with this name. */
    private static String next(BufferedReader lines, String name) {
        try {
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                if (line.equals("event:" + name)) {
                    return lines.readLine().substring("data:".length()).stripLeading();
                }
            }
            throw new AssertionError("The stream ended");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
