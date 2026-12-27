package io.fleet.processor;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** Runs the processor as a separate program, kills it without warning halfway, and starts it again. */
@Testcontainers
class CrashRecoveryTest {

    private static final int VEHICLES = 20;
    private static final int SECONDS = 1500;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");

    @TempDir
    Path state;

    private Process processor;

    private final JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(
            POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));

    @AfterEach
    void stop() {
        if (processor != null) {
            processor.destroyForcibly();
        }
    }

    @Test
    void losesNothingAndCountsNothingTwice() throws Exception {
        sendEventsWithDuplicates();

        startProcessor();
        waitUntil("some events are stored", Duration.ofSeconds(90), () -> stored() > 0);
        processor.destroyForcibly().waitFor();
        long beforeCrash = stored();
        assertThat(beforeCrash).as("stored when the processor was killed").isLessThan(VEHICLES * SECONDS);

        startProcessor();
        waitUntil("all events are stored", Duration.ofSeconds(120), () -> stored() >= VEHICLES * SECONDS);
        waitUntil("all events are counted", Duration.ofSeconds(60), () -> counted() >= VEHICLES * SECONDS);

        assertThat(stored()).isEqualTo(VEHICLES * SECONDS);
        assertThat(counted()).isEqualTo(VEHICLES * SECONDS);
        // Each vehicle speeds once and drives one trip.
        assertThat(jdbc.queryForObject("select count(*) from alerts where type = 'OVERSPEED'", Long.class))
                .isEqualTo(VEHICLES);
        assertThat(jdbc.queryForObject("select count(*) from trips", Long.class)).isEqualTo(VEHICLES);
    }

    private long stored() {
        return count("select count(*) from telemetry");
    }

    private long counted() {
        return count("select coalesce(sum(events), 0) from vehicle_stats");
    }

    private long count(String sql) {
        // The tables do not exist until the processor has started.
        Boolean ready = jdbc.queryForObject("select to_regclass('alerts') is not null", Boolean.class);
        return Boolean.TRUE.equals(ready) ? jdbc.queryForObject(sql, Long.class) : 0;
    }

    private static void waitUntil(String what, Duration limit, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("Timed out waiting until " + what).isLessThan(deadline);
            Thread.sleep(50);
        }
    }

    private void startProcessor() throws Exception {
        String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx400m", ProcessorApplication.class.getName());
        builder.environment().putAll(Map.of(
                "CLASSPATH", classPath,
                "SERVER_PORT", "0",
                "KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "DB_URL", POSTGRES.getJdbcUrl(),
                "DB_USER", POSTGRES.getUsername(),
                "DB_PASSWORD", POSTGRES.getPassword(),
                "STATE_DIR", state.toString(),
                "PROCESSOR_SILENCE_LIMIT", "5s"));
        var output = ProcessBuilder.Redirect.appendTo(new File("target/crash-test-processor.log"));
        processor = builder.redirectOutput(output).redirectError(output).start();
    }

    private static void sendEventsWithDuplicates() throws Exception {
        Map<String, Object> config = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
        try (var admin = Admin.create(config)) {
            admin.createTopics(List.of(new NewTopic(Topics.RAW, Topics.VEHICLE_PARTITIONS, (short) 1))).all().get();
        }
        var json = new JsonMapper();
        Instant start = Instant.now().minusSeconds(SECONDS);
        List<ProducerRecord<String, String>> records = new ArrayList<>();
        for (int s = 0; s < SECONDS; s++) {
            for (int v = 0; v < VEHICLES; v++) {
                String id = "V-" + v;
                double speed = s >= 700 && s < 800 ? 100 : 50;
                var record = new ProducerRecord<>(Topics.RAW, id, json.writeValueAsString(new TelemetryEvent(
                        UUID.randomUUID().toString(), id, start.plusSeconds(s), speed, 12.9, 77.6, 80, 90, s)));
                records.add(record);
                if (s % 10 == 0) {
                    records.add(record);
                }
            }
        }
        try (var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            records.forEach(producer::send);
        }
    }
}
