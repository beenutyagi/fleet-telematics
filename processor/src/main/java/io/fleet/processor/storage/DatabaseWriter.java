package io.fleet.processor.storage;

import io.fleet.common.Alert;
import io.fleet.common.TelemetryEvent;
import io.fleet.common.Topics;
import io.fleet.common.Trip;
import io.fleet.common.VehicleStats;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.databind.json.JsonMapper;

/**
 * Copies results from Kafka to PostgreSQL. The offset is committed after the database transaction, so a
 * crash in between repeats a batch and never skips one.
 */
@Component
class DatabaseWriter {

    private static final Logger log = LoggerFactory.getLogger(DatabaseWriter.class);

    private final FleetRepository repository;
    private final TelemetryPartitions partitions;
    private final JsonMapper json;
    private final MeterRegistry metrics;

    DatabaseWriter(FleetRepository repository, TelemetryPartitions partitions, JsonMapper json,
            MeterRegistry metrics) {
        this.repository = repository;
        this.partitions = partitions;
        this.json = json;
        this.metrics = metrics;
    }

    @KafkaListener(id = "fleet-db-events", topics = Topics.CLEAN, concurrency = "2")
    void events(List<String> messages) {
        LocalDate oldest = partitions.oldestKept();
        List<TelemetryEvent> events = new ArrayList<>();
        for (TelemetryEvent event : parse(messages, TelemetryEvent.class)) {
            LocalDate day = LocalDate.ofInstant(event.eventTime(), ZoneOffset.UTC);
            if (day.isBefore(oldest)) {
                metrics.counter("writer.events.expired").increment();
                continue;
            }
            partitions.ensure(day);
            events.add(event);
        }
        repository.saveEvents(events);
    }

    @KafkaListener(id = "fleet-db-stats", topics = Topics.VEHICLE_STATS)
    void stats(List<String> messages) {
        repository.saveStats(parse(messages, VehicleStats.class));
    }

    @KafkaListener(id = "fleet-db-trips", topics = Topics.TRIPS)
    void trips(List<String> messages) {
        repository.saveTrips(parse(messages, Trip.class));
    }

    @KafkaListener(id = "fleet-db-alerts", topics = Topics.ALERTS)
    void alerts(List<String> messages) {
        repository.saveAlerts(parse(messages, Alert.class));
    }

    private <T> List<T> parse(List<String> messages, Class<T> type) {
        return messages.stream().map(m -> json.readValue(m, type)).toList();
    }

    /** Retries forever, because skipping a batch while the database is down would lose data. */
    @Bean
    static DefaultErrorHandler retryForever() {
        var backOff = new ExponentialBackOff(1000, 2);
        backOff.setMaxInterval(15_000);
        var handler = new DefaultErrorHandler(backOff);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception error, int attempt) {
                log.error("Saving to the database failed (attempt {}); will retry", attempt, error);
            }

            @Override
            public void failedDelivery(ConsumerRecords<?, ?> records, Exception error, int attempt) {
                log.error("Saving {} messages from {} failed (attempt {}); will retry", records.count(),
                        records.partitions(), attempt, error);
            }
        });
        // By default, some errors are treated as permanent and the batch is skipped.
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
