package io.fleet.processor.storage;

import io.fleet.processor.ProcessorProperties;
import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Creates one telemetry partition per UTC day and removes history older than the retention period. */
@Component
class TelemetryPartitions {

    private static final Logger log = LoggerFactory.getLogger(TelemetryPartitions.class);
    private static final String PREFIX = "telemetry_";
    private static final long LOCK_ID = 7_310_001;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final int retentionDays;
    private final Clock clock = Clock.systemUTC();
    private final Set<LocalDate> known = ConcurrentHashMap.newKeySet();

    TelemetryPartitions(JdbcTemplate jdbc, TransactionTemplate transaction, ProcessorProperties properties) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.retentionDays = properties.retentionDays();
    }

    LocalDate oldestKept() {
        return LocalDate.now(clock).minusDays(retentionDays);
    }

    /** Must run before the transaction that writes to the partition, because creating one locks the table. */
    void ensure(LocalDate day) {
        if (known.contains(day)) {
            return;
        }
        String name = PREFIX + day.format(DateTimeFormatter.BASIC_ISO_DATE);
        transaction.executeWithoutResult(status -> {
            // Two writers must not create the same partition together.
            jdbc.query("select pg_advisory_xact_lock(?)", row -> { }, LOCK_ID);
            jdbc.execute("create table if not exists %s partition of telemetry for values from ('%s') to ('%s')"
                    .formatted(name, day.atStartOfDay(ZoneOffset.UTC).toOffsetDateTime(),
                            day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toOffsetDateTime()));
        });
        known.add(day);
    }

    @Scheduled(initialDelayString = "PT30S", fixedDelayString = "PT1H")
    void maintain() {
        // Made in advance, so the first events after midnight do not wait for it.
        ensure(LocalDate.now(clock).plusDays(1));

        LocalDate oldest = oldestKept();
        known.removeIf(day -> day.isBefore(oldest));
        for (String name : jdbc.queryForList(
                "select inhrelid::regclass::text from pg_inherits where inhparent = 'telemetry'::regclass",
                String.class)) {
            LocalDate day = LocalDate.parse(name.substring(PREFIX.length()), DateTimeFormatter.BASIC_ISO_DATE);
            if (day.isBefore(oldest)) {
                jdbc.execute("drop table " + name);
                log.info("Dropped telemetry for {}", day);
            }
        }
        var cutoff = oldest.atStartOfDay(ZoneOffset.UTC).toOffsetDateTime();
        jdbc.update("delete from vehicle_stats where window_start < ?", cutoff);
        jdbc.update("delete from trips where end_time < ?", cutoff);
        jdbc.update("delete from alerts where resolved_at < ?", cutoff);
    }
}
