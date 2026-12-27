package io.fleet.simulator;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs the fleet in real time. While the ingestion API is down, the loop waits on the retrying client;
 * afterwards it catches up with the readings it missed, as a vehicle with a local buffer would.
 */
@Component
@ConditionalOnBooleanProperty("simulator.enabled")
class SimulationRunner implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SimulationRunner.class);
    /** Matches the ingestion API's batch limit. */
    private static final int BATCH_SIZE = 500;

    private final SimulatorProperties properties;
    private final Fleet fleet;
    private final IngestionClient client;
    private final Counter sent;
    private volatile Thread thread;

    SimulationRunner(SimulatorProperties properties, JsonMapper json, MeterRegistry metrics) {
        this.properties = properties;
        Instant start = properties.startTime() != null ? properties.startTime()
                : Instant.now().truncatedTo(ChronoUnit.MILLIS);
        this.fleet = new Fleet(properties.vehicles(), properties.seed(), start, properties.interval(),
                properties.faults(), properties.incidentInterval(), json);
        this.client = new IngestionClient(properties.ingestionUrl(), properties.apiKey(), Duration.ofMillis(500));
        this.sent = metrics.counter("simulator.messages.sent");
    }

    @Override
    public void start() {
        log.info("Starting {}", properties);
        thread = Thread.ofPlatform().name("simulation").start(this::run);
    }

    private void run() {
        try {
            for (long tick = 1; ; tick++) {
                Duration wait = Duration.between(Instant.now(), fleet.nextTickTime());
                if (wait.isPositive()) {
                    Thread.sleep(wait);
                }
                List<String> messages = fleet.nextTick();
                for (int from = 0; from < messages.size(); from += BATCH_SIZE) {
                    List<String> batch = messages.subList(from, Math.min(from + BATCH_SIZE, messages.size()));
                    client.send(batch);
                    sent.increment(batch.size());
                }
                if (tick % 60 == 0) {
                    log.info("Sent {} messages; faults injected: {}", (long) sent.count(), fleet.injected());
                }
            }
        } catch (InterruptedException e) {
            log.info("Simulation stopped");
        }
    }

    @Override
    public void stop() {
        Thread running = thread;
        thread = null;
        if (running != null) {
            running.interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return thread != null && thread.isAlive();
    }
}
