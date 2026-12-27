package io.fleet.simulator;

import java.time.Duration;
import java.time.Instant;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param startTime event time of the first reading; empty means now. The same seed, vehicle count,
 *                  interval, faults, incidents and start time always produce the same messages.
 * @param incidentInterval average time between incidents, such as speeding, for each vehicle; zero for none
 */
@ConfigurationProperties("simulator")
public record SimulatorProperties(
        boolean enabled,
        String ingestionUrl,
        String apiKey,
        int vehicles,
        long seed,
        Duration interval,
        Instant startTime,
        Duration incidentInterval,
        Faults faults) {

    /** Chance, from 0 to 1, that each reading gets the fault. */
    public record Faults(double duplicate, double outOfOrder, double late, double invalid) {

        public static final Faults NONE = new Faults(0, 0, 0, 0);

        public Faults {
            for (double rate : new double[] {duplicate, outOfOrder, late, invalid}) {
                if (!(rate >= 0 && rate <= 1)) {
                    throw new IllegalArgumentException("Fault rates must be between 0 and 1");
                }
            }
            if (duplicate + outOfOrder + late + invalid > 1) {
                throw new IllegalArgumentException("Fault rates must not add up to more than 1");
            }
        }
    }

    public SimulatorProperties {
        if (vehicles < 1 || vehicles > 999_999) {
            throw new IllegalArgumentException("simulator.vehicles must be between 1 and 999999");
        }
        if (interval.toMillis() < 1) {
            throw new IllegalArgumentException("simulator.interval must be at least 1ms");
        }
    }

    /** Keeps the key out of logs. */
    @Override
    public String toString() {
        return "SimulatorProperties[vehicles=%d, seed=%d, interval=%s]".formatted(vehicles, seed, interval);
    }
}
