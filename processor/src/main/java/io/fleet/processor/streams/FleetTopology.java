package io.fleet.processor.streams;

import io.fleet.common.Topics;
import io.fleet.processor.ProcessorProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;

/** Reads raw events and writes each result to the topic it names. */
final class FleetTopology {

    private FleetTopology() {
    }

    static void build(StreamsBuilder builder, ProcessorProperties properties, MeterRegistry metrics) {
        var retention = properties.deduplicationWindow();
        builder.addStateStore(Stores.windowStoreBuilder(
                        Stores.persistentWindowStore(VehicleProcessor.SEEN_STORE, retention, retention, false),
                        Serdes.String(), Serdes.ByteArray())
                // Age entries by when they were written, because an event's own time may be days old.
                .withLoggingEnabled(Map.of("message.timestamp.type", "LogAppendTime")));
        builder.addStateStore(Stores.keyValueStoreBuilder(
                        Stores.inMemoryKeyValueStore(VehicleProcessor.STATE_STORE),
                        Serdes.String(), JsonSerdes.vehicleState())
                .withLoggingEnabled(Map.of()));

        builder.stream(Topics.RAW, Consumed.with(Serdes.String(), JsonSerdes.incoming()).withName("raw-events"))
                .process(() -> new VehicleProcessor(properties, metrics), Named.as("vehicle-processor"),
                        VehicleProcessor.SEEN_STORE, VehicleProcessor.STATE_STORE)
                .to((key, value, context) -> value.topic(), Produced.with(Serdes.String(), JsonSerdes.outgoing()));
    }
}
