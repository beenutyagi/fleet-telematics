package io.fleet.processor.streams;

import io.fleet.common.TelemetryEvent;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

final class JsonSerdes {

    static final JsonMapper JSON = new JsonMapper();

    /** An event with a missing field is unreadable, not an event with a zero in it. */
    private static final ObjectReader EVENT_READER = JSON.readerFor(TelemetryEvent.class)
            .with(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
            .with(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES);

    private JsonSerdes() {
    }

    /** Never throws on bad input, so one unreadable message cannot stop the processor. */
    static Serde<IncomingEvent> incoming() {
        return Serdes.serdeFrom(
                (topic, value) -> {
                    throw new UnsupportedOperationException("raw events are only read");
                },
                (topic, bytes) -> read(bytes));
    }

    private static IncomingEvent read(byte[] bytes) {
        if (bytes == null) {
            return new IncomingEvent(null, null, "message is empty");
        }
        try {
            TelemetryEvent event = EVENT_READER.readValue(bytes);
            if (event != null) {
                return new IncomingEvent(event, null, null);
            }
        } catch (JacksonException e) {
            // Reported below, with the payload.
        }
        return new IncomingEvent(null, new String(bytes, StandardCharsets.UTF_8), "message is not a telemetry event");
    }

    static Serde<Outgoing> outgoing() {
        return Serdes.serdeFrom(
                (topic, value) -> value.json().getBytes(StandardCharsets.UTF_8),
                (topic, bytes) -> new Outgoing(topic, new String(bytes, StandardCharsets.UTF_8)));
    }

    static Serde<VehicleState> vehicleState() {
        return Serdes.serdeFrom(
                (topic, value) -> value == null ? null : JSON.writeValueAsBytes(value),
                (topic, bytes) -> bytes == null ? null : JSON.readValue(bytes, VehicleState.class));
    }
}
