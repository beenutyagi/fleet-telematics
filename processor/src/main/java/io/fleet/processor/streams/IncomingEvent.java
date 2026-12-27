package io.fleet.processor.streams;

import io.fleet.common.TelemetryEvent;

/** A raw message: either a readable event, or the reason it could not be read. */
record IncomingEvent(TelemetryEvent event, String payload, String error) {
}
