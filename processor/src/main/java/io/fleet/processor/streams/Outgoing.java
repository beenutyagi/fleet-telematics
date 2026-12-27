package io.fleet.processor.streams;

/** A JSON message and the topic it belongs to. */
record Outgoing(String topic, String json) {
}
