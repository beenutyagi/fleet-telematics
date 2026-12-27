package io.fleet.common;

import java.time.Instant;
import java.util.List;

/** A message that could not be processed, kept with the reasons so it can be inspected later. */
public record DeadLetter(String source, Instant receivedAt, List<String> reasons, String payload) {
}
