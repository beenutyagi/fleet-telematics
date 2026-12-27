package io.fleet.query;

import java.time.Instant;

/** From (inclusive) to (exclusive). Either end may be null for no limit. */
record TimeRange(Instant from, Instant to) {

    TimeRange {
        if (from != null && to != null && !from.isBefore(to)) {
            throw new BadRequestException("from must be before to");
        }
    }
}
