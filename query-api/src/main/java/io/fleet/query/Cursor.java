package io.fleet.query;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.UUID;

/**
 * The position after one row of a list sorted by time and ID. Unlike a page number, it still points to the
 * same place after new rows are added at the top.
 */
record Cursor(Instant time, UUID id) {

    static String encode(Instant time, String id) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((time + "|" + id).getBytes(StandardCharsets.UTF_8));
    }

    /** Returns null when there is no cursor, which means the first page. */
    static Cursor decode(String text) {
        if (text == null) {
            return null;
        }
        try {
            String[] parts = new String(Base64.getUrlDecoder().decode(text), StandardCharsets.UTF_8).split("\\|");
            if (parts.length == 2) {
                return new Cursor(Instant.parse(parts[0]), UUID.fromString(parts[1]));
            }
        } catch (IllegalArgumentException | DateTimeParseException e) {
            // Reported below.
        }
        throw new BadRequestException("cursor is not valid");
    }
}
