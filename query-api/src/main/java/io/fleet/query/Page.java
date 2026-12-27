package io.fleet.query;

import java.util.List;
import java.util.function.Function;

/** @param nextCursor pass this back to get the next page; null on the last page */
record Page<T>(List<T> items, String nextCursor) {

    /** @param rows up to one row more than the limit, which shows whether another page exists */
    static <T> Page<T> of(List<T> rows, int limit, Function<T, String> cursor) {
        if (rows.size() <= limit) {
            return new Page<>(rows, null);
        }
        List<T> items = List.copyOf(rows.subList(0, limit));
        return new Page<>(items, cursor.apply(items.getLast()));
    }
}
