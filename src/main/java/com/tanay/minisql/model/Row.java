package com.tanay.minisql.model;

import java.util.List;
import java.util.Objects;

/**
 * Immutable persisted table row identified by its internal 64-bit {@code rowId}.
 */
public record Row(long rowId, List<Value> values) {

    public Row {
        Objects.requireNonNull(values, "Row values must not be null");
        values = List.copyOf(values);
    }

    public Value get(int index) {
        return values.get(index);
    }

    public int size() {
        return values.size();
    }
}
