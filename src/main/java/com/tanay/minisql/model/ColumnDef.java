package com.tanay.minisql.model;

import java.util.Objects;

/**
 * Column metadata inside a {@link TableSchema}.
 */
public record ColumnDef(
        String name,
        DataType type,
        boolean primaryKey,
        boolean notNull,
        boolean unique) {

    public ColumnDef {
        Objects.requireNonNull(name, "Column name must not be null");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Column name must not be blank");
        }
        Objects.requireNonNull(type, "Column type must not be null");
        if (type == DataType.NULL) {
            throw new IllegalArgumentException("Column type cannot be NULL");
        }
        if (primaryKey) {
            notNull = true;
            unique = true;
        }
    }
}
