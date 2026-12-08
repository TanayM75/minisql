package com.tanay.minisql.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Persisted table schema metadata including columns, primary key, table B+Tree root page,
 * monotonic rowId counter, and secondary B+Tree index definitions.
 */
public final class TableSchema {

    public static final int MAX_COLUMNS = 128;

    public record IndexDef(
            String name,
            String tableName,
            String columnName,
            int columnIndex,
            boolean unique,
            int rootPageId) {

        public IndexDef {
            Objects.requireNonNull(name, "index name must not be null");
            Objects.requireNonNull(tableName, "tableName must not be null");
            Objects.requireNonNull(columnName, "columnName must not be null");
            if (name.isBlank()) {
                throw new IllegalArgumentException("Index name must not be blank");
            }
            if (columnIndex < 0) {
                throw new IllegalArgumentException("columnIndex must be >= 0");
            }
            if (rootPageId <= 0) {
                throw new IllegalArgumentException("rootPageId must be > 0");
            }
        }

        public IndexDef withRootPageId(int newRootPageId) {
            return new IndexDef(name, tableName, columnName, columnIndex, unique, newRootPageId);
        }
    }

    private final String name;
    private final List<ColumnDef> columns;
    private final int primaryKeyIndex;
    private final int rootPageId;
    private final long nextRowId;
    private final Map<String, IndexDef> indexes;

    public TableSchema(
            String name,
            List<ColumnDef> columns,
            int rootPageId,
            long nextRowId,
            Map<String, IndexDef> indexes) {
        Objects.requireNonNull(name, "Table name must not be null");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Table name must not be blank");
        }
        Objects.requireNonNull(columns, "Columns must not be null");
        if (columns.isEmpty() || columns.size() > MAX_COLUMNS) {
            throw new IllegalArgumentException(
                    "Table must have between 1 and " + MAX_COLUMNS + " columns, got " + columns.size());
        }
        if (rootPageId <= 0) {
            throw new IllegalArgumentException("rootPageId must be > 0");
        }

        Set<String> seen = new HashSet<>();
        int pkIdx = -1;
        for (int i = 0; i < columns.size(); i++) {
            ColumnDef col = columns.get(i);
            String lower = col.name().toLowerCase(Locale.ROOT);
            if (!seen.add(lower)) {
                throw new IllegalArgumentException("Duplicate column name: " + col.name());
            }
            if (col.primaryKey()) {
                if (pkIdx >= 0) {
                    throw new IllegalArgumentException("Table cannot have more than one PRIMARY KEY column");
                }
                pkIdx = i;
            }
        }

        this.name = name;
        this.columns = List.copyOf(columns);
        this.primaryKeyIndex = pkIdx;
        this.rootPageId = rootPageId;
        this.nextRowId = Math.max(1L, nextRowId);
        Map<String, IndexDef> copy = new LinkedHashMap<>();
        if (indexes != null) {
            for (Map.Entry<String, IndexDef> e : indexes.entrySet()) {
                IndexDef idx = Objects.requireNonNull(e.getValue(), "IndexDef must not be null");
                if (idx.columnIndex() < 0 || idx.columnIndex() >= columns.size()) {
                    throw new IllegalArgumentException(
                            "Index '" + idx.name() + "' columnIndex " + idx.columnIndex()
                                    + " out of range for table '" + name + "' (" + columns.size() + " columns)");
                }
                copy.put(e.getKey().toLowerCase(Locale.ROOT), idx);
            }
        }
        this.indexes = Collections.unmodifiableMap(copy);
    }

    public String name() {
        return name;
    }

    public List<ColumnDef> columns() {
        return columns;
    }

    public int primaryKeyIndex() {
        return primaryKeyIndex;
    }

    public boolean hasIntPrimaryKey() {
        return primaryKeyIndex >= 0 && columns.get(primaryKeyIndex).type() == DataType.INT;
    }

    public ColumnDef primaryKeyColumn() {
        return primaryKeyIndex >= 0 ? columns.get(primaryKeyIndex) : null;
    }

    public int rootPageId() {
        return rootPageId;
    }

    public long nextRowId() {
        return nextRowId;
    }

    public Map<String, IndexDef> indexes() {
        return indexes;
    }

    public int columnIndex(String colName) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equalsIgnoreCase(colName)) {
                return i;
            }
        }
        return -1;
    }

    public IndexDef findIndexForColumn(int colIndex) {
        for (IndexDef idx : indexes.values()) {
            if (idx.columnIndex() == colIndex) {
                return idx;
            }
        }
        return null;
    }

    public List<String> columnNames() {
        List<String> names = new ArrayList<>(columns.size());
        for (ColumnDef col : columns) {
            names.add(col.name());
        }
        return names;
    }

    public TableSchema withRootPageId(int newRootPageId) {
        return new TableSchema(name, columns, newRootPageId, nextRowId, indexes);
    }

    public TableSchema withNextRowId(long newNextRowId) {
        return new TableSchema(name, columns, rootPageId, newNextRowId, indexes);
    }

    public TableSchema withIndex(IndexDef indexDef) {
        Map<String, IndexDef> updated = new LinkedHashMap<>(indexes);
        updated.put(indexDef.name().toLowerCase(Locale.ROOT), indexDef);
        return new TableSchema(name, columns, rootPageId, nextRowId, updated);
    }
}
