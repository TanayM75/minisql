package com.tanay.minisql.model;

import java.math.BigDecimal;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Immutable typed SQL value supporting SQL 3-valued comparison ({@link #sqlCompare})
 * and deterministic total ordering ({@link #compareTo}) for B+Tree indexes and sorting.
 */
public final class Value implements Comparable<Value> {

    private static final Value NULL_SINGLETON = new Value(DataType.NULL, 0L, 0.0, null, false);
    private static final Value TRUE_SINGLETON = new Value(DataType.BOOLEAN, 0L, 0.0, null, true);
    private static final Value FALSE_SINGLETON = new Value(DataType.BOOLEAN, 0L, 0.0, null, false);

    private final DataType type;
    private final long intVal;
    private final double doubleVal;
    private final String textVal;
    private final boolean boolVal;

    private Value(DataType type, long intVal, double doubleVal, String textVal, boolean boolVal) {
        this.type = type;
        this.intVal = intVal;
        this.doubleVal = doubleVal;
        this.textVal = textVal;
        this.boolVal = boolVal;
    }

    public static Value ofNull() {
        return NULL_SINGLETON;
    }

    public static Value ofInt(long v) {
        return new Value(DataType.INT, v, 0.0, null, false);
    }

    public static Value ofDouble(double v) {
        if (Double.isNaN(v)) {
            throw new IllegalArgumentException("NaN is not a supported SQL DOUBLE value");
        }
        // Normalize -0.0 to +0.0 so equality and B+Tree byte encoding agree.
        double normalized = (v == 0.0) ? 0.0 : v;
        return new Value(DataType.DOUBLE, 0L, normalized, null, false);
    }

    public static Value ofText(String s) {
        if (s == null) {
            return NULL_SINGLETON;
        }
        return new Value(DataType.TEXT, 0L, 0.0, s, false);
    }

    public static Value ofBoolean(boolean b) {
        return b ? TRUE_SINGLETON : FALSE_SINGLETON;
    }

    public DataType type() {
        return type;
    }

    public boolean isNull() {
        return type == DataType.NULL;
    }

    public long asInt() {
        if (type != DataType.INT) {
            throw new IllegalStateException("Expected INT value, got " + type);
        }
        return intVal;
    }

    public double asDouble() {
        if (type == DataType.DOUBLE) {
            return doubleVal;
        }
        if (type == DataType.INT) {
            return (double) intVal;
        }
        throw new IllegalStateException("Expected numeric value, got " + type);
    }

    public String asText() {
        if (type != DataType.TEXT) {
            throw new IllegalStateException("Expected TEXT value, got " + type);
        }
        return textVal;
    }

    public boolean asBoolean() {
        if (type != DataType.BOOLEAN) {
            throw new IllegalStateException("Expected BOOLEAN value, got " + type);
        }
        return boolVal;
    }

    /**
     * Coerces this value to match a target column {@link DataType} during INSERT/UPDATE.
     */
    public Value coerceTo(DataType target) {
        if (this.isNull()) {
            return NULL_SINGLETON;
        }
        if (this.type == target) {
            return this;
        }
        if (target == DataType.DOUBLE && this.type == DataType.INT) {
            return Value.ofDouble((double) this.intVal);
        }
        throw new IllegalArgumentException(
                "Type mismatch: cannot assign " + this.type + " value to " + target + " column");
    }

    /**
     * SQL 3-valued comparison: returns {@link OptionalInt#empty()} (UNKNOWN) if either side is NULL.
     */
    public OptionalInt sqlCompare(Value other) {
        Objects.requireNonNull(other, "other must not be null");
        if (this.isNull() || other.isNull()) {
            return OptionalInt.empty();
        }
        if (this.type == other.type) {
            return OptionalInt.of(compareSameType(other));
        }
        if (this.type.isNumeric() && other.type.isNumeric()) {
            return OptionalInt.of(compareNumeric(this, other));
        }
        throw new IllegalArgumentException(
                "Cannot compare incompatible SQL types: " + this.type + " and " + other.type);
    }

    /**
     * Deterministic total ordering for sorting, GROUP BY, DISTINCT, and B+Tree keys.
     * NULL sorts before all non-NULL values.
     */
    @Override
    public int compareTo(Value other) {
        Objects.requireNonNull(other, "other must not be null");
        if (this.isNull() && other.isNull()) {
            return 0;
        }
        if (this.isNull()) {
            return -1;
        }
        if (other.isNull()) {
            return 1;
        }
        if (this.type == other.type) {
            return compareSameType(other);
        }
        if (this.type.isNumeric() && other.type.isNumeric()) {
            return compareNumeric(this, other);
        }
        return Integer.compare(this.type.ordinal(), other.type.ordinal());
    }

    private int compareSameType(Value other) {
        return switch (this.type) {
            case NULL -> 0;
            case INT -> Long.compare(this.intVal, other.intVal);
            case DOUBLE -> Double.compare(this.doubleVal, other.doubleVal);
            case TEXT -> this.textVal.compareTo(other.textVal);
            case BOOLEAN -> Boolean.compare(this.boolVal, other.boolVal);
        };
    }

    private static int compareNumeric(Value a, Value b) {
        if (a.type == DataType.INT && b.type == DataType.INT) {
            return Long.compare(a.intVal, b.intVal);
        }
        if (a.type == DataType.DOUBLE && b.type == DataType.DOUBLE) {
            return Double.compare(a.doubleVal, b.doubleVal);
        }
        double dv = (a.type == DataType.DOUBLE) ? a.doubleVal : b.doubleVal;
        long lv = (a.type == DataType.INT) ? a.intVal : b.intVal;
        if (Double.isInfinite(dv)) {
            int cmp = dv > 0 ? -1 : 1;
            return (a.type == DataType.INT) ? cmp : -cmp;
        }
        int cmp = BigDecimal.valueOf(lv).compareTo(BigDecimal.valueOf(dv));
        return (a.type == DataType.INT) ? cmp : -cmp;
    }

    public String toDisplayString() {
        return switch (type) {
            case NULL -> "NULL";
            case INT -> Long.toString(intVal);
            case DOUBLE -> {
                if (doubleVal == Math.rint(doubleVal) && !Double.isInfinite(doubleVal)
                        && Math.abs(doubleVal) < 1e15) {
                    yield String.format(Locale.ROOT, "%.1f", doubleVal);
                }
                yield Double.toString(doubleVal);
            }
            case TEXT -> textVal;
            case BOOLEAN -> Boolean.toString(boolVal);
        };
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Value other)) {
            return false;
        }
        if (this.type != other.type) {
            return false;
        }
        return switch (this.type) {
            case NULL -> true;
            case INT -> this.intVal == other.intVal;
            case DOUBLE -> Double.doubleToLongBits(this.doubleVal) == Double.doubleToLongBits(other.doubleVal);
            case TEXT -> Objects.equals(this.textVal, other.textVal);
            case BOOLEAN -> this.boolVal == other.boolVal;
        };
    }

    @Override
    public int hashCode() {
        return switch (type) {
            case NULL -> 0;
            case INT -> Objects.hash(type, intVal);
            case DOUBLE -> Objects.hash(type, Double.doubleToLongBits(doubleVal));
            case TEXT -> Objects.hash(type, textVal);
            case BOOLEAN -> Objects.hash(type, boolVal);
        };
    }

    @Override
    public String toString() {
        return toDisplayString();
    }
}
