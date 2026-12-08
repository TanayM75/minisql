package com.tanay.minisql.model;

/**
 * Supported MiniSQL column and literal value types.
 */
public enum DataType {
    NULL((byte) 0),
    INT((byte) 1),
    DOUBLE((byte) 2),
    TEXT((byte) 3),
    BOOLEAN((byte) 4);

    private final byte tag;

    DataType(byte tag) {
        this.tag = tag;
    }

    public byte tag() {
        return tag;
    }

    public static DataType fromTag(byte tag) {
        return switch (tag) {
            case 0 -> NULL;
            case 1 -> INT;
            case 2 -> DOUBLE;
            case 3 -> TEXT;
            case 4 -> BOOLEAN;
            default -> throw new IllegalArgumentException("Unknown DataType tag: " + (tag & 0xFF));
        };
    }

    public boolean isNumeric() {
        return this == INT || this == DOUBLE;
    }
}
