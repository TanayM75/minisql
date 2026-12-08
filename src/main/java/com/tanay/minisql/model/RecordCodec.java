package com.tanay.minisql.model;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic binary codec for rows, typed values, sortable B+Tree keys, and table schemas.
 * Enforces strict length/count bounds on both encoding and decoding, with zero Java serialization.
 */
public final class RecordCodec {

    public static final int MAX_RECORD_BYTES = 1600;
    public static final int MAX_KEY_BYTES = 256;
    public static final int MAX_STRING_BYTES = 1024;
    public static final int MAX_COLUMNS = TableSchema.MAX_COLUMNS;
    public static final int MAX_INDEXES_PER_TABLE = 32;

    private static final byte ROW_FORMAT_VERSION = 1;
    private static final byte SCHEMA_FORMAT_VERSION = 1;

    private RecordCodec() {
    }

    // ==================== Row Encoding / Decoding ====================

    public static byte[] encodeRow(Row row) {
        Objects.requireNonNull(row, "row must not be null");
        List<Value> values = row.values();
        if (values.size() > MAX_COLUMNS) {
            throw new IllegalArgumentException("Row column count exceeds limit of " + MAX_COLUMNS);
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        out.write(ROW_FORMAT_VERSION);
        writeLong(out, row.rowId());
        writeShort(out, values.size());

        for (Value v : values) {
            writeTaggedValue(out, v);
        }

        byte[] encoded = out.toByteArray();
        if (encoded.length > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException(
                    "Encoded row size (" + encoded.length + " bytes) exceeds maximum of "
                            + MAX_RECORD_BYTES + " bytes");
        }
        return encoded;
    }

    public static Row decodeRow(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        if (bytes.length == 0 || bytes.length > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("Invalid encoded row size: " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte version = readByte(buf);
        if (version != ROW_FORMAT_VERSION) {
            throw new IllegalArgumentException("Unsupported row format version: " + version);
        }
        long rowId = readLong(buf);
        int colCount = readUnsignedShort(buf);
        if (colCount > MAX_COLUMNS) {
            throw new IllegalArgumentException("Row column count exceeds limit: " + colCount);
        }

        List<Value> values = new ArrayList<>(colCount);
        for (int i = 0; i < colCount; i++) {
            values.add(readTaggedValue(buf));
        }
        if (buf.hasRemaining()) {
            throw new IllegalArgumentException("Trailing bytes found in encoded row");
        }
        return new Row(rowId, values);
    }

    // ==================== Sort-Preserving B+Tree Keys ====================

    /**
     * Encodes a 64-bit signed integer into 8 big-endian bytes whose unsigned lexicographical
     * order matches signed numeric order.
     */
    public static byte[] encodeSortableLong(long value) {
        long flipped = value ^ Long.MIN_VALUE;
        byte[] out = new byte[8];
        for (int i = 7; i >= 0; i--) {
            out[i] = (byte) (flipped & 0xFF);
            flipped >>>= 8;
        }
        return out;
    }

    public static long decodeSortableLong(byte[] bytes, int offset) {
        if (bytes == null || offset < 0 || offset + 8 > bytes.length) {
            throw new IllegalArgumentException("Invalid sortable long buffer");
        }
        long flipped = 0L;
        for (int i = 0; i < 8; i++) {
            flipped = (flipped << 8) | (bytes[offset + i] & 0xFFL);
        }
        return flipped ^ Long.MIN_VALUE;
    }

    /**
     * Encodes a typed {@link Value} into bytes whose unsigned lexicographical order matches
     * {@link Value#compareTo(Value)} for same-type values and NULL-first ordering.
     */
    public static byte[] encodeSortableValue(Value value) {
        Objects.requireNonNull(value, "value must not be null");
        ByteArrayOutputStream out = new ByteArrayOutputStream(32);
        writeSortableValue(out, value);
        byte[] bytes = out.toByteArray();
        if (bytes.length > MAX_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "Encoded index key exceeds maximum of " + MAX_KEY_BYTES + " bytes");
        }
        return bytes;
    }

    /**
     * Encodes a secondary index composite key {@code (value, rowId)} so duplicate column
     * values remain unique in the B+Tree while preserving exact value ordering for range scans.
     */
    public static byte[] encodeIndexKey(Value value, long rowId) {
        Objects.requireNonNull(value, "value must not be null");
        ByteArrayOutputStream out = new ByteArrayOutputStream(40);
        writeSortableValue(out, value);
        out.writeBytes(encodeSortableLong(rowId));
        byte[] bytes = out.toByteArray();
        if (bytes.length > MAX_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "Encoded composite index key exceeds maximum of " + MAX_KEY_BYTES + " bytes");
        }
        return bytes;
    }

    /**
     * Extracts the trailing 8-byte {@code rowId} from a composite secondary index key.
     */
    public static long extractRowIdFromIndexKey(byte[] compositeKey) {
        if (compositeKey == null || compositeKey.length < 9) {
            throw new IllegalArgumentException("Invalid composite index key length");
        }
        return decodeSortableLong(compositeKey, compositeKey.length - 8);
    }

    /**
     * Encodes a UTF-8 string key (such as a catalog table name) into sortable bytes.
     */
    public static byte[] encodeCatalogKey(String tableNameLower) {
        return encodeSortableValue(Value.ofText(tableNameLower));
    }

    private static void writeSortableValue(ByteArrayOutputStream out, Value value) {
        switch (value.type()) {
            case NULL -> out.write(0x00);
            case BOOLEAN -> {
                out.write(0x01);
                out.write(value.asBoolean() ? 0x01 : 0x00);
            }
            case INT -> {
                out.write(0x02);
                out.writeBytes(encodeSortableLong(value.asInt()));
            }
            case DOUBLE -> {
                out.write(0x03);
                long bits = Double.doubleToLongBits(value.asDouble());
                long sortable = (bits >= 0) ? (bits ^ Long.MIN_VALUE) : ~bits;
                for (int i = 7; i >= 0; i--) {
                    out.write((int) ((sortable >>> (i * 8)) & 0xFF));
                }
            }
            case TEXT -> {
                out.write(0x04);
                byte[] utf8 = value.asText().getBytes(StandardCharsets.UTF_8);
                if (utf8.length > MAX_KEY_BYTES - 12) {
                    throw new IllegalArgumentException(
                            "Indexed TEXT value exceeds maximum key length");
                }
                // Escape 0x00 as 0x00 0xFF and terminate with 0x00 0x00 so variable-length
                // text keys preserve lexicographical ordering even when followed by rowId.
                for (byte b : utf8) {
                    if (b == 0x00) {
                        out.write(0x00);
                        out.write(0xFF);
                    } else {
                        out.write(b & 0xFF);
                    }
                }
                out.write(0x00);
                out.write(0x00);
            }
        }
    }

    // ==================== TableSchema Catalog Codec ====================

    public static byte[] encodeTableSchema(TableSchema schema) {
        Objects.requireNonNull(schema, "schema must not be null");
        if (schema.indexes().size() > MAX_INDEXES_PER_TABLE) {
            throw new IllegalArgumentException("Too many indexes on table: " + schema.indexes().size());
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        out.write(SCHEMA_FORMAT_VERSION);
        writeString(out, schema.name());
        writeInt(out, schema.rootPageId());
        writeLong(out, schema.nextRowId());

        List<ColumnDef> cols = schema.columns();
        writeShort(out, cols.size());
        for (ColumnDef col : cols) {
            writeString(out, col.name());
            out.write(col.type().tag());
            int flags = (col.primaryKey() ? 1 : 0)
                    | (col.notNull() ? 2 : 0)
                    | (col.unique() ? 4 : 0);
            out.write(flags);
        }

        writeShort(out, schema.indexes().size());
        for (TableSchema.IndexDef idx : schema.indexes().values()) {
            writeString(out, idx.name());
            writeString(out, idx.columnName());
            writeShort(out, idx.columnIndex());
            out.write(idx.unique() ? 1 : 0);
            writeInt(out, idx.rootPageId());
        }

        byte[] encoded = out.toByteArray();
        if (encoded.length > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException(
                    "Encoded table schema exceeds maximum catalog record size of " + MAX_RECORD_BYTES);
        }
        return encoded;
    }

    public static TableSchema decodeTableSchema(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        if (bytes.length == 0 || bytes.length > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("Invalid encoded schema size: " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte version = readByte(buf);
        if (version != SCHEMA_FORMAT_VERSION) {
            throw new IllegalArgumentException("Unsupported schema format version: " + version);
        }

        String tableName = readString(buf);
        int rootPageId = readInt(buf);
        long nextRowId = readLong(buf);

        int colCount = readUnsignedShort(buf);
        if (colCount == 0 || colCount > MAX_COLUMNS) {
            throw new IllegalArgumentException("Invalid column count in schema: " + colCount);
        }
        List<ColumnDef> cols = new ArrayList<>(colCount);
        for (int i = 0; i < colCount; i++) {
            String colName = readString(buf);
            DataType type = DataType.fromTag(readByte(buf));
            int flags = readByte(buf) & 0xFF;
            boolean pk = (flags & 1) != 0;
            boolean notNull = (flags & 2) != 0;
            boolean unique = (flags & 4) != 0;
            cols.add(new ColumnDef(colName, type, pk, notNull, unique));
        }

        int idxCount = readUnsignedShort(buf);
        if (idxCount > MAX_INDEXES_PER_TABLE) {
            throw new IllegalArgumentException("Invalid index count in schema: " + idxCount);
        }
        Map<String, TableSchema.IndexDef> indexes = new LinkedHashMap<>();
        for (int i = 0; i < idxCount; i++) {
            String idxName = readString(buf);
            String colName = readString(buf);
            int colIdx = readUnsignedShort(buf);
            boolean unique = readByte(buf) != 0;
            int idxRootPageId = readInt(buf);
            indexes.put(idxName, new TableSchema.IndexDef(idxName, tableName, colName, colIdx, unique, idxRootPageId));
        }

        if (buf.hasRemaining()) {
            throw new IllegalArgumentException("Trailing bytes found in encoded schema");
        }
        return new TableSchema(tableName, cols, rootPageId, nextRowId, indexes);
    }

    // ==================== Primitive Helpers ====================

    private static void writeTaggedValue(ByteArrayOutputStream out, Value v) {
        Objects.requireNonNull(v, "Value must not be null");
        out.write(v.type().tag());
        switch (v.type()) {
            case NULL -> {
                // No payload
            }
            case INT -> writeLong(out, v.asInt());
            case DOUBLE -> writeLong(out, Double.doubleToLongBits(v.asDouble()));
            case TEXT -> writeString(out, v.asText());
            case BOOLEAN -> out.write(v.asBoolean() ? 1 : 0);
        }
    }

    private static Value readTaggedValue(ByteBuffer buf) {
        DataType type = DataType.fromTag(readByte(buf));
        return switch (type) {
            case NULL -> Value.ofNull();
            case INT -> Value.ofInt(readLong(buf));
            case DOUBLE -> Value.ofDouble(Double.longBitsToDouble(readLong(buf)));
            case TEXT -> Value.ofText(readString(buf));
            case BOOLEAN -> Value.ofBoolean(readByte(buf) != 0);
        };
    }

    private static void writeString(ByteArrayOutputStream out, String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        if (utf8.length > MAX_STRING_BYTES) {
            throw new IllegalArgumentException(
                    "String byte length (" + utf8.length + ") exceeds maximum of " + MAX_STRING_BYTES);
        }
        writeShort(out, utf8.length);
        out.writeBytes(utf8);
    }

    private static String readString(ByteBuffer buf) {
        int len = readUnsignedShort(buf);
        if (len > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("Encoded string length exceeds maximum: " + len);
        }
        if (buf.remaining() < len) {
            throw new IllegalArgumentException("Truncated string in binary record");
        }
        byte[] utf8 = new byte[len];
        buf.get(utf8);
        return new String(utf8, StandardCharsets.UTF_8);
    }

    private static void writeShort(ByteArrayOutputStream out, int v) {
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    private static void writeInt(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    private static void writeLong(ByteArrayOutputStream out, long v) {
        for (int i = 7; i >= 0; i--) {
            out.write((int) ((v >>> (i * 8)) & 0xFF));
        }
    }

    private static byte readByte(ByteBuffer buf) {
        if (buf.remaining() < 1) {
            throw new IllegalArgumentException("Unexpected end of binary record");
        }
        return buf.get();
    }

    private static int readUnsignedShort(ByteBuffer buf) {
        if (buf.remaining() < 2) {
            throw new IllegalArgumentException("Unexpected end of binary record");
        }
        return buf.getShort() & 0xFFFF;
    }

    private static int readInt(ByteBuffer buf) {
        if (buf.remaining() < 4) {
            throw new IllegalArgumentException("Unexpected end of binary record");
        }
        return buf.getInt();
    }

    private static long readLong(ByteBuffer buf) {
        if (buf.remaining() < 8) {
            throw new IllegalArgumentException("Unexpected end of binary record");
        }
        return buf.getLong();
    }
}
