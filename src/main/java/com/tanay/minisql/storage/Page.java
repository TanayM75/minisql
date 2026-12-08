package com.tanay.minisql.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Fixed 4096-byte disk page with database file header constants for Page 0.
 */
public final class Page {

    public static final int PAGE_SIZE = 4096;

    // Page 0 (Database File Header) layout
    public static final byte[] FILE_MAGIC = "MINISQL1".getBytes(StandardCharsets.US_ASCII);
    public static final int FORMAT_VERSION = 1;
    public static final int HEADER_OFFSET_MAGIC = 0;         // 8 bytes
    public static final int HEADER_OFFSET_VERSION = 8;       // int
    public static final int HEADER_OFFSET_PAGE_SIZE = 12;    // int
    public static final int HEADER_OFFSET_PAGE_COUNT = 16;   // int
    public static final int HEADER_OFFSET_CATALOG_ROOT = 20; // int
    public static final int HEADER_OFFSET_FREE_HEAD = 24;    // int
    public static final int HEADER_OFFSET_FREE_COUNT = 28;   // int
    public static final int HEADER_OFFSET_LAST_TXN_ID = 32;  // long

    private final int pageId;
    private final byte[] data;
    private boolean dirty;

    public Page(int pageId) {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        this.pageId = pageId;
        this.data = new byte[PAGE_SIZE];
        this.dirty = false;
    }

    public Page(int pageId, byte[] rawData) {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        Objects.requireNonNull(rawData, "rawData must not be null");
        if (rawData.length != PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "Page data must be exactly " + PAGE_SIZE + " bytes, got " + rawData.length);
        }
        this.pageId = pageId;
        this.data = rawData.clone();
        this.dirty = false;
    }

    public int pageId() {
        return pageId;
    }

    public boolean isDirty() {
        return dirty;
    }

    public void markDirty() {
        this.dirty = true;
    }

    public void clearDirty() {
        this.dirty = false;
    }

    public void zero() {
        Arrays.fill(data, (byte) 0);
        this.dirty = true;
    }

    public byte[] copyBytes() {
        return data.clone();
    }

    public ByteBuffer readBuffer() {
        return ByteBuffer.wrap(data).asReadOnlyBuffer();
    }

    public ByteBuffer writeBuffer() {
        this.dirty = true;
        return ByteBuffer.wrap(data);
    }

    public byte getByte(int offset) {
        return data[offset];
    }

    public void putByte(int offset, byte value) {
        data[offset] = value;
        this.dirty = true;
    }

    public short getShort(int offset) {
        return ByteBuffer.wrap(data, offset, 2).getShort();
    }

    public void putShort(int offset, short value) {
        ByteBuffer.wrap(data, offset, 2).putShort(value);
        this.dirty = true;
    }

    public int getInt(int offset) {
        return ByteBuffer.wrap(data, offset, 4).getInt();
    }

    public void putInt(int offset, int value) {
        ByteBuffer.wrap(data, offset, 4).putInt(value);
        this.dirty = true;
    }

    public long getLong(int offset) {
        return ByteBuffer.wrap(data, offset, 8).getLong();
    }

    public void putLong(int offset, long value) {
        ByteBuffer.wrap(data, offset, 8).putLong(value);
        this.dirty = true;
    }

    public void getBytes(int offset, byte[] dst, int dstOffset, int length) {
        System.arraycopy(data, offset, dst, dstOffset, length);
    }

    public void putBytes(int offset, byte[] src, int srcOffset, int length) {
        System.arraycopy(src, srcOffset, data, offset, length);
        this.dirty = true;
    }

    public void replaceAllBytes(byte[] src) {
        if (src.length != PAGE_SIZE) {
            throw new IllegalArgumentException("Expected " + PAGE_SIZE + " bytes");
        }
        System.arraycopy(src, 0, data, 0, PAGE_SIZE);
        this.dirty = true;
    }

    /**
     * Initializes Page 0 with magic bytes, format version, page size, and initial metadata.
     */
    public static void initHeaderPage(Page page0, int pageCount, int catalogRootPageId) {
        page0.zero();
        page0.putBytes(HEADER_OFFSET_MAGIC, FILE_MAGIC, 0, FILE_MAGIC.length);
        page0.putInt(HEADER_OFFSET_VERSION, FORMAT_VERSION);
        page0.putInt(HEADER_OFFSET_PAGE_SIZE, PAGE_SIZE);
        page0.putInt(HEADER_OFFSET_PAGE_COUNT, pageCount);
        page0.putInt(HEADER_OFFSET_CATALOG_ROOT, catalogRootPageId);
        page0.putInt(HEADER_OFFSET_FREE_HEAD, 0);
        page0.putInt(HEADER_OFFSET_FREE_COUNT, 0);
        page0.putLong(HEADER_OFFSET_LAST_TXN_ID, 0L);
    }

    /**
     * Validates Page 0 magic bytes, version, and page size.
     */
    public static void validateHeaderPage(Page page0) {
        byte[] magic = new byte[FILE_MAGIC.length];
        page0.getBytes(HEADER_OFFSET_MAGIC, magic, 0, magic.length);
        if (!Arrays.equals(FILE_MAGIC, magic)) {
            throw new IllegalStateException("Invalid MiniSQL database file header (bad magic)");
        }
        int version = page0.getInt(HEADER_OFFSET_VERSION);
        if (version != FORMAT_VERSION) {
            throw new IllegalStateException("Unsupported MiniSQL format version: " + version);
        }
        int pageSize = page0.getInt(HEADER_OFFSET_PAGE_SIZE);
        if (pageSize != PAGE_SIZE) {
            throw new IllegalStateException("Unsupported MiniSQL page size: " + pageSize);
        }
    }
}
