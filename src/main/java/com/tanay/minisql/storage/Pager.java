package com.tanay.minisql.storage;

import com.tanay.minisql.wal.WalManager;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Thread-safe disk-backed page manager over {@link FileChannel} with an LRU buffer pool,
 * dirty-page tracking, savepoint rollback, free-page reuse, NO-STEAL WAL commit/rollback,
 * atomic {@code NOFOLLOW_LINKS} file opening with POSIX {@code 0600} permissions, and
 * strict page/header bounds validation.
 */
public final class Pager implements AutoCloseable {

    public static final int DEFAULT_BUFFER_POOL_PAGES = 256;
    public static final int MAX_PAGES = 1 << 20; // 1,048,576 pages (4 GiB)
    public static final int MAX_DIRTY_PAGES_PER_TXN = 16_384;

    private static final Set<PosixFilePermission> DIR_PERMISSIONS =
            PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> FILE_PERMISSIONS =
            PosixFilePermissions.fromString("rw-------");

    /**
     * Thrown when a transaction's WAL {@code COMMIT} was durably forced to disk,
     * but subsequently flushing dirty pages to the database file failed.
     * Callers must treat the in-memory database state as broken/closed and reopen to recover.
     */
    public static final class PostWalCommitException extends IOException {
        private static final long serialVersionUID = 1L;

        public PostWalCommitException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * In-memory snapshot of dirty pages and header metadata for statement-level atomicity
     * inside explicit transactions.
     */
    public static final class Savepoint {
        final int pageCount;
        final int catalogRootPageId;
        final int freeListHead;
        final int freePageCount;
        final long lastTxnId;
        final Map<Integer, byte[]> dirtyPageSnapshots;

        Savepoint(
                int pageCount,
                int catalogRootPageId,
                int freeListHead,
                int freePageCount,
                long lastTxnId,
                Map<Integer, byte[]> dirtyPageSnapshots) {
            this.pageCount = pageCount;
            this.catalogRootPageId = catalogRootPageId;
            this.freeListHead = freeListHead;
            this.freePageCount = freePageCount;
            this.lastTxnId = lastTxnId;
            this.dirtyPageSnapshots = dirtyPageSnapshots;
        }
    }

    private final Path dbPath;
    private final int maxCachedPages;
    private final FileChannel channel;
    private final LinkedHashMap<Integer, Page> bufferPool;

    private int pageCount;
    private int catalogRootPageId;
    private int freeListHead;
    private int freePageCount;
    private long lastTxnId;
    private boolean inTransaction;
    private long evictionCount;
    private boolean closed;

    public Pager(Path dbPath) throws IOException {
        this(dbPath, DEFAULT_BUFFER_POOL_PAGES, false);
    }

    public Pager(Path dbPath, int maxCachedPages) throws IOException {
        this(dbPath, maxCachedPages, false);
    }

    /**
     * Opens or creates a paged database file.
     *
     * @param deferValidation when {@code true}, defers Page 0 header &amp; alignment validation
     *                        until {@link #finalizeRecoveryAndValidate(boolean)} is called after WAL recovery.
     */
    public Pager(Path dbPath, int maxCachedPages, boolean deferValidation) throws IOException {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        if (maxCachedPages < 4) {
            throw new IllegalArgumentException("maxCachedPages must be >= 4, got " + maxCachedPages);
        }
        this.dbPath = dbPath.toAbsolutePath().normalize();
        this.maxCachedPages = maxCachedPages;
        validateTargetFile(this.dbPath);
        ensureParentDirectory(this.dbPath.getParent());

        boolean existedBefore = Files.exists(this.dbPath, LinkOption.NOFOLLOW_LINKS);
        this.bufferPool = new LinkedHashMap<>(Math.min(maxCachedPages * 2, 1024), 0.75f, true);
        this.channel = openSecureChannel(this.dbPath);
        try {
            if (!Files.isRegularFile(this.dbPath, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Database path is not a regular file: " + this.dbPath.getFileName());
            }
            if (!existedBefore) {
                applyPosixPermissions(this.dbPath, FILE_PERMISSIONS);
            }
            if (!deferValidation) {
                finalizeRecoveryAndValidate(false);
            }
        } catch (IOException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException ignored) {
                // Suppress secondary close failure.
            }
            throw e;
        }
    }

    /**
     * Validates (or initializes) Page 0 header and database file alignment after WAL recovery.
     */
    public synchronized void finalizeRecoveryAndValidate(boolean recoveredFromWal) throws IOException {
        ensureOpen();
        long fileSize = channel.size();
        if (fileSize == 0) {
            Page header = new Page(0);
            Page.initHeaderPage(header, 1, 0);
            this.pageCount = 1;
            this.catalogRootPageId = 0;
            this.freeListHead = 0;
            this.freePageCount = 0;
            this.lastTxnId = 0L;
            writePageDirect(header);
            channel.force(true);
            header.clearDirty();
            bufferPool.put(0, header);
            applyPosixPermissions(this.dbPath, FILE_PERMISSIONS);
            return;
        }

        if (fileSize < Page.PAGE_SIZE) {
            throw new IOException(
                    "Corrupt MiniSQL database file: size " + fileSize + " is smaller than a single page");
        }

        // Validate Page 0 header first before modifying file permissions or truncating torn tails.
        Page header = readPageFromDisk(0);
        Page.validateHeaderPage(header);
        readAndValidateHeaderFields(header, fileSize, recoveredFromWal);

        if (fileSize % Page.PAGE_SIZE != 0) {
            if (recoveredFromWal) {
                long alignedBytes = (long) this.pageCount * Page.PAGE_SIZE;
                if (alignedBytes > fileSize) {
                    alignedBytes = fileSize - (fileSize % Page.PAGE_SIZE);
                }
                channel.truncate(alignedBytes);
                channel.force(true);
            } else {
                throw new IOException(
                        "Corrupt MiniSQL database file: size " + fileSize
                                + " is not a multiple of " + Page.PAGE_SIZE);
            }
        }

        // Only tighten POSIX permissions on existing files after verifying valid MiniSQL magic.
        applyPosixPermissions(this.dbPath, FILE_PERMISSIONS);
        bufferPool.put(0, header);
    }

    public Path dbPath() {
        return dbPath;
    }

    public synchronized int pageCount() {
        return pageCount;
    }

    public synchronized int catalogRootPageId() {
        return catalogRootPageId;
    }

    public synchronized void setCatalogRootPageId(int catalogRootPageId) throws IOException {
        ensureOpen();
        if (catalogRootPageId < 0 || catalogRootPageId >= pageCount) {
            throw new IllegalArgumentException("Invalid catalogRootPageId: " + catalogRootPageId);
        }
        this.catalogRootPageId = catalogRootPageId;
        syncHeaderToPage0();
    }

    public synchronized int freePageCount() {
        return freePageCount;
    }

    public synchronized long lastTxnId() {
        return lastTxnId;
    }

    public synchronized long nextTxnId() {
        return ++lastTxnId;
    }

    public synchronized void advanceTxnIdAtLeast(long minTxnId) {
        if (minTxnId > this.lastTxnId) {
            this.lastTxnId = minTxnId;
        }
    }

    public synchronized long getEvictionCount() {
        return evictionCount;
    }

    public synchronized int cachedPageCount() {
        return bufferPool.size();
    }

    /**
     * Reads a page by ID through the thread-safe LRU buffer pool.
     */
    public synchronized Page getPage(int pageId) throws IOException {
        ensureOpen();
        if (pageId < 0 || pageId >= pageCount) {
            throw new IllegalArgumentException(
                    "Invalid pageId " + pageId + " (pageCount=" + pageCount + ")");
        }
        Page cached = bufferPool.get(pageId);
        if (cached != null) {
            return cached;
        }

        evictForNewEntry(pageId);
        Page loaded = readPageFromDisk(pageId);
        bufferPool.put(pageId, loaded);
        return loaded;
    }

    /**
     * Allocates a zeroed page, reusing a freed page from the free list when available.
     */
    public synchronized Page allocatePage() throws IOException {
        ensureOpen();
        if (inTransaction) {
            checkDirtyPageLimit();
        }
        if (freeListHead != 0) {
            int reusedId = freeListHead;
            if (reusedId <= 0 || reusedId >= pageCount) {
                throw new IOException("Corrupt free-page list head: " + reusedId);
            }
            Page reused = getPage(reusedId);
            int nextFree = reused.getInt(0);
            if (nextFree < 0 || nextFree >= pageCount || nextFree == reusedId) {
                throw new IOException(
                        "Corrupt free-page list pointer on page " + reusedId + ": next=" + nextFree);
            }
            freeListHead = nextFree;
            freePageCount = Math.max(0, freePageCount - 1);
            reused.zero();
            syncHeaderToPage0();
            return reused;
        }

        if (pageCount >= MAX_PAGES) {
            throw new IOException("Database reached maximum page limit of " + MAX_PAGES);
        }
        int newId = pageCount++;
        evictForNewEntry(newId);
        Page fresh = new Page(newId);
        fresh.markDirty();
        bufferPool.put(newId, fresh);
        syncHeaderToPage0();
        return fresh;
    }

    /**
     * Returns a page to the persistent free list for future reuse.
     */
    public synchronized void freePage(int pageId) throws IOException {
        ensureOpen();
        if (pageId <= 0 || pageId >= pageCount) {
            throw new IllegalArgumentException("Cannot free invalid pageId: " + pageId);
        }
        Page page = getPage(pageId);
        page.zero();
        page.putInt(0, freeListHead);
        freeListHead = pageId;
        freePageCount++;
        syncHeaderToPage0();
    }

    /**
     * Captures a statement-level in-memory savepoint for atomic rollback on mid-statement errors.
     */
    public synchronized Savepoint createSavepoint() throws IOException {
        ensureOpen();
        Map<Integer, byte[]> snapshots = new HashMap<>();
        for (Map.Entry<Integer, Page> e : bufferPool.entrySet()) {
            if (e.getValue().isDirty()) {
                snapshots.put(e.getKey(), e.getValue().copyBytes());
            }
        }
        return new Savepoint(pageCount, catalogRootPageId, freeListHead, freePageCount, lastTxnId, snapshots);
    }

    /**
     * Restores all dirty pages and header metadata back to a previously captured {@link Savepoint}.
     */
    public synchronized void restoreSavepoint(Savepoint sp) throws IOException {
        ensureOpen();
        Objects.requireNonNull(sp, "savepoint must not be null");
        // Drop any page dirtied or allocated after the savepoint.
        bufferPool.entrySet().removeIf(e ->
                e.getKey() >= sp.pageCount
                        || (e.getValue().isDirty() && !sp.dirtyPageSnapshots.containsKey(e.getKey())));

        // Restore exact pre-statement dirty page images.
        for (Map.Entry<Integer, byte[]> snap : sp.dirtyPageSnapshots.entrySet()) {
            Page restored = new Page(snap.getKey(), snap.getValue());
            restored.markDirty();
            bufferPool.put(snap.getKey(), restored);
        }

        this.pageCount = sp.pageCount;
        this.catalogRootPageId = sp.catalogRootPageId;
        this.freeListHead = sp.freeListHead;
        this.freePageCount = sp.freePageCount;
        this.lastTxnId = Math.max(this.lastTxnId, sp.lastTxnId);

        if (sp.dirtyPageSnapshots.containsKey(0)) {
            syncHeaderToPage0();
        }
    }

    /**
     * Marks the start of a NO-STEAL transaction: dirty pages remain pinned in memory
     * until {@link #commitTransaction} or discarded by {@link #rollbackTransaction}.
     */
    public synchronized void beginTransaction() {
        ensureOpen();
        this.inTransaction = true;
    }

    /**
     * Commits all dirty pages durably via WAL (if provided) and then flushes to the database file.
     * Throws {@link PostWalCommitException} if the WAL commit succeeded but flushing `.db` failed.
     */
    public synchronized void commitTransaction(long txnId, WalManager wal) throws IOException {
        ensureOpen();
        this.lastTxnId = Math.max(this.lastTxnId, txnId);
        syncHeaderToPage0();

        List<Page> dirty = new ArrayList<>();
        for (Page p : bufferPool.values()) {
            if (p.isDirty()) {
                dirty.add(p);
            }
        }

        if (dirty.size() > MAX_DIRTY_PAGES_PER_TXN) {
            throw new IOException(
                    "Transaction modified " + dirty.size()
                            + " pages, exceeding limit of " + MAX_DIRTY_PAGES_PER_TXN);
        }

        if (!dirty.isEmpty()) {
            boolean walCommitted = false;
            if (wal != null) {
                wal.writeBegin(txnId);
                for (Page p : dirty) {
                    wal.writePage(txnId, p.pageId(), p.copyBytes());
                }
                wal.writeCommit(txnId);
                wal.force();
                walCommitted = true;
            }

            try {
                for (Page p : dirty) {
                    writePageDirect(p);
                    p.clearDirty();
                }
                channel.force(true);
            } catch (IOException | RuntimeException e) {
                if (walCommitted) {
                    throw new PostWalCommitException(
                            "Transaction committed to WAL but failed while flushing database file", e);
                }
                throw e;
            }

            if (wal != null) {
                try {
                    wal.writeCheckpoint(txnId);
                    wal.truncateAndReset();
                } catch (IOException e) {
                    // Data is already durable in .db; log warning and continue cleanly.
                    System.err.println("[MiniSQL] Warning: post-commit WAL checkpoint failed: " + e.getMessage());
                }
            }
        }

        this.inTransaction = false;
        evictToLimit(-1);
    }

    /**
     * Discards all uncommitted dirty pages in memory and restores header metadata from disk
     * while preserving monotonic {@code lastTxnId} and avoiding redundant WAL growth on NO-STEAL rollbacks.
     */
    public synchronized void rollbackTransaction(long txnId, WalManager wal) throws IOException {
        ensureOpen();
        long prevLastTxnId = Math.max(this.lastTxnId, txnId);
        bufferPool.entrySet().removeIf(e -> e.getValue().isDirty());
        this.inTransaction = false;
        reloadHeaderFromDisk();
        this.lastTxnId = Math.max(prevLastTxnId, this.lastTxnId);
    }

    /**
     * Flushes all dirty pages directly to disk (used outside explicit WAL transactions or on close).
     */
    public synchronized void flushAll() throws IOException {
        ensureOpen();
        syncHeaderToPage0();
        for (Page p : bufferPool.values()) {
            if (p.isDirty()) {
                writePageDirect(p);
                p.clearDirty();
            }
        }
        channel.force(true);
    }

    /**
     * Applies a committed page image during WAL crash recovery directly to the database file
     * and enforces the LRU buffer pool cap to prevent unbounded memory growth.
     */
    public synchronized void applyRecoveredPage(int pageId, byte[] pageBytes) throws IOException {
        ensureOpen();
        if (pageId < 0 || pageId >= MAX_PAGES) {
            throw new IOException("Invalid WAL recovered pageId: " + pageId);
        }
        Page recovered = new Page(pageId, pageBytes);
        writePageDirect(recovered);
        recovered.clearDirty();
        if (pageId >= pageCount) {
            pageCount = pageId + 1;
        }
        bufferPool.put(pageId, recovered);
        if (pageId == 0) {
            Page.validateHeaderPage(recovered);
            readHeaderFieldsRaw(recovered);
        }
        evictToLimit(-1);
    }

    public synchronized void forceDisk() throws IOException {
        ensureOpen();
        channel.force(true);
    }

    /**
     * Reloads Page 0 metadata directly from disk (e.g., after recovery or rollback).
     */
    public synchronized void reloadHeaderFromDisk() throws IOException {
        Page header = readPageFromDisk(0);
        Page.validateHeaderPage(header);
        readAndValidateHeaderFields(header, channel.size(), false);
        bufferPool.put(0, header);
    }

    private void readHeaderFieldsRaw(Page header) {
        this.pageCount = header.getInt(Page.HEADER_OFFSET_PAGE_COUNT);
        this.catalogRootPageId = header.getInt(Page.HEADER_OFFSET_CATALOG_ROOT);
        this.freeListHead = header.getInt(Page.HEADER_OFFSET_FREE_HEAD);
        this.freePageCount = header.getInt(Page.HEADER_OFFSET_FREE_COUNT);
        this.lastTxnId = header.getLong(Page.HEADER_OFFSET_LAST_TXN_ID);
    }

    private void readAndValidateHeaderFields(Page header, long fileSize, boolean allowTruncatedTail)
            throws IOException {
        int hdrPageCount = header.getInt(Page.HEADER_OFFSET_PAGE_COUNT);
        int hdrCatalogRoot = header.getInt(Page.HEADER_OFFSET_CATALOG_ROOT);
        int hdrFreeHead = header.getInt(Page.HEADER_OFFSET_FREE_HEAD);
        int hdrFreeCount = header.getInt(Page.HEADER_OFFSET_FREE_COUNT);
        long hdrLastTxnId = header.getLong(Page.HEADER_OFFSET_LAST_TXN_ID);

        long diskPages = fileSize / Page.PAGE_SIZE;
        if (diskPages > MAX_PAGES) {
            throw new IOException("Database file exceeds maximum page limit: " + diskPages);
        }
        if (hdrPageCount < 1 || hdrPageCount > MAX_PAGES) {
            throw new IOException("Corrupt Page 0 header: invalid pageCount=" + hdrPageCount);
        }
        if (!allowTruncatedTail && hdrPageCount > diskPages) {
            throw new IOException(
                    "Corrupt Page 0 header: pageCount (" + hdrPageCount + ") exceeds file pages (" + diskPages + ")");
        }
        int effectivePageCount = allowTruncatedTail
                ? Math.min(hdrPageCount, (int) Math.max(1L, diskPages))
                : Math.max(hdrPageCount, (int) diskPages);

        if (hdrCatalogRoot < 0 || hdrCatalogRoot >= effectivePageCount) {
            throw new IOException("Corrupt Page 0 header: invalid catalogRootPageId=" + hdrCatalogRoot);
        }
        if (hdrFreeHead < 0 || hdrFreeHead >= effectivePageCount) {
            throw new IOException("Corrupt Page 0 header: invalid freeListHead=" + hdrFreeHead);
        }
        if (hdrFreeCount < 0 || hdrFreeCount >= effectivePageCount) {
            throw new IOException("Corrupt Page 0 header: invalid freePageCount=" + hdrFreeCount);
        }

        this.pageCount = effectivePageCount;
        this.catalogRootPageId = hdrCatalogRoot;
        this.freeListHead = hdrFreeHead;
        this.freePageCount = hdrFreeCount;
        this.lastTxnId = Math.max(0L, hdrLastTxnId);
    }

    private void syncHeaderToPage0() throws IOException {
        Page header = bufferPool.get(0);
        if (header == null) {
            header = readPageFromDisk(0);
            bufferPool.put(0, header);
        }
        header.putInt(Page.HEADER_OFFSET_PAGE_COUNT, pageCount);
        header.putInt(Page.HEADER_OFFSET_CATALOG_ROOT, catalogRootPageId);
        header.putInt(Page.HEADER_OFFSET_FREE_HEAD, freeListHead);
        header.putInt(Page.HEADER_OFFSET_FREE_COUNT, freePageCount);
        header.putLong(Page.HEADER_OFFSET_LAST_TXN_ID, lastTxnId);
    }

    private void checkDirtyPageLimit() throws IOException {
        int dirtyCount = 0;
        for (Page p : bufferPool.values()) {
            if (p.isDirty()) {
                dirtyCount++;
            }
        }
        if (dirtyCount >= MAX_DIRTY_PAGES_PER_TXN) {
            throw new IOException(
                    "Transaction exceeds maximum dirty page limit of " + MAX_DIRTY_PAGES_PER_TXN);
        }
    }

    private void evictForNewEntry(int protectedPageId) throws IOException {
        evictDownTo(maxCachedPages - 1, protectedPageId);
    }

    private void evictToLimit(int protectedPageId) throws IOException {
        evictDownTo(maxCachedPages, protectedPageId);
    }

    private void evictDownTo(int targetSize, int protectedPageId) throws IOException {
        while (bufferPool.size() > targetSize) {
            boolean evicted = false;
            Iterator<Map.Entry<Integer, Page>> it = bufferPool.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Integer, Page> entry = it.next();
                int id = entry.getKey();
                if (id != 0 && id != protectedPageId && !entry.getValue().isDirty()) {
                    it.remove();
                    evictionCount++;
                    evicted = true;
                    break;
                }
            }
            if (evicted) {
                continue;
            }
            if (inTransaction) {
                break;
            }
            Iterator<Map.Entry<Integer, Page>> dirtyIt = bufferPool.entrySet().iterator();
            while (dirtyIt.hasNext()) {
                Map.Entry<Integer, Page> entry = dirtyIt.next();
                int id = entry.getKey();
                if (id != 0 && id != protectedPageId) {
                    Page p = entry.getValue();
                    writePageDirect(p);
                    p.clearDirty();
                    dirtyIt.remove();
                    evictionCount++;
                    evicted = true;
                    break;
                }
            }
            if (!evicted) {
                break;
            }
        }
    }

    private Page readPageFromDisk(int pageId) throws IOException {
        byte[] buf = new byte[Page.PAGE_SIZE];
        long offset = (long) pageId * Page.PAGE_SIZE;
        if (offset < channel.size()) {
            ByteBuffer bb = ByteBuffer.wrap(buf);
            long pos = offset;
            while (bb.hasRemaining()) {
                int read = channel.read(bb, pos);
                if (read == -1) {
                    Arrays.fill(buf, bb.position(), Page.PAGE_SIZE, (byte) 0);
                    break;
                }
                pos += read;
            }
        }
        return new Page(pageId, buf);
    }

    private void writePageDirect(Page page) throws IOException {
        long offset = (long) page.pageId() * Page.PAGE_SIZE;
        ByteBuffer bb = ByteBuffer.wrap(page.copyBytes());
        long pos = offset;
        while (bb.hasRemaining()) {
            int written = channel.write(bb, pos);
            pos += written;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Pager is already closed");
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (!inTransaction) {
                for (Page p : bufferPool.values()) {
                    if (p.isDirty()) {
                        writePageDirect(p);
                        p.clearDirty();
                    }
                }
                channel.force(true);
            }
        } finally {
            bufferPool.clear();
            channel.close();
        }
    }

    public static FileChannel openSecureChannel(Path target) throws IOException {
        Set<OpenOption> options = Set.of(
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS);
        try {
            return FileChannel.open(target, options, PosixFilePermissions.asFileAttribute(FILE_PERMISSIONS));
        } catch (UnsupportedOperationException ignored) {
            return FileChannel.open(target, options);
        }
    }

    public static void validateTargetFile(Path target) throws IOException {
        if (Files.isSymbolicLink(target)) {
            throw new IOException("Refusing to use symbolic link: " + target.getFileName());
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Path is not a regular file: " + target.getFileName());
        }
    }

    public static void ensureParentDirectory(Path parent) throws IOException {
        if (parent == null) {
            return;
        }
        if (!Files.exists(parent)) {
            try {
                Files.createDirectories(parent, PosixFilePermissions.asFileAttribute(DIR_PERMISSIONS));
            } catch (UnsupportedOperationException ignored) {
                Files.createDirectories(parent);
            }
        } else if (!Files.isDirectory(parent)) {
            throw new IOException("Parent path is not a directory");
        }
    }

    public static void applyPosixPermissions(Path target, Set<PosixFilePermission> perms) throws IOException {
        try {
            Files.setPosixFilePermissions(target, perms);
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem: best-effort.
        }
    }
}
