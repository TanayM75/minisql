package com.tanay.minisql.wal;

import com.tanay.minisql.storage.Page;
import com.tanay.minisql.storage.Pager;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.zip.CRC32;

/**
 * Write-Ahead Log (WAL) manager providing ACID durability and crash recovery.
 *
 * <p>Frame wire format:
 * <pre>
 *   [4B magic: 0x4D57414C "MWAL"]
 *   [1B type: BEGIN=1 | PAGE_WRITE=2 | COMMIT=3 | ROLLBACK=4 | CHECKPOINT=5]
 *   [8B txnId]
 *   [4B payloadLength (0..4100)]
 *   [payloadLength bytes]
 *   [4B CRC32 checksum over header + payload]
 * </pre>
 * Enforces strict WAL file size, recovery page count, active-BEGIN framing, symlink rejection,
 * atomic {@code NOFOLLOW_LINKS} opening, and POSIX {@code 0600} permissions.
 */
public final class WalManager implements AutoCloseable {

    public static final int FRAME_MAGIC = 0x4D57414C; // "MWAL"
    public static final byte TYPE_BEGIN = 1;
    public static final byte TYPE_PAGE_WRITE = 2;
    public static final byte TYPE_COMMIT = 3;
    public static final byte TYPE_ROLLBACK = 4;
    public static final byte TYPE_CHECKPOINT = 5;

    public static final long MAX_WAL_BYTES = 256L * 1024 * 1024; // 256 MiB
    public static final int MAX_RECOVERY_PAGES = 65_536;

    private static final int FRAME_HEADER_BYTES = 17; // magic(4) + type(1) + txnId(8) + payloadLen(4)
    private static final int FRAME_CRC_BYTES = 4;
    private static final int MAX_PAYLOAD_BYTES = 4 + Page.PAGE_SIZE; // pageId + pageData

    private static final Set<PosixFilePermission> FILE_PERMISSIONS =
            PosixFilePermissions.fromString("rw-------");

    public record RecoveryStats(
            int replayedTransactions,
            int replayedPages,
            int discardedUncommittedTransactions,
            boolean truncatedCorruptTail,
            long highestTxnId) {
    }

    private record PageWrite(int pageId, byte[] data) {
    }

    private final Path walPath;
    private final FileChannel channel;
    private final Object ioLock = new Object();
    private boolean closed;

    public WalManager(Path dbPath) throws IOException {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path normalizedDb = dbPath.toAbsolutePath().normalize();
        this.walPath = Path.of(normalizedDb.toString() + ".wal").toAbsolutePath().normalize();
        Pager.validateTargetFile(this.walPath);
        Pager.ensureParentDirectory(this.walPath.getParent());

        boolean existedBefore = Files.exists(this.walPath, LinkOption.NOFOLLOW_LINKS);
        this.channel = Pager.openSecureChannel(this.walPath);
        try {
            if (!Files.isRegularFile(this.walPath, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("WAL path is not a regular file: " + this.walPath.getFileName());
            }
            long existingSize = this.channel.size();
            if (!existedBefore || existingSize == 0 || hasValidLeadingMagic(this.channel)) {
                Pager.applyPosixPermissions(this.walPath, FILE_PERMISSIONS);
            }
            this.channel.position(existingSize);
        } catch (IOException | RuntimeException e) {
            try {
                this.channel.close();
            } catch (IOException ignored) {
                // Suppress secondary close failure.
            }
            throw e;
        }
    }

    /**
     * Returns whether a non-empty companion {@code .wal} file currently exists for {@code dbPath}.
     */
    public static boolean hasPendingWal(Path dbPath) throws IOException {
        Path normalizedDb = dbPath.toAbsolutePath().normalize();
        Path wal = Path.of(normalizedDb.toString() + ".wal").toAbsolutePath().normalize();
        return Files.exists(wal, LinkOption.NOFOLLOW_LINKS)
                && Files.isRegularFile(wal, LinkOption.NOFOLLOW_LINKS)
                && Files.size(wal) > 0;
    }

    public Path walPath() {
        return walPath;
    }

    public long sizeBytes() throws IOException {
        synchronized (ioLock) {
            ensureOpen();
            return channel.size();
        }
    }

    public void writeBegin(long txnId) throws IOException {
        writeFrame(TYPE_BEGIN, txnId, new byte[0]);
    }

    public void writePage(long txnId, int pageId, byte[] pageData) throws IOException {
        Objects.requireNonNull(pageData, "pageData must not be null");
        if (pageId < 0 || pageId >= Pager.MAX_PAGES) {
            throw new IllegalArgumentException("Invalid WAL pageId: " + pageId);
        }
        if (pageData.length != Page.PAGE_SIZE) {
            throw new IllegalArgumentException("Expected " + Page.PAGE_SIZE + " bytes for WAL page write");
        }
        ByteBuffer payload = ByteBuffer.allocate(4 + Page.PAGE_SIZE);
        payload.putInt(pageId);
        payload.put(pageData);
        writeFrame(TYPE_PAGE_WRITE, txnId, payload.array());
    }

    public void writeCommit(long txnId) throws IOException {
        writeFrame(TYPE_COMMIT, txnId, new byte[0]);
    }

    public void writeRollback(long txnId) throws IOException {
        writeFrame(TYPE_ROLLBACK, txnId, new byte[0]);
    }

    public void writeCheckpoint(long txnId) throws IOException {
        writeFrame(TYPE_CHECKPOINT, txnId, new byte[0]);
    }

    public void force() throws IOException {
        synchronized (ioLock) {
            ensureOpen();
            channel.force(true);
        }
    }

    public void truncateAndReset() throws IOException {
        synchronized (ioLock) {
            ensureOpen();
            channel.truncate(0);
            channel.position(0);
            channel.force(true);
        }
    }

    /**
     * Scans the WAL from offset 0, truncates any incomplete or corrupt trailing frame,
     * replays all committed transactions since the last checkpoint into {@code pager},
     * discards uncommitted/rolled-back transactions, and checkpoints the WAL.
     */
    public RecoveryStats recover(Pager pager) throws IOException {
        Objects.requireNonNull(pager, "pager must not be null");
        synchronized (ioLock) {
            ensureOpen();
            long fileSize = channel.size();
            if (fileSize == 0) {
                return new RecoveryStats(0, 0, 0, false, pager.lastTxnId());
            }
            if (fileSize > MAX_WAL_BYTES) {
                throw new IOException(
                        "WAL file size (" + fileSize + " bytes) exceeds maximum limit of " + MAX_WAL_BYTES);
            }

            long offset = 0;
            long lastValidOffset = 0;
            boolean truncatedTail = false;
            long highestTxnId = pager.lastTxnId();
            int bufferedRecoveryPages = 0;

            Map<Long, List<PageWrite>> pendingTxns = new LinkedHashMap<>();
            Map<Long, List<PageWrite>> committedTxns = new LinkedHashMap<>();

            ByteBuffer headerBuf = ByteBuffer.allocate(FRAME_HEADER_BYTES);
            while (offset < fileSize) {
                if (fileSize - offset < FRAME_HEADER_BYTES + FRAME_CRC_BYTES) {
                    truncatedTail = true;
                    break;
                }

                headerBuf.clear();
                if (!readFully(headerBuf, offset)) {
                    truncatedTail = true;
                    break;
                }
                headerBuf.flip();

                int magic = headerBuf.getInt();
                byte type = headerBuf.get();
                long txnId = headerBuf.getLong();
                int payloadLen = headerBuf.getInt();

                if (magic != FRAME_MAGIC
                        || payloadLen < 0
                        || payloadLen > MAX_PAYLOAD_BYTES
                        || !isValidFrameType(type, payloadLen)) {
                    truncatedTail = true;
                    break;
                }

                long frameEnd = offset + FRAME_HEADER_BYTES + payloadLen + FRAME_CRC_BYTES;
                if (frameEnd > fileSize) {
                    truncatedTail = true;
                    break;
                }

                byte[] payload = new byte[payloadLen];
                if (payloadLen > 0 && !readFully(ByteBuffer.wrap(payload), offset + FRAME_HEADER_BYTES)) {
                    truncatedTail = true;
                    break;
                }

                ByteBuffer crcBuf = ByteBuffer.allocate(FRAME_CRC_BYTES);
                if (!readFully(crcBuf, offset + FRAME_HEADER_BYTES + payloadLen)) {
                    truncatedTail = true;
                    break;
                }
                crcBuf.flip();
                int storedCrc = crcBuf.getInt();
                int computedCrc = computeCrc(headerBuf.array(), payload);
                if (storedCrc != computedCrc) {
                    truncatedTail = true;
                    break;
                }

                if (type == TYPE_PAGE_WRITE) {
                    int candidatePageId = ByteBuffer.wrap(payload, 0, 4).getInt();
                    if (candidatePageId < 0 || candidatePageId >= Pager.MAX_PAGES) {
                        truncatedTail = true;
                        break;
                    }
                    // Reject orphan PAGE_WRITE frames that have no active BEGIN.
                    if (!pendingTxns.containsKey(txnId)) {
                        truncatedTail = true;
                        break;
                    }
                }

                if (txnId > highestTxnId) {
                    highestTxnId = txnId;
                }

                switch (type) {
                    case TYPE_BEGIN -> pendingTxns.put(txnId, new ArrayList<>());
                    case TYPE_PAGE_WRITE -> {
                        if (++bufferedRecoveryPages > MAX_RECOVERY_PAGES) {
                            throw new IOException(
                                    "WAL recovery exceeds maximum page limit of " + MAX_RECOVERY_PAGES);
                        }
                        ByteBuffer pBuf = ByteBuffer.wrap(payload);
                        int pageId = pBuf.getInt();
                        byte[] pageData = new byte[Page.PAGE_SIZE];
                        pBuf.get(pageData);
                        pendingTxns.get(txnId).add(new PageWrite(pageId, pageData));
                    }
                    case TYPE_COMMIT -> {
                        List<PageWrite> writes = pendingTxns.remove(txnId);
                        if (writes != null) {
                            committedTxns.put(txnId, writes);
                        }
                    }
                    case TYPE_ROLLBACK -> pendingTxns.remove(txnId);
                    case TYPE_CHECKPOINT -> committedTxns.clear();
                    default -> throw new IllegalStateException("Unexpected validated frame type: " + type);
                }

                offset = frameEnd;
                lastValidOffset = frameEnd;
            }

            if (truncatedTail) {
                System.err.printf(
                        "[MiniSQL] Warning: truncating incomplete/corrupt trailing WAL frame at byte offset %d.%n",
                        lastValidOffset);
                channel.truncate(lastValidOffset);
                channel.force(true);
            }

            int replayedTxns = 0;
            int replayedPages = 0;
            for (List<PageWrite> writes : committedTxns.values()) {
                for (PageWrite pw : writes) {
                    pager.applyRecoveredPage(pw.pageId(), pw.data());
                    replayedPages++;
                }
                replayedTxns++;
            }

            if (replayedPages > 0) {
                pager.forceDisk();
            }
            pager.advanceTxnIdAtLeast(highestTxnId);

            int discardedUncommitted = pendingTxns.size();
            channel.truncate(0);
            channel.position(0);
            channel.force(true);

            return new RecoveryStats(
                    replayedTxns,
                    replayedPages,
                    discardedUncommitted,
                    truncatedTail,
                    highestTxnId);
        }
    }

    private void writeFrame(byte type, long txnId, byte[] payload) throws IOException {
        if (payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds max size: " + payload.length);
        }
        int frameLen = FRAME_HEADER_BYTES + payload.length + FRAME_CRC_BYTES;
        ByteBuffer frame = ByteBuffer.allocate(frameLen);
        frame.putInt(FRAME_MAGIC);
        frame.put(type);
        frame.putLong(txnId);
        frame.putInt(payload.length);
        byte[] headerBytes = new byte[FRAME_HEADER_BYTES];
        System.arraycopy(frame.array(), 0, headerBytes, 0, FRAME_HEADER_BYTES);
        frame.put(payload);
        frame.putInt(computeCrc(headerBytes, payload));
        frame.flip();

        synchronized (ioLock) {
            ensureOpen();
            long size = channel.size();
            if (size + frameLen > MAX_WAL_BYTES) {
                throw new IOException("WAL write would exceed maximum size of " + MAX_WAL_BYTES + " bytes");
            }
            channel.position(size);
            while (frame.hasRemaining()) {
                channel.write(frame);
            }
        }
    }

    private boolean readFully(ByteBuffer dst, long position) throws IOException {
        long pos = position;
        while (dst.hasRemaining()) {
            int read = channel.read(dst, pos);
            if (read == -1) {
                return false;
            }
            pos += read;
        }
        return true;
    }

    private static boolean hasValidLeadingMagic(FileChannel ch) throws IOException {
        if (ch.size() < 4) {
            return false;
        }
        ByteBuffer buf = ByteBuffer.allocate(4);
        long pos = 0;
        while (buf.hasRemaining()) {
            int r = ch.read(buf, pos);
            if (r == -1) {
                return false;
            }
            pos += r;
        }
        buf.flip();
        return buf.getInt() == FRAME_MAGIC;
    }

    private static boolean isValidFrameType(byte type, int payloadLen) {
        return switch (type) {
            case TYPE_BEGIN, TYPE_COMMIT, TYPE_ROLLBACK, TYPE_CHECKPOINT -> payloadLen == 0;
            case TYPE_PAGE_WRITE -> payloadLen == MAX_PAYLOAD_BYTES;
            default -> false;
        };
    }

    private static int computeCrc(byte[] headerBytes, byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(headerBytes);
        if (payload.length > 0) {
            crc.update(payload);
        }
        return (int) crc.getValue();
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("WalManager is already closed");
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (ioLock) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                channel.force(true);
            } finally {
                channel.close();
            }
        }
    }
}
