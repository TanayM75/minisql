package com.tanay.minisql;

import com.tanay.minisql.cli.Main;
import com.tanay.minisql.engine.Database;
import com.tanay.minisql.engine.QueryResult;
import com.tanay.minisql.model.ColumnDef;
import com.tanay.minisql.model.DataType;
import com.tanay.minisql.model.RecordCodec;
import com.tanay.minisql.model.Row;
import com.tanay.minisql.model.TableSchema;
import com.tanay.minisql.model.Value;
import com.tanay.minisql.sql.Lexer;
import com.tanay.minisql.sql.SqlParser;
import com.tanay.minisql.storage.BTree;
import com.tanay.minisql.storage.Page;
import com.tanay.minisql.storage.Pager;
import com.tanay.minisql.wal.WalManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Comprehensive self-contained unit, storage, crash-recovery, SQL, concurrency,
 * and security-bounds test suite for MiniSQL. Zero external dependencies.
 */
public final class MiniSqlTestSuite {

    @FunctionalInterface
    private interface TestCase {
        void run() throws Exception;
    }

    private record NamedTest(String name, TestCase body) {
    }

    private final List<NamedTest> tests = new ArrayList<>();
    private int passed = 0;
    private int failed = 0;

    public static void main(String[] args) {
        MiniSqlTestSuite suite = new MiniSqlTestSuite();
        suite.registerAll();
        if (!suite.runAll()) {
            System.exit(1);
        }
    }

    private void test(String name, TestCase body) {
        tests.add(new NamedTest(name, body));
    }

    private void registerAll() {
        // 1. Model & RecordCodec
        test("Codec: row & schema binary round-trip for all data types", this::testCodecRoundTrip);
        test("Codec: sort-preserving B+Tree key ordering (INT, DOUBLE, TEXT, composite)", this::testCodecSortableKeys);
        test("Codec: strict size/count/corruption bounds", this::testCodecBounds);

        // 2. Storage: Page, Pager & LRU BufferPool
        test("Pager: LRU eviction, dirty persistence, free-page reuse & 0600 perms", this::testPagerLruAndFreeList);
        test("Pager: rejects symlinks, non-regular files, and bad magic header", this::testPagerSecurity);

        // 3. Disk-backed B+Tree
        test("BTree: 1,200 keys multi-level splits, updates, deletes, range scan & reload", this::testBTreeMultiLevel);

        // 4. WAL Crash Recovery
        test("WAL: committed redo, uncommitted discard, rollback & truncated tail recovery", this::testWalCrashRecovery);
        test("WAL: rejects symlink .wal target", this::testWalSymlinkRejection);

        // 5. SQL DDL, DML, Constraints & Expressions
        test("SQL: CREATE/DROP TABLE, SHOW TABLES, DESCRIBE, multi-row INSERT & constraints", this::testSqlDdlDml);
        test("SQL: WHERE 3-valued NULL logic, AND/OR/NOT, LIKE, IN, IS NULL, arithmetic", this::testSqlExpressions);
        test("SQL: UPDATE & DELETE maintaining PK and secondary indexes", this::testSqlUpdateDelete);

        // 6. JOINs, GROUP BY, Aggregates, ORDER BY, LIMIT/OFFSET
        test("SQL: INNER JOIN & LEFT JOIN with aliases, NULL padding & ordering", this::testSqlJoins);
        test("SQL: GROUP BY, HAVING, COUNT/SUM/AVG/MIN/MAX, DISTINCT, LIMIT/OFFSET & table format", this::testSqlAggregatesAndFormatting);

        // 7. Indexes & EXPLAIN
        test("SQL: CREATE INDEX / UNIQUE INDEX & EXPLAIN plan verification", this::testIndexesAndExplain);

        // 8. ACID Transactions & Full Restart Persistence
        test("ACID: BEGIN/COMMIT/ROLLBACK (DML + DDL) and uncommitted close rollback", this::testAcidTransactions);
        test("Persistence: full database restart preserves catalog, rows, indexes & constraints", this::testFullRestartPersistence);

        // 9. Concurrency & Security Bounds
        test("Concurrency: 8 threads running concurrent reads & serialized writes", this::testConcurrentAccess);
        test("Security: Lexer input/token bounds, parser nesting depth cap & ReDoS-safe LIKE", this::testParserAndLikeBounds);

        // 10. Review & Security Audit Regression Tests (TAG-10)
        test("Regression: explicit txn isolation (no dirty reads, no cross-thread hijack)", this::testExplicitTxnIsolation);
        test("Regression: mixed-size B+Tree leaf & internal splits near 4096 B", this::testMixedSizeBTreeSplits);
        test("Regression: WAL recovery after torn/misaligned .db page write", this::testWalRecoveryTornDb);
        test("Regression: mid-txn statement failure atomicity (>244 B non-unique indexed TEXT)", this::testMidTxnStatementAtomicity);
        test("Regression: self-JOIN alias scoping & SELECT * ORDER BY ambiguity", this::testSelfJoinAndSelectStarAmbiguity);
        test("Regression: repeated rollbacks preserve lastTxnId without WAL bloat", this::testRepeatedRollbacksTxnId);
        test("Regression: LIMIT Integer.MAX_VALUE OFFSET 1 & Long.MIN_VALUE / -1", this::testOverflowGuards);
        test("Regression: indexed TEXT > 244 B query falls back cleanly to full scan", this::testOversizedIndexedTextQueryFallback);
        test("Regression: parser/JOIN/LIKE DoS bounds, empty agg validation, ANSI & REPL", this::testHardeningBoundsAndSanitization);
        test("Regression: corrupt B+Tree cycle & invalid pageId rejection", this::testCorruptBTreeCycleRejection);
    }

    private boolean runAll() {
        System.out.println("=== MiniSQL Test Suite (" + tests.size() + " tests) ===");
        long suiteStart = System.nanoTime();
        for (NamedTest t : tests) {
            long start = System.nanoTime();
            try {
                t.body().run();
                long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                passed++;
                System.out.printf("  [PASS] %s (%d ms)%n", t.name(), elapsedMs);
            } catch (Throwable err) {
                failed++;
                System.out.printf("  [FAIL] %s: %s%n", t.name(), err);
                err.printStackTrace(System.out);
            }
        }
        long totalMs = (System.nanoTime() - suiteStart) / 1_000_000L;
        System.out.printf(
                "=== Results: %d passed, %d failed, %d total (%d ms) ===%n",
                passed, failed, tests.size(), totalMs);
        return failed == 0;
    }

    // ==================== 1. Model & RecordCodec ====================

    private void testCodecRoundTrip() {
        Row row = new Row(42L, List.of(
                Value.ofInt(-9876543210L),
                Value.ofDouble(3.14159265),
                Value.ofText("hello café 日本語 🚀"),
                Value.ofBoolean(true),
                Value.ofBoolean(false),
                Value.ofNull()));
        byte[] encoded = RecordCodec.encodeRow(row);
        Row decoded = RecordCodec.decodeRow(encoded);
        assertEquals(row, decoded, "Row codec round-trip");

        TableSchema schema = new TableSchema(
                "users",
                List.of(
                        new ColumnDef("id", DataType.INT, true, true, true),
                        new ColumnDef("email", DataType.TEXT, false, true, true),
                        new ColumnDef("score", DataType.DOUBLE, false, false, false)),
                5,
                101L,
                Map.of("idx_email", new TableSchema.IndexDef("idx_email", "users", "email", 1, true, 9)));
        byte[] schemaBytes = RecordCodec.encodeTableSchema(schema);
        TableSchema decodedSchema = RecordCodec.decodeTableSchema(schemaBytes);
        assertEquals("users", decodedSchema.name(), "Schema name");
        assertEquals(5, decodedSchema.rootPageId(), "Schema rootPageId");
        assertEquals(101L, decodedSchema.nextRowId(), "Schema nextRowId");
        assertEquals(3, decodedSchema.columns().size(), "Schema columns");
        assertEquals(1, decodedSchema.indexes().size(), "Schema indexes");
        assertEquals(9, decodedSchema.indexes().get("idx_email").rootPageId(), "Index rootPageId");
    }

    private void testCodecSortableKeys() {
        long[] longs = {Long.MIN_VALUE, -1_000_000L, -1L, 0L, 1L, 42L, Long.MAX_VALUE};
        for (int i = 0; i < longs.length - 1; i++) {
            byte[] a = RecordCodec.encodeSortableValue(Value.ofInt(longs[i]));
            byte[] b = RecordCodec.encodeSortableValue(Value.ofInt(longs[i + 1]));
            assertTrue(Arrays.compareUnsigned(a, b) < 0, "Sortable INT order: " + longs[i] + " < " + longs[i + 1]);
        }

        double[] doubles = {-1e100, -10.5, -0.001, 0.0, 0.001, 10.5, 1e100};
        for (int i = 0; i < doubles.length - 1; i++) {
            byte[] a = RecordCodec.encodeSortableValue(Value.ofDouble(doubles[i]));
            byte[] b = RecordCodec.encodeSortableValue(Value.ofDouble(doubles[i + 1]));
            assertTrue(Arrays.compareUnsigned(a, b) < 0, "Sortable DOUBLE order: " + doubles[i] + " < " + doubles[i + 1]);
        }
        assertTrue(
                Arrays.equals(
                        RecordCodec.encodeSortableValue(Value.ofDouble(-0.0)),
                        RecordCodec.encodeSortableValue(Value.ofDouble(0.0))),
                "-0.0 normalizes to +0.0");

        // Composite keys with variable-length TEXT prefixes and embedded NUL
        byte[] k1 = RecordCodec.encodeIndexKey(Value.ofText("a"), 99L);
        byte[] k2 = RecordCodec.encodeIndexKey(Value.ofText("ab"), 1L);
        byte[] k3 = RecordCodec.encodeIndexKey(Value.ofText("a\0b"), 1L);
        assertTrue(Arrays.compareUnsigned(k1, k2) < 0, "Prefix 'a' sorts before 'ab' even with larger rowId");
        assertTrue(Arrays.compareUnsigned(k1, k3) < 0, "Prefix 'a' sorts before 'a\\0b'");
        assertEquals(99L, RecordCodec.extractRowIdFromIndexKey(k1), "Extract rowId from composite key");
    }

    private void testCodecBounds() {
        // String exceeding MAX_STRING_BYTES
        Row hugeStringRow = new Row(1L, List.of(Value.ofText("x".repeat(RecordCodec.MAX_STRING_BYTES + 1))));
        assertThrows(IllegalArgumentException.class, () -> RecordCodec.encodeRow(hugeStringRow), "Max string bytes");

        // Record exceeding MAX_RECORD_BYTES via multiple columns
        Row hugeRow = new Row(1L, List.of(
                Value.ofText("a".repeat(900)),
                Value.ofText("b".repeat(900))));
        assertThrows(IllegalArgumentException.class, () -> RecordCodec.encodeRow(hugeRow), "Max record bytes");

        // Corrupt version, truncated buffer, trailing bytes
        assertThrows(IllegalArgumentException.class, () -> RecordCodec.decodeRow(new byte[0]), "Empty row");
        assertThrows(IllegalArgumentException.class, () -> RecordCodec.decodeRow(new byte[]{99, 0, 0}), "Bad version");
        byte[] valid = RecordCodec.encodeRow(new Row(1L, List.of(Value.ofInt(7))));
        assertThrows(
                IllegalArgumentException.class,
                () -> RecordCodec.decodeRow(Arrays.copyOf(valid, valid.length - 1)),
                "Truncated row");
        byte[] withTrailing = Arrays.copyOf(valid, valid.length + 1);
        assertThrows(IllegalArgumentException.class, () -> RecordCodec.decodeRow(withTrailing), "Trailing bytes");
    }

    // ==================== 2. Pager & LRU BufferPool ====================

    private void testPagerLruAndFreeList() throws Exception {
        Path dir = Files.createTempDirectory("minisql-pager-");
        Path dbPath = dir.resolve("test.db");
        try {
            int reusedPageId;
            try (Pager pager = new Pager(dbPath, 6)) {
                // Verify POSIX 0600 file permissions where supported
                try {
                    Set<PosixFilePermission> perms = Files.getPosixFilePermissions(dbPath);
                    assertEquals(
                            Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
                            perms,
                            "DB file permissions must be 0600");
                } catch (UnsupportedOperationException ignored) {
                    // Non-POSIX FS
                }

                // Allocate 20 pages (> 6-page LRU cap) and write unique signatures
                for (int i = 1; i <= 20; i++) {
                    Page p = pager.allocatePage();
                    p.putInt(0, i * 1000);
                }
                assertTrue(pager.getEvictionCount() > 0, "Expected LRU evictions with 6-page buffer pool");

                // Free page 5 and verify next allocation reuses page 5
                int countBeforeFree = pager.pageCount();
                pager.freePage(5);
                assertEquals(1, pager.freePageCount(), "Free page count == 1");
                Page reused = pager.allocatePage();
                reusedPageId = reused.pageId();
                assertEquals(5, reusedPageId, "Reused freed page 5");
                assertEquals(countBeforeFree, pager.pageCount(), "Page count did not grow on reuse");
                reused.putInt(0, 555555);
                pager.flushAll();
            }

            // Reopen from disk and verify every page persisted accurately
            try (Pager reopened = new Pager(dbPath, 6)) {
                assertEquals(555555, reopened.getPage(reusedPageId).getInt(0), "Reused page persisted");
                assertEquals(1000, reopened.getPage(1).getInt(0), "Page 1 persisted");
                assertEquals(20000, reopened.getPage(20).getInt(0), "Page 20 persisted");
            }
        } finally {
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testPagerSecurity() throws Exception {
        Path dir = Files.createTempDirectory("minisql-pager-sec-");
        Path realFile = dir.resolve("real.db");
        Path symlink = dir.resolve("link.db");
        Path badMagic = dir.resolve("bad.db");
        try {
            Files.write(realFile, new byte[0]);
            Files.createSymbolicLink(symlink, realFile);
            assertThrows(IOException.class, () -> new Pager(symlink), "Reject symlink DB path");
            assertThrows(IOException.class, () -> new Pager(dir), "Reject directory as DB path");

            // Bad magic header (4096 zero bytes)
            Files.write(badMagic, new byte[Page.PAGE_SIZE]);
            assertThrows(IllegalStateException.class, () -> new Pager(badMagic), "Reject bad header magic");
        } finally {
            deleteQuietly(symlink);
            deleteQuietly(realFile);
            deleteQuietly(badMagic);
            deleteQuietly(dir);
        }
    }

    // ==================== 3. Multi-Level Disk B+Tree ====================

    private void testBTreeMultiLevel() throws Exception {
        Path dir = Files.createTempDirectory("minisql-btree-");
        Path dbPath = dir.resolve("btree.db");
        int totalKeys = 1200;
        int rootId;

        try {
            try (Pager pager = new Pager(dbPath, 16)) {
                int[] rootRef = {0};
                BTree tree = BTree.create(pager, newRoot -> rootRef[0] = newRoot);
                rootRef[0] = tree.rootPageId();

                // Insert 1,200 keys in scrambled order to exercise leaf + internal node splits
                for (int i = 0; i < totalKeys; i++) {
                    int k = (i * 397) % totalKeys; // coprime permutation
                    byte[] key = RecordCodec.encodeSortableLong(k);
                    byte[] val = ("payload-value-for-key-" + k + "-" + "x".repeat(40))
                            .getBytes(StandardCharsets.UTF_8);
                    assertTrue(tree.put(key, val), "Insert key " + k);
                }

                assertTrue(tree.height() >= 2, "Expected multi-level B+Tree, height=" + tree.height());

                // Verify all 1,200 point lookups
                for (int k = 0; k < totalKeys; k++) {
                    byte[] found = tree.get(RecordCodec.encodeSortableLong(k));
                    assertTrue(found != null, "Missing key " + k);
                    String str = new String(found, StandardCharsets.UTF_8);
                    assertTrue(str.startsWith("payload-value-for-key-" + k + "-"), "Value mismatch for " + k);
                }

                // Update 100 keys
                for (int k = 0; k < 100; k++) {
                    byte[] updated = ("updated-" + k).getBytes(StandardCharsets.UTF_8);
                    assertFalse(tree.put(RecordCodec.encodeSortableLong(k), updated), "Update existing key " + k);
                }

                // Delete 300 keys (keys 900..1199)
                for (int k = 900; k < totalKeys; k++) {
                    assertTrue(tree.delete(RecordCodec.encodeSortableLong(k)), "Delete key " + k);
                }
                assertFalse(tree.delete(RecordCodec.encodeSortableLong(99999)), "Delete absent key returns false");

                rootId = tree.rootPageId();
                pager.setCatalogRootPageId(rootId);
                pager.flushAll();
            }

            // Reopen from disk and verify ordered range scan + all 900 surviving keys
            try (Pager reopened = new Pager(dbPath, 16)) {
                BTree tree = new BTree(reopened, reopened.catalogRootPageId());
                assertEquals(rootId, tree.rootPageId(), "Persisted rootPageId");

                List<BTree.Entry> all = tree.scanAll();
                assertEquals(900, all.size(), "900 surviving entries after reload");
                for (int i = 0; i < 900; i++) {
                    assertEquals((long) i, RecordCodec.decodeSortableLong(all.get(i).key(), 0), "Sorted order at " + i);
                }
                assertEquals(
                        "updated-42",
                        new String(tree.get(RecordCodec.encodeSortableLong(42)), StandardCharsets.UTF_8),
                        "Updated value persisted");
                assertNull(tree.get(RecordCodec.encodeSortableLong(950)), "Deleted key stays absent");

                List<BTree.Entry> range = tree.rangeScan(
                        RecordCodec.encodeSortableLong(250),
                        RecordCodec.encodeSortableLong(299));
                assertEquals(50, range.size(), "Range scan [250..299] returned 50 entries");
                assertEquals(250L, RecordCodec.decodeSortableLong(range.get(0).key(), 0), "Range start");
                assertEquals(299L, RecordCodec.decodeSortableLong(range.get(49).key(), 0), "Range end");
            }
        } finally {
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 4. WAL Crash Recovery ====================

    private void testWalCrashRecovery() throws Exception {
        Path dir = Files.createTempDirectory("minisql-wal-");
        Path dbPath = dir.resolve("crash.db");
        Path walPath = Path.of(dbPath.toString() + ".wal");
        try {
            // Create initial DB with 2 pages
            try (Pager pager = new Pager(dbPath)) {
                Page p1 = pager.allocatePage();
                p1.putInt(0, 111);
                Page p2 = pager.allocatePage();
                p2.putInt(0, 222);
                pager.flushAll();
            }

            // Simulate a crash where WAL contains:
            //  - Txn 1 (COMMITTED): updates page 1 -> 999 (not yet flushed to crash.db!)
            //  - Txn 2 (UNCOMMITTED): updates page 2 -> 888 (no COMMIT frame)
            //  - Txn 3 (ROLLED BACK): updates page 2 -> 777 + ROLLBACK frame
            //  - Plus corrupt/truncated trailing garbage bytes at EOF
            try (WalManager wal = new WalManager(dbPath)) {
                Page committedPage1 = new Page(1);
                committedPage1.putInt(0, 999);
                wal.writeBegin(1L);
                wal.writePage(1L, 1, committedPage1.copyBytes());
                wal.writeCommit(1L);

                Page uncommittedPage2 = new Page(2);
                uncommittedPage2.putInt(0, 888);
                wal.writeBegin(2L);
                wal.writePage(2L, 2, uncommittedPage2.copyBytes());

                Page rolledBackPage2 = new Page(2);
                rolledBackPage2.putInt(0, 777);
                wal.writeBegin(3L);
                wal.writePage(3L, 2, rolledBackPage2.copyBytes());
                wal.writeRollback(3L);
                wal.force();
            }

            // Append truncated/corrupt trailing bytes
            Files.write(walPath, new byte[]{0x4D, 0x57, 0x41, 0x4C, 0x02, 0x00, 0x01}, StandardOpenOption.APPEND);

            // Recover on reopen
            try (Pager pager = new Pager(dbPath);
                    WalManager wal = new WalManager(dbPath)) {
                WalManager.RecoveryStats stats = wal.recover(pager);
                assertEquals(1, stats.replayedTransactions(), "Only committed txn 1 replayed");
                assertEquals(1, stats.replayedPages(), "1 page replayed");
                assertEquals(1, stats.discardedUncommittedTransactions(), "Uncommitted txn 2 discarded");
                assertTrue(stats.truncatedCorruptTail(), "Truncated corrupt trailing frame detected");

                assertEquals(999, pager.getPage(1).getInt(0), "Committed txn 1 redone on page 1");
                assertEquals(222, pager.getPage(2).getInt(0), "Uncommitted & rolled-back txns did NOT alter page 2");
                assertEquals(0L, Files.size(walPath), "WAL reset cleanly after checkpoint");
            }
        } finally {
            deleteQuietly(walPath);
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testWalSymlinkRejection() throws Exception {
        Path dir = Files.createTempDirectory("minisql-wal-sec-");
        Path dbPath = dir.resolve("app.db");
        Path walPath = Path.of(dbPath.toString() + ".wal");
        Path target = dir.resolve("other.txt");
        try {
            Files.writeString(target, "secret");
            Files.createSymbolicLink(walPath, target);
            assertThrows(IOException.class, () -> Database.open(dbPath), "Reject symlink .wal file");
        } finally {
            deleteQuietly(walPath);
            deleteQuietly(target);
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 5. SQL DDL, DML & Expressions ====================

    private void testSqlDdlDml() throws Exception {
        Path dir = Files.createTempDirectory("minisql-ddl-");
        Path dbPath = dir.resolve("ddl.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("""
                    CREATE TABLE users (
                        id INT PRIMARY KEY,
                        name TEXT NOT NULL,
                        email TEXT UNIQUE,
                        active BOOLEAN
                    )""");
            db.execute("CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY)");

            QueryResult tables = db.execute("SHOW TABLES");
            assertEquals(1, tables.rows().size(), "SHOW TABLES count");
            assertEquals(Value.ofText("users"), tables.rows().get(0).get(0), "SHOW TABLES name");

            QueryResult desc = db.execute("DESCRIBE users");
            assertEquals(4, desc.rows().size(), "DESCRIBE columns");

            QueryResult ins = db.execute("""
                    INSERT INTO users (id, name, email, active) VALUES
                        (1, 'Alice', 'alice@example.com', TRUE),
                        (2, 'Bob', 'bob@example.com', FALSE),
                        (3, 'O''Brien', NULL, TRUE)""");
            assertEquals(3, ins.affectedRows(), "Multi-row INSERT count");

            // Constraint checks
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("INSERT INTO users VALUES (1, 'Dup', 'dup@example.com', TRUE)"),
                    "Duplicate PK rejected");
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("INSERT INTO users VALUES (4, NULL, 'x@example.com', TRUE)"),
                    "NOT NULL rejected");
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("INSERT INTO users VALUES (4, 'Clone', 'alice@example.com', TRUE)"),
                    "UNIQUE violation rejected");

            // Escaped single quote preserved
            QueryResult obrien = db.execute("SELECT name FROM users WHERE id = 3");
            assertEquals(Value.ofText("O'Brien"), obrien.rows().get(0).get(0), "SQL '' quote escape");

            // DROP TABLE [IF EXISTS]
            db.execute("DROP TABLE IF EXISTS nonexistent");
            db.execute("DROP TABLE users");
            assertEquals(0, db.execute("SHOW TABLES").rows().size(), "Table dropped");
            assertTrue(db.pager().freePageCount() > 0, "Dropped table pages reclaimed to free list");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testSqlExpressions() throws Exception {
        Path dir = Files.createTempDirectory("minisql-expr-");
        Path dbPath = dir.resolve("expr.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, price DOUBLE, tag TEXT)");
            db.execute("""
                    INSERT INTO items VALUES
                        (1, 'Apple Pie', 5.5, 'food'),
                        (2, 'Apricot Jam', 7.0, 'food'),
                        (3, 'Laptop', 1200.0, 'tech'),
                        (4, 'Mystery Box', 25.0, NULL)""");

            // LIKE / NOT LIKE
            assertEquals(2, db.execute("SELECT id FROM items WHERE name LIKE 'Ap%'").rows().size(), "LIKE Ap%");
            assertEquals(2, db.execute("SELECT id FROM items WHERE name NOT LIKE 'Ap%'").rows().size(), "NOT LIKE");

            // IN / NOT IN / IS NULL / IS NOT NULL
            assertEquals(2, db.execute("SELECT id FROM items WHERE id IN (1, 3)").rows().size(), "IN list");
            assertEquals(1, db.execute("SELECT id FROM items WHERE tag IS NULL").rows().size(), "IS NULL");
            assertEquals(3, db.execute("SELECT id FROM items WHERE tag IS NOT NULL").rows().size(), "IS NOT NULL");

            // 3-valued NULL logic: tag = 'food' OR price > 1000 matches id 1, 2, 3 (NOT 4 where NULL OR FALSE -> NULL)
            assertEquals(
                    3,
                    db.execute("SELECT id FROM items WHERE tag = 'food' OR price > 1000").rows().size(),
                    "3-valued OR");
            // NOT (tag = 'food') does NOT match NULL tag!
            assertEquals(
                    1,
                    db.execute("SELECT id FROM items WHERE NOT (tag = 'food')").rows().size(),
                    "3-valued NOT excludes NULL");

            // Arithmetic expression without FROM
            QueryResult calc = db.execute("SELECT (10 + 5) * 2 - 4 / 2 AS answer");
            assertEquals(Value.ofInt(28), calc.rows().get(0).get(0), "Arithmetic precedence");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testSqlUpdateDelete() throws Exception {
        Path dir = Files.createTempDirectory("minisql-upd-");
        Path dbPath = dir.resolve("upd.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT, balance INT)");
            db.execute("CREATE INDEX idx_owner ON accounts (owner)");
            db.execute("""
                    INSERT INTO accounts VALUES
                        (1, 'Alice', 500),
                        (2, 'Bob', 300),
                        (3, 'Charlie', 100)""");

            QueryResult upd = db.execute("UPDATE accounts SET balance = balance + 150, owner = 'Alicia' WHERE id = 1");
            assertEquals(1, upd.affectedRows(), "UPDATE affected 1 row");

            // Verify secondary index updated cleanly
            assertEquals(0, db.execute("SELECT id FROM accounts WHERE owner = 'Alice'").rows().size(), "Old index key removed");
            QueryResult found = db.execute("SELECT balance FROM accounts WHERE owner = 'Alicia'");
            assertEquals(1, found.rows().size(), "New index key found");
            assertEquals(Value.ofInt(650), found.rows().get(0).get(0), "Updated balance");

            QueryResult del = db.execute("DELETE FROM accounts WHERE balance < 400");
            assertEquals(2, del.affectedRows(), "DELETE affected 2 rows");
            assertEquals(1, db.execute("SELECT * FROM accounts").rows().size(), "1 row remains");
            assertEquals(0, db.execute("SELECT * FROM accounts WHERE owner = 'Bob'").rows().size(), "Deleted row removed from index");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 6. JOINs, GROUP BY & Aggregates ====================

    private void testSqlJoins() throws Exception {
        Path dir = Files.createTempDirectory("minisql-join-");
        Path dbPath = dir.resolve("join.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
            db.execute("CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, total DOUBLE)");
            db.execute("INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')");
            db.execute("INSERT INTO orders VALUES (10, 1, 50.0), (11, 1, 75.0), (12, 2, 20.0)");

            // INNER JOIN
            QueryResult inner = db.execute("""
                    SELECT u.name, o.total
                    FROM users u
                    INNER JOIN orders o ON u.id = o.user_id
                    ORDER BY o.id ASC""");
            assertEquals(3, inner.rows().size(), "INNER JOIN row count");
            assertEquals(Value.ofText("Alice"), inner.rows().get(0).get(0), "INNER row 0 name");
            assertEquals(Value.ofDouble(75.0), inner.rows().get(1).get(1), "INNER row 1 total");

            // LEFT JOIN includes Charlie with NULL total
            QueryResult left = db.execute("""
                    SELECT u.name, o.total
                    FROM users u
                    LEFT JOIN orders o ON u.id = o.user_id
                    ORDER BY u.id ASC, o.id ASC""");
            assertEquals(4, left.rows().size(), "LEFT JOIN row count");
            assertEquals(Value.ofText("Charlie"), left.rows().get(3).get(0), "LEFT unmatched user");
            assertEquals(Value.ofNull(), left.rows().get(3).get(1), "LEFT unmatched right col is NULL");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testSqlAggregatesAndFormatting() throws Exception {
        Path dir = Files.createTempDirectory("minisql-agg-");
        Path dbPath = dir.resolve("agg.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE emp (id INT PRIMARY KEY, dept TEXT, salary INT)");
            db.execute("""
                    INSERT INTO emp VALUES
                        (1, 'Eng', 120),
                        (2, 'Eng', 140),
                        (3, 'Eng', 140),
                        (4, 'Sales', 90),
                        (5, 'Sales', 110),
                        (6, 'HR', 80)""");

            QueryResult grouped = db.execute("""
                    SELECT dept, COUNT(*) AS cnt, COUNT(DISTINCT salary) AS uniq_sal,
                           SUM(salary) AS total, AVG(salary) AS avg_sal, MIN(salary) AS lo, MAX(salary) AS hi
                    FROM emp
                    GROUP BY dept
                    HAVING COUNT(*) >= 2
                    ORDER BY total DESC""");
            assertEquals(2, grouped.rows().size(), "GROUP BY + HAVING count");
            // Eng first (sum=400), Sales second (sum=200)
            assertEquals(Value.ofText("Eng"), grouped.rows().get(0).get(0), "Top dept Eng");
            assertEquals(Value.ofInt(3), grouped.rows().get(0).get(1), "Eng COUNT(*)");
            assertEquals(Value.ofInt(2), grouped.rows().get(0).get(2), "Eng COUNT(DISTINCT salary)");
            assertEquals(Value.ofInt(400), grouped.rows().get(0).get(3), "Eng SUM");
            assertEquals(Value.ofInt(120), grouped.rows().get(0).get(5), "Eng MIN");
            assertEquals(Value.ofInt(140), grouped.rows().get(0).get(6), "Eng MAX");

            // DISTINCT + ORDER BY + LIMIT + OFFSET
            QueryResult distinctDepts = db.execute(
                    "SELECT DISTINCT dept FROM emp ORDER BY dept ASC LIMIT 2 OFFSET 1");
            assertEquals(2, distinctDepts.rows().size(), "DISTINCT + LIMIT + OFFSET");
            assertEquals(Value.ofText("HR"), distinctDepts.rows().get(0).get(0), "OFFSET 1 -> HR");
            assertEquals(Value.ofText("Sales"), distinctDepts.rows().get(1).get(0), "Next -> Sales");

            // Global aggregate on empty table yields 1 row (COUNT=0, SUM=NULL)
            db.execute("CREATE TABLE empty_t (id INT PRIMARY KEY, v INT)");
            QueryResult emptyAgg = db.execute("SELECT COUNT(*), SUM(v), AVG(v) FROM empty_t");
            assertEquals(1, emptyAgg.rows().size(), "Empty table global aggregate yields 1 row");
            assertEquals(Value.ofInt(0), emptyAgg.rows().get(0).get(0), "COUNT(*) == 0");
            assertEquals(Value.ofNull(), emptyAgg.rows().get(0).get(1), "SUM(v) == NULL");

            // ASCII box table formatting
            String formatted = grouped.formatTable();
            assertTrue(formatted.contains("+") && formatted.contains("| dept") && formatted.contains("(2 rows)"),
                    "ASCII table formatting");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 7. Indexes & EXPLAIN ====================

    private void testIndexesAndExplain() throws Exception {
        Path dir = Files.createTempDirectory("minisql-idx-");
        Path dbPath = dir.resolve("idx.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE products (id INT PRIMARY KEY, sku TEXT, category TEXT, price DOUBLE)");
            db.execute("""
                    INSERT INTO products VALUES
                        (1, 'SKU-1', 'books', 15.0),
                        (2, 'SKU-2', 'books', 25.0),
                        (3, 'SKU-3', 'tech', 500.0),
                        (4, 'SKU-4', 'tech', 900.0)""");

            // Before secondary index -> FULL TABLE SCAN on category
            String planBefore = db.execute("EXPLAIN SELECT * FROM products WHERE category = 'books'").formatTable();
            assertTrue(planBefore.contains("FULL TABLE SCAN"), "Full scan before index");

            // PK lookup uses PRIMARY KEY B+TREE LOOKUP
            String pkPlan = db.execute("EXPLAIN SELECT * FROM products WHERE id = 3").formatTable();
            assertTrue(pkPlan.contains("PRIMARY KEY B+TREE LOOKUP"), "PK lookup plan");

            // Create secondary index & unique index
            db.execute("CREATE INDEX idx_cat ON products (category)");
            db.execute("CREATE UNIQUE INDEX idx_sku ON products (sku)");

            String idxPlan = db.execute("EXPLAIN SELECT * FROM products WHERE category = 'books'").formatTable();
            assertTrue(idxPlan.contains("INDEX SCAN") && idxPlan.contains("idx_cat"), "Secondary INDEX SCAN plan");

            String rangePlan = db.execute("EXPLAIN SELECT * FROM products WHERE id >= 2 AND id <= 4").formatTable();
            assertTrue(rangePlan.contains("PRIMARY KEY B+TREE RANGE SCAN"), "PK range scan plan");

            // Verify index-accelerated query returns exact rows
            QueryResult books = db.execute("SELECT id FROM products WHERE category = 'books' ORDER BY id ASC");
            assertEquals(2, books.rows().size(), "Indexed lookup count");
            assertEquals(Value.ofInt(1), books.rows().get(0).get(0), "Book 1");
            assertEquals(Value.ofInt(2), books.rows().get(1).get(0), "Book 2");

            // Unique index enforces uniqueness
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("INSERT INTO products VALUES (5, 'SKU-1', 'toys', 10.0)"),
                    "Unique index rejects duplicate SKU");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 8. ACID Transactions & Restart Persistence ====================

    private void testAcidTransactions() throws Exception {
        Path dir = Files.createTempDirectory("minisql-acid-");
        Path dbPath = dir.resolve("acid.db");
        try {
            try (Database db = Database.open(dbPath)) {
                db.execute("CREATE TABLE ledger (id INT PRIMARY KEY, amount INT)");
                db.execute("INSERT INTO ledger VALUES (1, 100), (2, 100)");

                // Rollback DML + DDL atomically
                db.execute("BEGIN");
                db.execute("UPDATE ledger SET amount = amount - 50 WHERE id = 1");
                db.execute("UPDATE ledger SET amount = amount + 50 WHERE id = 2");
                db.execute("CREATE TABLE temp_rolled_back (x INT PRIMARY KEY)");
                db.execute("ROLLBACK");

                assertEquals(Value.ofInt(100), db.execute("SELECT amount FROM ledger WHERE id = 1").rows().get(0).get(0), "Rollback restored id 1");
                assertEquals(Value.ofInt(100), db.execute("SELECT amount FROM ledger WHERE id = 2").rows().get(0).get(0), "Rollback restored id 2");
                assertEquals(1, db.execute("SHOW TABLES").rows().size(), "Rollback reverted DDL CREATE TABLE");

                // Commit transaction
                db.execute("BEGIN");
                db.execute("UPDATE ledger SET amount = amount - 40 WHERE id = 1");
                db.execute("UPDATE ledger SET amount = amount + 40 WHERE id = 2");
                db.execute("COMMIT");

                // Start another transaction and close WITHOUT committing -> must rollback on close!
                db.execute("BEGIN");
                db.execute("INSERT INTO ledger VALUES (3, 999)");
            }

            // Reopen and verify only committed transaction survived
            try (Database reopened = Database.open(dbPath)) {
                assertEquals(Value.ofInt(60), reopened.execute("SELECT amount FROM ledger WHERE id = 1").rows().get(0).get(0), "Committed id 1");
                assertEquals(Value.ofInt(140), reopened.execute("SELECT amount FROM ledger WHERE id = 2").rows().get(0).get(0), "Committed id 2");
                assertEquals(0, reopened.execute("SELECT * FROM ledger WHERE id = 3").rows().size(), "Uncommitted txn rolled back on close");
            }
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testFullRestartPersistence() throws Exception {
        Path dir = Files.createTempDirectory("minisql-persist-");
        Path dbPath = dir.resolve("persist.db");
        try {
            try (Database db1 = Database.open(dbPath)) {
                db1.execute("CREATE TABLE books (id INT PRIMARY KEY, title TEXT NOT NULL, author TEXT)");
                db1.execute("CREATE INDEX idx_author ON books (author)");
                for (int i = 1; i <= 50; i++) {
                    String author = (i % 5 == 0) ? "Tolkien" : "Author" + (i % 5);
                    db1.execute("INSERT INTO books VALUES (" + i + ", 'Book " + i + "', '" + author + "')");
                }
            }

            try (Database db2 = Database.open(dbPath)) {
                assertEquals(1, db2.execute("SHOW TABLES").rows().size(), "Catalog reloaded");
                assertEquals(
                        Value.ofInt(50),
                        db2.execute("SELECT COUNT(*) FROM books").rows().get(0).get(0),
                        "All 50 rows survived restart");
                String plan = db2.execute("EXPLAIN SELECT * FROM books WHERE author = 'Tolkien'").formatTable();
                assertTrue(plan.contains("INDEX SCAN") && plan.contains("idx_author"), "Index metadata survived restart");
                assertEquals(
                        10,
                        db2.execute("SELECT id FROM books WHERE author = 'Tolkien'").rows().size(),
                        "Secondary index survived restart");
            }
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== 9. Concurrency & Security Bounds ====================

    private void testConcurrentAccess() throws Exception {
        Path dir = Files.createTempDirectory("minisql-conc-");
        Path dbPath = dir.resolve("conc.db");
        int threads = 8;
        int writesPerThread = 25;
        try (Database db = Database.open(dbPath);
                ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            db.execute("CREATE TABLE events (id INT PRIMARY KEY, worker INT, msg TEXT)");
            db.execute("CREATE INDEX idx_worker ON events (worker)");

            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int workerId = t;
                tasks.add(() -> {
                    for (int i = 0; i < writesPerThread; i++) {
                        int id = workerId * 1000 + i;
                        db.execute("INSERT INTO events VALUES (" + id + ", " + workerId + ", 'ev-" + i + "')");
                        QueryResult check = db.execute("SELECT msg FROM events WHERE id = " + id);
                        assertEquals(1, check.rows().size(), "Inserted row visible");
                        assertEquals(Value.ofText("ev-" + i), check.rows().get(0).get(0), "Row value exact");
                    }
                    return null;
                });
            }

            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }

            assertEquals(
                    Value.ofInt((long) threads * writesPerThread),
                    db.execute("SELECT COUNT(*) FROM events").rows().get(0).get(0),
                    "All concurrent inserts persisted");
            for (int w = 0; w < threads; w++) {
                assertEquals(
                        writesPerThread,
                        db.execute("SELECT id FROM events WHERE worker = " + w).rows().size(),
                        "Worker " + w + " indexed rows");
            }
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testParserAndLikeBounds() {
        // Lexer max SQL length bound
        String hugeSql = "SELECT " + "1".repeat(Lexer.MAX_SQL_LENGTH + 10);
        assertThrows(Lexer.SqlSyntaxException.class, () -> new Lexer(hugeSql), "Max SQL length rejected");

        // Lexer max token count bound
        StringBuilder manyTokens = new StringBuilder("SELECT 1");
        for (int i = 0; i < Lexer.MAX_TOKENS + 5; i++) {
            manyTokens.append(",1");
        }
        assertThrows(
                Lexer.SqlSyntaxException.class,
                () -> new Lexer(manyTokens.toString()).tokenize(),
                "Max token count rejected");

        // Parser max nesting depth cap
        int depth = SqlParser.MAX_PARSE_DEPTH + 10;
        String deeplyNested = "SELECT " + "(".repeat(depth) + "1" + ")".repeat(depth);
        assertThrows(Lexer.SqlSyntaxException.class, () -> SqlParser.parse(deeplyNested), "Max parse depth rejected");

        // ReDoS-safe LIKE matcher + pattern length cap
        long start = System.nanoTime();
        assertFalse(Database.sqlLikeMatch("%a%a%a%a%a%a%a%a%b", "a".repeat(300)), "LIKE ReDoS stress");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        assertTrue(elapsedMs < 200, "LIKE ReDoS check took too long: " + elapsedMs + " ms");

        assertThrows(
                Database.SqlExecutionException.class,
                () -> Database.sqlLikeMatch("%".repeat(Database.MAX_LIKE_PATTERN_LENGTH + 1), "abc"),
                "LIKE pattern length cap rejected");
    }

    // ==================== 10. TAG-10 Regression Tests ====================

    private void testExplicitTxnIsolation() throws Exception {
        Path dir = Files.createTempDirectory("minisql-iso-");
        Path dbPath = dir.resolve("iso.db");
        try (Database db = Database.open(dbPath);
                ExecutorService pool = Executors.newFixedThreadPool(2)) {
            db.execute("CREATE TABLE kv (id INT PRIMARY KEY, val INT)");
            db.execute("INSERT INTO kv VALUES (1, 100)");

            db.execute("BEGIN");
            db.execute("UPDATE kv SET val = 999 WHERE id = 1");

            CountDownLatch readerStarted = new CountDownLatch(1);
            AtomicBoolean readerFinishedEarly = new AtomicBoolean(false);
            Future<Value> readerFuture = pool.submit(() -> {
                readerStarted.countDown();
                QueryResult r = db.execute("SELECT val FROM kv WHERE id = 1");
                readerFinishedEarly.set(true);
                return r.rows().get(0).get(0);
            });

            Future<Boolean> hijackFuture = pool.submit(() -> {
                try {
                    db.execute("COMMIT");
                    return false;
                } catch (Database.SqlExecutionException expected) {
                    return true;
                }
            });

            assertTrue(readerStarted.await(2, TimeUnit.SECONDS), "Reader started");
            Thread.sleep(80);
            assertFalse(readerFinishedEarly.get(), "Reader must block while writer holds explicit txn");

            // Roll back uncommitted 999 -> reader must unblock and observe original committed 100.
            db.execute("ROLLBACK");

            assertEquals(Value.ofInt(100), readerFuture.get(3, TimeUnit.SECONDS), "No dirty read observed");
            assertTrue(hijackFuture.get(3, TimeUnit.SECONDS), "Cross-thread COMMIT rejected after txn ended");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testMixedSizeBTreeSplits() throws Exception {
        Path dir = Files.createTempDirectory("minisql-mixed-btree-");
        Path dbPath = dir.resolve("mixed.db");
        try (Pager pager = new Pager(dbPath, 16)) {
            BTree tree = BTree.create(pager, null);
            int total = 180;
            // Alternate tiny keys/values with near-maximum keys (220 B) & values (1,500 B)
            // to stress both leaf and internal byte-size splitting near 4096 B.
            for (int i = 0; i < total; i++) {
                int idx = (i * 53) % total;
                String keyText = (idx % 3 == 0)
                        ? String.format("k%04d-%s", idx, "A".repeat(200))
                        : String.format("k%04d", idx);
                byte[] key = RecordCodec.encodeSortableValue(Value.ofText(keyText));
                byte[] val = (idx % 2 == 0)
                        ? ("V" + idx + "-" + "x".repeat(1450)).getBytes(StandardCharsets.UTF_8)
                        : ("s" + idx).getBytes(StandardCharsets.UTF_8);
                assertTrue(tree.put(key, val), "Mixed-size insert " + idx);
            }

            assertTrue(tree.height() >= 2, "Expected multi-level B+Tree for mixed-size entries");
            List<BTree.Entry> all = tree.scanAll();
            assertEquals(total, all.size(), "All mixed-size entries present");
            for (int i = 0; i < all.size() - 1; i++) {
                assertTrue(
                        Arrays.compareUnsigned(all.get(i).key(), all.get(i + 1).key()) < 0,
                        "Strict sorted order at " + i);
            }
        } finally {
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testWalRecoveryTornDb() throws Exception {
        Path dir = Files.createTempDirectory("minisql-torn-");
        Path dbPath = dir.resolve("torn.db");
        Path walPath = Path.of(dbPath.toString() + ".wal");
        try {
            // Create valid DB and populate 1 row.
            try (Database db1 = Database.open(dbPath)) {
                db1.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)");
                db1.execute("INSERT INTO notes VALUES (1, 'initial')");
            }

            // Capture valid Page 0 and Page 1..N images, then simulate a committed WAL txn + torn .db file!
            byte[] page0Bytes;
            try (Pager p = new Pager(dbPath)) {
                page0Bytes = p.getPage(0).copyBytes();
            }

            // Write a valid committed WAL transaction restoring Page 0.
            try (WalManager wal = new WalManager(dbPath)) {
                wal.writeBegin(10L);
                wal.writePage(10L, 0, page0Bytes);
                wal.writeCommit(10L);
                wal.force();
            }

            // Corrupt Page 0 bytes AND append 137 misaligned trailing bytes to torn.db!
            byte[] fullDb = Files.readAllBytes(dbPath);
            Arrays.fill(fullDb, 0, 16, (byte) 0x55); // corrupt Page 0 header magic on disk
            byte[] tornDb = Arrays.copyOf(fullDb, fullDb.length + 137);
            Arrays.fill(tornDb, fullDb.length, tornDb.length, (byte) 0xAA);
            Files.write(dbPath, tornDb);

            // Reopening Database must run WAL recovery FIRST, restore Page 0, realign .db, and read row 1!
            try (Database db2 = Database.open(dbPath)) {
                assertEquals(1, db2.recoveryStats().replayedTransactions(), "Replayed committed WAL txn");
                assertEquals(0L, Files.size(dbPath) % Page.PAGE_SIZE, "Torn .db trailing bytes realigned");
                QueryResult res = db2.execute("SELECT body FROM notes WHERE id = 1");
                assertEquals(1, res.rows().size(), "Recovered row 1");
                assertEquals(Value.ofText("initial"), res.rows().get(0).get(0), "Recovered row value");
            }
        } finally {
            deleteQuietly(walPath);
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testMidTxnStatementAtomicity() throws Exception {
        Path dir = Files.createTempDirectory("minisql-atom-");
        Path dbPath = dir.resolve("atom.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE docs (id INT PRIMARY KEY, tag TEXT)");
            db.execute("CREATE INDEX idx_tag ON docs (tag)"); // non-unique secondary index

            db.execute("BEGIN");
            db.execute("INSERT INTO docs VALUES (1, 'ok-first')");

            // Multi-row INSERT where row 2 has a >244 B TEXT value on a non-unique indexed column -> must fail atomically!
            String hugeTag = "Z".repeat(260);
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("INSERT INTO docs VALUES (2, 'should-not-leak'), (3, '" + hugeTag + "')"),
                    "Oversized non-unique indexed TEXT rejected");

            // Row 1 must remain intact, while row 2 from the failed statement must NOT exist.
            db.execute("COMMIT");

            QueryResult all = db.execute("SELECT id, tag FROM docs ORDER BY id ASC");
            assertEquals(1, all.rows().size(), "Only row 1 committed; failed statement was atomic");
            assertEquals(Value.ofInt(1), all.rows().get(0).get(0), "Row 1 survived");
            assertEquals(0, db.execute("SELECT id FROM docs WHERE tag = 'should-not-leak'").rows().size(),
                    "Failed row 2 not in index");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testSelfJoinAndSelectStarAmbiguity() throws Exception {
        Path dir = Files.createTempDirectory("minisql-selfjoin-");
        Path dbPath = dir.resolve("selfjoin.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, mgr_id INT)");
            db.execute("INSERT INTO emp VALUES (1, 'CEO', NULL), (2, 'VP', 1), (3, 'Eng', 2)");

            // Valid self-JOIN with distinct aliases
            QueryResult res = db.execute("""
                    SELECT e.name AS employee, m.name AS manager
                    FROM emp e
                    INNER JOIN emp m ON e.mgr_id = m.id
                    ORDER BY e.id ASC""");
            assertEquals(2, res.rows().size(), "Self-JOIN returned 2 rows");
            assertEquals(Value.ofText("VP"), res.rows().get(0).get(0), "Row 0 employee");
            assertEquals(Value.ofText("CEO"), res.rows().get(0).get(1), "Row 0 manager");

            // Using base table name when aliased must fail
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("SELECT emp.name FROM emp e"),
                    "Unaliased base name rejected when table is aliased");

            // Duplicate effective aliases must fail
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("SELECT * FROM emp e INNER JOIN emp e ON e.id = e.mgr_id"),
                    "Duplicate table alias rejected");

            // SELECT * across JOIN with unqualified ORDER BY id must report ambiguity
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("SELECT * FROM emp e INNER JOIN emp m ON e.mgr_id = m.id ORDER BY id"),
                    "Ambiguous ORDER BY id on SELECT * JOIN rejected");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testRepeatedRollbacksTxnId() throws Exception {
        Path dir = Files.createTempDirectory("minisql-rb-");
        Path dbPath = dir.resolve("rb.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
            long prevTxnId = db.pager().lastTxnId();
            for (int i = 0; i < 20; i++) {
                db.execute("BEGIN");
                db.execute("INSERT INTO t VALUES (" + (i + 1) + ")");
                db.execute("ROLLBACK");
                long curTxnId = db.pager().lastTxnId();
                assertTrue(curTxnId > prevTxnId, "lastTxnId must advance monotonically across rollbacks");
                prevTxnId = curTxnId;
            }
            assertEquals(0L, db.wal().sizeBytes(), "NO-STEAL rollbacks must not bloat .wal");
            assertEquals(0, db.execute("SELECT * FROM t").rows().size(), "All rolled-back rows absent");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testOverflowGuards() throws Exception {
        Path dir = Files.createTempDirectory("minisql-ovf-");
        Path dbPath = dir.resolve("ovf.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE nums (id INT PRIMARY KEY, v INT)");
            db.execute("INSERT INTO nums VALUES (1, 10), (2, 20), (3, 30)");

            // LIMIT Integer.MAX_VALUE OFFSET 1 must not overflow int addition
            QueryResult sliced = db.execute(
                    "SELECT id FROM nums ORDER BY id ASC LIMIT 2147483647 OFFSET 1");
            assertEquals(2, sliced.rows().size(), "LIMIT MAX_VALUE OFFSET 1 returned remaining 2 rows");
            assertEquals(Value.ofInt(2), sliced.rows().get(0).get(0), "First row is id 2");

            // Long.MIN_VALUE / -1 must throw clean SqlExecutionException instead of silent overflow
            db.execute("INSERT INTO nums VALUES (4, -9223372036854775807 - 1)");
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("SELECT v / -1 FROM nums WHERE id = 4"),
                    "Long.MIN_VALUE / -1 overflow rejected");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testOversizedIndexedTextQueryFallback() throws Exception {
        Path dir = Files.createTempDirectory("minisql-idx-fb-");
        Path dbPath = dir.resolve("idxfb.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE tags (id INT PRIMARY KEY, label TEXT)");
            db.execute("CREATE INDEX idx_label ON tags (label)");
            db.execute("INSERT INTO tags VALUES (1, 'alpha'), (2, 'beta')");

            String oversizedLiteral = "X".repeat(300);
            String plan = db.execute("EXPLAIN SELECT * FROM tags WHERE label = '" + oversizedLiteral + "'").formatTable();
            assertTrue(plan.contains("FULL TABLE SCAN"), "Oversized indexed TEXT falls back to FULL TABLE SCAN");

            QueryResult res = db.execute("SELECT * FROM tags WHERE label = '" + oversizedLiteral + "'");
            assertEquals(0, res.rows().size(), "Oversized indexed TEXT query executes cleanly returning 0 rows");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    private void testHardeningBoundsAndSanitization() throws Exception {
        // Unary '+' depth cap
        String deepPlus = "SELECT " + "+".repeat(SqlParser.MAX_PARSE_DEPTH + 10) + "1";
        assertThrows(Lexer.SqlSyntaxException.class, () -> SqlParser.parse(deepPlus), "Unary '+' depth cap");

        // Nested EXPLAIN rejected
        assertThrows(
                Lexer.SqlSyntaxException.class,
                () -> SqlParser.parse("EXPLAIN EXPLAIN SELECT 1"),
                "Nested EXPLAIN rejected");

        // Too many JOINs rejected (>16)
        StringBuilder manyJoins = new StringBuilder("SELECT * FROM t0");
        for (int i = 1; i <= SqlParser.MAX_JOIN_TABLES + 1; i++) {
            manyJoins.append(" JOIN t").append(i).append(" ON t0.id = t").append(i).append(".id");
        }
        assertThrows(Lexer.SqlSyntaxException.class, () -> SqlParser.parse(manyJoins.toString()), "Max JOIN cap");

        // Too many IN items rejected (>256)
        StringBuilder hugeIn = new StringBuilder("SELECT 1 WHERE 1 IN (0");
        for (int i = 1; i <= SqlParser.MAX_IN_LIST_ITEMS + 2; i++) {
            hugeIn.append(',').append(i);
        }
        hugeIn.append(')');
        assertThrows(Lexer.SqlSyntaxException.class, () -> SqlParser.parse(hugeIn.toString()), "Max IN items cap");

        // LIKE text length cap (>4096)
        assertThrows(
                Database.SqlExecutionException.class,
                () -> Database.sqlLikeMatch("%a%", "a".repeat(Database.MAX_LIKE_TEXT_LENGTH + 1)),
                "LIKE text length cap");

        // Empty global aggregate still validates column existence & QueryResult sanitizes ANSI escapes
        Path dir = Files.createTempDirectory("minisql-hard-");
        Path dbPath = dir.resolve("hard.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE empty_chk (id INT PRIMARY KEY, label TEXT)");
            assertThrows(
                    Database.SqlExecutionException.class,
                    () -> db.execute("SELECT COUNT(no_such_col) FROM empty_chk"),
                    "Empty global aggregate validates column name");

            db.execute("INSERT INTO empty_chk VALUES (1, '\u001B[31mRED\nLINE')");
            String formatted = db.execute("SELECT label FROM empty_chk").formatTable();
            assertFalse(formatted.contains("\u001B"), "ANSI ESC sanitized in table output");
            assertTrue(formatted.contains("?[31mRED?LINE"), "Control chars replaced cleanly");
        } finally {
            deleteQuietly(Path.of(dbPath + ".wal"));
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }

        // REPL block comment handling
        assertFalse(Main.endsWithUnquotedSemicolon("SELECT 1 /* ; */"), "Semicolon inside block comment ignored");
        assertTrue(Main.endsWithUnquotedSemicolon("SELECT /* comment */ 1;"), "Semicolon after block comment detected");
    }

    private void testCorruptBTreeCycleRejection() throws Exception {
        Path dir = Files.createTempDirectory("minisql-corrupt-bt-");
        Path dbPath = dir.resolve("corrupt.db");
        try (Pager pager = new Pager(dbPath)) {
            BTree tree = BTree.create(pager, null);
            for (int i = 0; i < 40; i++) {
                tree.put(
                        RecordCodec.encodeSortableLong(i),
                        ("val-" + i + "-" + "x".repeat(200)).getBytes(StandardCharsets.UTF_8));
            }
            assertTrue(tree.height() >= 2, "Tree split into >= 2 levels");

            // Corrupt leftmost leaf's nextLeafPageId to point back to itself (invalid self-cycle).
            int rootId = tree.rootPageId();
            Page rootPage = pager.getPage(rootId);
            int leftLeafId = rootPage.getInt(4);
            Page leftLeaf = pager.getPage(leftLeafId);
            int originalNext = leftLeaf.getInt(4);
            leftLeaf.putInt(4, leftLeafId);
            assertThrows(IOException.class, tree::scanAll, "Self-referencing leaf rejected");

            // Corrupt 2-node cycle: nextLeaf -> leftLeaf.
            leftLeaf.putInt(4, originalNext);
            Page secondLeaf = pager.getPage(originalNext);
            secondLeaf.putInt(4, leftLeafId);
            assertThrows(IOException.class, tree::scanAll, "2-node leaf cycle rejected");

            // Corrupt internal root child0PageId to out-of-range pageId -> rejected by get() and freeAllPages().
            rootPage.putInt(4, 99999);
            assertThrows(IOException.class, () -> tree.get(RecordCodec.encodeSortableLong(0)), "Bad childPageId rejected");
            assertThrows(IOException.class, tree::freeAllPages, "Bad childPageId rejected during freeAllPages");
        } finally {
            deleteQuietly(dbPath);
            deleteQuietly(dir);
        }
    }

    // ==================== Assertion Helpers ====================

    private static void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException ignored) {
            // Cleanup best-effort.
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + " — expected: <" + expected + ">, actual: <" + actual + ">");
        }
    }

    private static void assertNull(Object actual, String message) {
        if (actual != null) {
            throw new AssertionError(message + " — expected null, actual: <" + actual + ">");
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Assertion failed: " + message);
        }
    }

    private static void assertFalse(boolean condition, String message) {
        if (condition) {
            throw new AssertionError("Expected false: " + message);
        }
    }

    private static <T extends Throwable> void assertThrows(
            Class<T> expectedType, ThrowingRunnable action, String message) {
        try {
            action.run();
        } catch (Throwable thrown) {
            if (expectedType.isInstance(thrown)) {
                return;
            }
            throw new AssertionError(
                    message + " — expected " + expectedType.getSimpleName() + ", got " + thrown, thrown);
        }
        throw new AssertionError(message + " — expected " + expectedType.getSimpleName() + " to be thrown");
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Throwable;
    }
}
