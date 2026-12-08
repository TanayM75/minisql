package com.tanay.minisql.engine;

import com.tanay.minisql.model.ColumnDef;
import com.tanay.minisql.model.DataType;
import com.tanay.minisql.model.RecordCodec;
import com.tanay.minisql.model.Row;
import com.tanay.minisql.model.TableSchema;
import com.tanay.minisql.model.Value;
import com.tanay.minisql.sql.Expr;
import com.tanay.minisql.sql.SqlParser;
import com.tanay.minisql.sql.Statement;
import com.tanay.minisql.storage.BTree;
import com.tanay.minisql.storage.Pager;
import com.tanay.minisql.wal.WalManager;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Embedded relational SQL database engine backed by disk pages ({@link Pager}),
 * B+Tree tables &amp; indexes ({@link BTree}), and CRC32 WAL crash recovery ({@link WalManager}).
 *
 * <p>Thread-safe via {@link ReentrantReadWriteLock}: concurrent auto-commit reads execute
 * in parallel under the read lock, auto-commit writes serialize under the write lock, and
 * explicit {@code BEGIN..COMMIT/ROLLBACK} transactions hold the write lock bound to their
 * owning thread (preventing dirty reads and cross-thread transaction hijacking).
 */
public final class Database implements AutoCloseable {

    public static final int MAX_LIKE_PATTERN_LENGTH = 1024;
    public static final int MAX_LIKE_TEXT_LENGTH = 4096;
    public static final int MAX_INTERMEDIATE_ROWS = 100_000;

    private final Pager pager;
    private final WalManager wal;
    private final WalManager.RecoveryStats recoveryStats;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();

    private final Map<String, TableSchema> catalog = new LinkedHashMap<>();
    private Map<String, TableSchema> txnCatalogSnapshot;
    private volatile boolean explicitTxnActive;
    private volatile Thread txnOwnerThread;
    private long activeTxnId;
    private volatile boolean closed;
    private volatile boolean broken;

    private Database(Pager pager, WalManager wal, boolean pendingWal) throws IOException {
        this.pager = pager;
        this.wal = wal;
        this.recoveryStats = wal.recover(pager);
        if (pendingWal) {
            pager.finalizeRecoveryAndValidate(recoveryStats.replayedPages() > 0);
        }
        initializeOrLoadCatalog();
    }

    public static Database open(Path dbPath) throws IOException {
        return open(dbPath, Pager.DEFAULT_BUFFER_POOL_PAGES);
    }

    public static Database open(Path dbPath, int bufferPoolPages) throws IOException {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        boolean pendingWal = WalManager.hasPendingWal(dbPath);
        Pager pager = new Pager(dbPath, bufferPoolPages, pendingWal);
        WalManager wal = null;
        try {
            wal = new WalManager(dbPath);
            return new Database(pager, wal, pendingWal);
        } catch (IOException | RuntimeException e) {
            safeClose(wal);
            safeClose(pager);
            throw e;
        }
    }

    public WalManager.RecoveryStats recoveryStats() {
        return recoveryStats;
    }

    public Pager pager() {
        return pager;
    }

    public WalManager wal() {
        return wal;
    }

    /**
     * Executes a single SQL statement and returns its {@link QueryResult}.
     */
    public QueryResult execute(String sql) throws IOException {
        Statement stmt = SqlParser.parse(sql);
        return executeStatement(stmt);
    }

    /**
     * Executes one or more semicolon-separated SQL statements, returning the result of each.
     */
    public List<QueryResult> executeScript(String sql) throws IOException {
        List<Statement> stmts = SqlParser.parseAll(sql);
        List<QueryResult> results = new ArrayList<>(stmts.size());
        for (Statement stmt : stmts) {
            results.add(executeStatement(stmt));
        }
        return results;
    }

    public QueryResult executeStatement(Statement stmt) throws IOException {
        Objects.requireNonNull(stmt, "stmt must not be null");
        boolean ownerOfTxn = explicitTxnActive && txnOwnerThread == Thread.currentThread();
        if (isReadOnly(stmt) && !ownerOfTxn) {
            rwLock.readLock().lock();
            try {
                ensureOpen();
                return dispatchReadOnly(stmt);
            } finally {
                rwLock.readLock().unlock();
            }
        }

        rwLock.writeLock().lock();
        try {
            ensureOpen();
            if (isReadOnly(stmt)) {
                return dispatchReadOnly(stmt);
            }
            return switch (stmt) {
                case Statement.Begin ignored -> executeBegin();
                case Statement.Commit ignored -> executeCommit();
                case Statement.Rollback ignored -> executeRollback();
                default -> executeMutating(stmt);
            };
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private static boolean isReadOnly(Statement stmt) {
        return stmt instanceof Statement.Select
                || stmt instanceof Statement.ShowTables
                || stmt instanceof Statement.Describe
                || stmt instanceof Statement.Explain;
    }

    private QueryResult dispatchReadOnly(Statement stmt) throws IOException {
        return switch (stmt) {
            case Statement.ShowTables ignored -> executeShowTables();
            case Statement.Describe d -> executeDescribe(d);
            case Statement.Select s -> executeSelect(s);
            case Statement.Explain e -> executeExplain(e);
            default -> throw new IllegalStateException("Expected read-only statement: " + stmt);
        };
    }

    private QueryResult executeMutating(Statement stmt) throws IOException {
        boolean implicit = !explicitTxnActive;
        if (!implicit && txnOwnerThread != Thread.currentThread()) {
            throw new SqlExecutionException("Active transaction is owned by another thread");
        }

        long txnId = implicit ? pager.nextTxnId() : activeTxnId;
        Map<String, TableSchema> preStmtCatalog = new LinkedHashMap<>(catalog);
        Pager.Savepoint savepoint = implicit ? null : pager.createSavepoint();

        if (implicit) {
            pager.beginTransaction();
        }
        try {
            QueryResult res = switch (stmt) {
                case Statement.CreateTable ct -> executeCreateTable(ct);
                case Statement.DropTable dt -> executeDropTable(dt);
                case Statement.CreateIndex ci -> executeCreateIndex(ci);
                case Statement.Insert ins -> executeInsert(ins);
                case Statement.Update upd -> executeUpdate(upd);
                case Statement.Delete del -> executeDelete(del);
                default -> throw new IllegalStateException("Unexpected mutating statement: " + stmt);
            };
            if (implicit) {
                try {
                    pager.commitTransaction(txnId, wal);
                } catch (Pager.PostWalCommitException e) {
                    markBrokenAndCloseBestEffort();
                    throw e;
                }
            }
            return res;
        } catch (Pager.PostWalCommitException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            catalog.clear();
            catalog.putAll(preStmtCatalog);
            if (implicit) {
                try {
                    pager.rollbackTransaction(txnId, wal);
                } catch (IOException ignored) {
                    // Best-effort rollback on failure.
                }
            } else if (savepoint != null) {
                try {
                    pager.restoreSavepoint(savepoint);
                } catch (IOException restoreErr) {
                    e.addSuppressed(restoreErr);
                }
            }
            if (e instanceof ArithmeticException || e instanceof IllegalArgumentException) {
                throw new SqlExecutionException(e.getMessage(), e);
            }
            throw e;
        }
    }

    // ==================== Transactions ====================

    private QueryResult executeBegin() {
        if (explicitTxnActive) {
            throw new SqlExecutionException("A transaction is already active");
        }
        txnCatalogSnapshot = new LinkedHashMap<>(catalog);
        activeTxnId = pager.nextTxnId();
        pager.beginTransaction();
        explicitTxnActive = true;
        txnOwnerThread = Thread.currentThread();
        // Acquire an extra write-lock hold that stays held until COMMIT/ROLLBACK/close.
        rwLock.writeLock().lock();
        return QueryResult.ofMessage("BEGIN", 0);
    }

    private QueryResult executeCommit() throws IOException {
        if (!explicitTxnActive) {
            throw new SqlExecutionException("No active transaction to COMMIT");
        }
        if (txnOwnerThread != Thread.currentThread()) {
            throw new SqlExecutionException("Cannot COMMIT a transaction owned by another thread");
        }
        long txnId = activeTxnId;
        Map<String, TableSchema> snapshot = txnCatalogSnapshot;
        try {
            pager.commitTransaction(txnId, wal);
            return QueryResult.ofMessage("COMMIT", 0);
        } catch (Pager.PostWalCommitException e) {
            markBrokenAndCloseBestEffort();
            throw e;
        } catch (IOException | RuntimeException e) {
            // Pre-WAL-force failure: roll back pager and restore catalog cleanly.
            try {
                pager.rollbackTransaction(txnId, wal);
            } catch (IOException rbErr) {
                e.addSuppressed(rbErr);
            }
            if (snapshot != null) {
                catalog.clear();
                catalog.putAll(snapshot);
            }
            throw e;
        } finally {
            explicitTxnActive = false;
            txnOwnerThread = null;
            txnCatalogSnapshot = null;
            rwLock.writeLock().unlock();
        }
    }

    private QueryResult executeRollback() throws IOException {
        if (!explicitTxnActive) {
            throw new SqlExecutionException("No active transaction to ROLLBACK");
        }
        if (txnOwnerThread != Thread.currentThread()) {
            throw new SqlExecutionException("Cannot ROLLBACK a transaction owned by another thread");
        }
        try {
            pager.rollbackTransaction(activeTxnId, wal);
            if (txnCatalogSnapshot != null) {
                catalog.clear();
                catalog.putAll(txnCatalogSnapshot);
            }
            return QueryResult.ofMessage("ROLLBACK", 0);
        } finally {
            explicitTxnActive = false;
            txnOwnerThread = null;
            txnCatalogSnapshot = null;
            rwLock.writeLock().unlock();
        }
    }

    private void markBrokenAndCloseBestEffort() {
        broken = true;
        closed = true;
        safeClose(wal);
        safeClose(pager);
    }

    // ==================== Catalog Management ====================

    private void initializeOrLoadCatalog() throws IOException {
        int catalogRoot = pager.catalogRootPageId();
        if (catalogRoot == 0) {
            BTree catTree = BTree.create(pager, null);
            pager.setCatalogRootPageId(catTree.rootPageId());
            pager.flushAll();
            return;
        }

        BTree catTree = new BTree(pager, catalogRoot);
        for (BTree.Entry entry : catTree.scanAll()) {
            TableSchema schema = RecordCodec.decodeTableSchema(entry.value());
            catalog.put(schema.name().toLowerCase(Locale.ROOT), schema);
        }
    }

    private void persistSchemaToCatalog(TableSchema schema) throws IOException {
        byte[] catKey = RecordCodec.encodeCatalogKey(schema.name().toLowerCase(Locale.ROOT));
        byte[] encodedSchema = RecordCodec.encodeTableSchema(schema);
        int catalogRoot = pager.catalogRootPageId();
        int[] rootRef = {catalogRoot};
        BTree catTree = new BTree(pager, catalogRoot, newRoot -> rootRef[0] = newRoot);
        catTree.put(catKey, encodedSchema);
        if (rootRef[0] != catalogRoot) {
            pager.setCatalogRootPageId(rootRef[0]);
        }
        catalog.put(schema.name().toLowerCase(Locale.ROOT), schema);
    }

    private void deleteSchemaFromCatalog(String tableNameLower) throws IOException {
        int catalogRoot = pager.catalogRootPageId();
        BTree catTree = new BTree(pager, catalogRoot);
        catTree.delete(RecordCodec.encodeCatalogKey(tableNameLower));
        catalog.remove(tableNameLower);
    }

    private TableSchema requireTable(String name) {
        TableSchema schema = catalog.get(name.toLowerCase(Locale.ROOT));
        if (schema == null) {
            throw new SqlExecutionException("Table does not exist: " + name);
        }
        return schema;
    }

    private static Row decodeAndValidateRow(TableSchema schema, byte[] raw) throws IOException {
        Row row;
        try {
            row = RecordCodec.decodeRow(raw);
        } catch (IllegalArgumentException e) {
            throw new IOException("Corrupt row data in table '" + schema.name() + "': " + e.getMessage(), e);
        }
        if (row.size() != schema.columns().size()) {
            throw new IOException(
                    "Corrupt row arity in table '" + schema.name() + "': expected "
                            + schema.columns().size() + " columns, got " + row.size());
        }
        return row;
    }

    // ==================== DDL ====================

    private QueryResult executeCreateTable(Statement.CreateTable stmt) throws IOException {
        String key = stmt.tableName().toLowerCase(Locale.ROOT);
        if (catalog.containsKey(key)) {
            if (stmt.ifNotExists()) {
                return QueryResult.ofMessage("Table already exists: " + stmt.tableName(), 0);
            }
            throw new SqlExecutionException("Table already exists: " + stmt.tableName());
        }

        // Pre-validate table schema & catalog encoding before allocating pages.
        List<ColumnDef> cols = stmt.columns();
        Map<String, TableSchema.IndexDef> previewIndexes = new LinkedHashMap<>();
        for (int i = 0; i < cols.size(); i++) {
            ColumnDef col = cols.get(i);
            if ((col.primaryKey() && col.type() != DataType.INT) || (col.unique() && !col.primaryKey())) {
                String idxName = (col.primaryKey() ? "__pk_" : "__uq_")
                        + key + "_" + col.name().toLowerCase(Locale.ROOT);
                previewIndexes.put(
                        idxName,
                        new TableSchema.IndexDef(idxName, stmt.tableName(), col.name(), i, true, 1));
            }
        }
        TableSchema preview = new TableSchema(stmt.tableName(), cols, 1, 1L, previewIndexes);
        RecordCodec.encodeCatalogKey(key);
        RecordCodec.encodeTableSchema(preview);

        BTree dataTree = BTree.create(pager, null);
        Map<String, TableSchema.IndexDef> autoIndexes = new LinkedHashMap<>();
        for (Map.Entry<String, TableSchema.IndexDef> e : previewIndexes.entrySet()) {
            BTree idxTree = BTree.create(pager, null);
            autoIndexes.put(e.getKey(), e.getValue().withRootPageId(idxTree.rootPageId()));
        }

        TableSchema schema = new TableSchema(stmt.tableName(), cols, dataTree.rootPageId(), 1L, autoIndexes);
        persistSchemaToCatalog(schema);
        return QueryResult.ofMessage("Table '" + stmt.tableName() + "' created.", 0);
    }

    private QueryResult executeDropTable(Statement.DropTable stmt) throws IOException {
        String key = stmt.tableName().toLowerCase(Locale.ROOT);
        TableSchema schema = catalog.get(key);
        if (schema == null) {
            if (stmt.ifExists()) {
                return QueryResult.ofMessage("Table does not exist (ignored): " + stmt.tableName(), 0);
            }
            throw new SqlExecutionException("Table does not exist: " + stmt.tableName());
        }

        new BTree(pager, schema.rootPageId()).freeAllPages();
        for (TableSchema.IndexDef idx : schema.indexes().values()) {
            new BTree(pager, idx.rootPageId()).freeAllPages();
        }
        deleteSchemaFromCatalog(key);
        return QueryResult.ofMessage("Table '" + schema.name() + "' dropped.", 0);
    }

    private QueryResult executeCreateIndex(Statement.CreateIndex stmt) throws IOException {
        TableSchema schema = requireTable(stmt.tableName());
        String idxKey = stmt.indexName().toLowerCase(Locale.ROOT);
        if (schema.indexes().containsKey(idxKey)) {
            if (stmt.ifNotExists()) {
                return QueryResult.ofMessage("Index already exists: " + stmt.indexName(), 0);
            }
            throw new SqlExecutionException("Index already exists: " + stmt.indexName());
        }

        int colIdx = schema.columnIndex(stmt.columnName());
        if (colIdx < 0) {
            throw new SqlExecutionException(
                    "Column '" + stmt.columnName() + "' does not exist on table '" + schema.name() + "'");
        }

        // Pre-validate updated schema size and every existing row's index key before allocating pages.
        TableSchema.IndexDef previewDef = new TableSchema.IndexDef(
                stmt.indexName(), schema.name(), schema.columns().get(colIdx).name(), colIdx, stmt.unique(), 1);
        RecordCodec.encodeTableSchema(schema.withIndex(previewDef));

        BTree dataTree = new BTree(pager, schema.rootPageId());
        List<byte[]> preparedIndexKeys = new ArrayList<>();
        Set<Value> seenUnique = stmt.unique() ? new HashSet<>() : null;
        for (BTree.Entry entry : dataTree.scanAll()) {
            Row row = decodeAndValidateRow(schema, entry.value());
            Value val = row.get(colIdx);
            if (seenUnique != null && !val.isNull() && !seenUnique.add(val)) {
                throw new SqlExecutionException(
                        "UNIQUE index violation on column '" + stmt.columnName() + "' for value " + val);
            }
            preparedIndexKeys.add(RecordCodec.encodeIndexKey(val, row.rowId()));
        }

        BTree idxTree = BTree.create(pager, null);
        int[] idxRoot = {idxTree.rootPageId()};
        BTree writableIdx = new BTree(pager, idxRoot[0], newRoot -> idxRoot[0] = newRoot);
        for (byte[] keyBytes : preparedIndexKeys) {
            writableIdx.put(keyBytes, new byte[0]);
        }

        TableSchema.IndexDef idxDef = previewDef.withRootPageId(idxRoot[0]);
        persistSchemaToCatalog(schema.withIndex(idxDef));
        return QueryResult.ofMessage("Index '" + stmt.indexName() + "' created.", 0);
    }

    private QueryResult executeShowTables() {
        List<String> names = new ArrayList<>();
        for (TableSchema s : catalog.values()) {
            names.add(s.name());
        }
        Collections.sort(names);
        List<List<Value>> rows = new ArrayList<>(names.size());
        for (String name : names) {
            rows.add(List.of(Value.ofText(name)));
        }
        return QueryResult.ofRows(List.of("table_name"), rows);
    }

    private QueryResult executeDescribe(Statement.Describe stmt) {
        TableSchema schema = requireTable(stmt.tableName());
        List<List<Value>> rows = new ArrayList<>();
        List<ColumnDef> cols = schema.columns();
        for (int i = 0; i < cols.size(); i++) {
            ColumnDef c = cols.get(i);
            boolean indexed = (i == schema.primaryKeyIndex()) || (schema.findIndexForColumn(i) != null);
            rows.add(List.of(
                    Value.ofText(c.name()),
                    Value.ofText(c.type().name()),
                    Value.ofBoolean(c.primaryKey()),
                    Value.ofBoolean(c.notNull()),
                    Value.ofBoolean(c.unique()),
                    Value.ofBoolean(indexed)));
        }
        return QueryResult.ofRows(
                List.of("column", "type", "primary_key", "not_null", "unique", "indexed"),
                rows);
    }

    // ==================== DML: INSERT, UPDATE, DELETE ====================

    private QueryResult executeInsert(Statement.Insert stmt) throws IOException {
        TableSchema schema = requireTable(stmt.tableName());
        List<ColumnDef> schemaCols = schema.columns();

        int[] targetPositions;
        if (stmt.columns().isEmpty()) {
            targetPositions = new int[schemaCols.size()];
            for (int i = 0; i < schemaCols.size(); i++) {
                targetPositions[i] = i;
            }
        } else {
            targetPositions = new int[stmt.columns().size()];
            Set<Integer> seenCols = new HashSet<>();
            for (int i = 0; i < stmt.columns().size(); i++) {
                String colName = stmt.columns().get(i);
                int idx = schema.columnIndex(colName);
                if (idx < 0) {
                    throw new SqlExecutionException(
                            "Column '" + colName + "' does not exist on table '" + schema.name() + "'");
                }
                if (!seenCols.add(idx)) {
                    throw new SqlExecutionException("Duplicate column in INSERT: " + colName);
                }
                targetPositions[i] = idx;
            }
        }

        // Pre-evaluate & validate EVERY row, constraint, encoded row, and ALL index keys before mutating pages.
        List<Row> preparedRows = new ArrayList<>(stmt.rows().size());
        long nextRowId = schema.nextRowId();
        Set<Long> batchRowIds = new HashSet<>();
        Map<String, Set<Value>> batchUniqueValues = new HashMap<>();

        BTree existingDataTree = new BTree(pager, schema.rootPageId());
        for (List<Expr> rawExprs : stmt.rows()) {
            if (rawExprs.size() != targetPositions.length) {
                throw new SqlExecutionException(
                        "INSERT column count (" + targetPositions.length
                                + ") does not match VALUES count (" + rawExprs.size() + ")");
            }
            Value[] values = new Value[schemaCols.size()];
            for (int i = 0; i < values.length; i++) {
                values[i] = Value.ofNull();
            }
            for (int i = 0; i < targetPositions.length; i++) {
                int colPos = targetPositions[i];
                Value eval = evalExpr(rawExprs.get(i), EvalContext.EMPTY);
                values[colPos] = coerceSafely(eval, schemaCols.get(colPos).type());
            }

            for (int i = 0; i < schemaCols.size(); i++) {
                if (schemaCols.get(i).notNull() && values[i].isNull()) {
                    throw new SqlExecutionException(
                            "NOT NULL constraint failed: " + schema.name() + "." + schemaCols.get(i).name());
                }
            }

            long rowId;
            if (schema.hasIntPrimaryKey()) {
                rowId = values[schema.primaryKeyIndex()].asInt();
                if (!batchRowIds.add(rowId)
                        || existingDataTree.get(RecordCodec.encodeSortableLong(rowId)) != null) {
                    throw new SqlExecutionException(
                            "PRIMARY KEY constraint failed: duplicate key " + rowId);
                }
                if (rowId >= nextRowId) {
                    nextRowId = (rowId == Long.MAX_VALUE) ? Long.MAX_VALUE : rowId + 1;
                }
            } else {
                if (nextRowId == Long.MAX_VALUE) {
                    throw new SqlExecutionException("Row ID sequence overflow on table " + schema.name());
                }
                rowId = nextRowId++;
                batchRowIds.add(rowId);
            }

            // Pre-validate index keys for ALL indexes (unique AND non-unique).
            for (TableSchema.IndexDef idx : schema.indexes().values()) {
                Value v = values[idx.columnIndex()];
                encodeIndexKeySafely(v, rowId, idx.columnName());
                if (idx.unique() && !v.isNull()) {
                    Set<Value> seen = batchUniqueValues.computeIfAbsent(idx.name(), k -> new HashSet<>());
                    if (!seen.add(v) || indexContainsValue(idx, v, -1L)) {
                        throw new SqlExecutionException(
                                "UNIQUE constraint failed: " + schema.name() + "." + idx.columnName()
                                        + " = " + v.toDisplayString());
                    }
                }
            }

            Row row = new Row(rowId, List.of(values));
            encodeRowSafely(row);
            preparedRows.add(row);
        }

        int[] dataRootRef = {schema.rootPageId()};
        BTree dataTree = new BTree(pager, dataRootRef[0], newRoot -> dataRootRef[0] = newRoot);
        Map<String, TableSchema.IndexDef> updatedIndexes = new LinkedHashMap<>(schema.indexes());

        for (Row row : preparedRows) {
            dataTree.put(RecordCodec.encodeSortableLong(row.rowId()), RecordCodec.encodeRow(row));
            for (Map.Entry<String, TableSchema.IndexDef> entry : updatedIndexes.entrySet()) {
                TableSchema.IndexDef idx = entry.getValue();
                int[] idxRootRef = {idx.rootPageId()};
                BTree idxTree = new BTree(pager, idxRootRef[0], newRoot -> idxRootRef[0] = newRoot);
                idxTree.put(RecordCodec.encodeIndexKey(row.get(idx.columnIndex()), row.rowId()), new byte[0]);
                if (idxRootRef[0] != idx.rootPageId()) {
                    entry.setValue(idx.withRootPageId(idxRootRef[0]));
                }
            }
        }

        TableSchema updatedSchema = new TableSchema(
                schema.name(), schema.columns(), dataRootRef[0], nextRowId, updatedIndexes);
        persistSchemaToCatalog(updatedSchema);
        return QueryResult.ofMessage("Inserted " + preparedRows.size() + " row(s).", preparedRows.size());
    }

    private QueryResult executeUpdate(Statement.Update stmt) throws IOException {
        TableSchema schema = requireTable(stmt.tableName());
        List<ColumnDef> cols = schema.columns();

        int[] assignColIdx = new int[stmt.assignments().size()];
        for (int i = 0; i < stmt.assignments().size(); i++) {
            String colName = stmt.assignments().get(i).columnName();
            int idx = schema.columnIndex(colName);
            if (idx < 0) {
                throw new SqlExecutionException(
                        "Column '" + colName + "' does not exist on table '" + schema.name() + "'");
            }
            assignColIdx[i] = idx;
        }

        List<Row> candidates = fetchRowsForSingleTable(schema, stmt.where());
        List<Row> matched = new ArrayList<>();
        for (Row row : candidates) {
            EvalContext ctx = EvalContext.singleTable(schema, schema.name(), row);
            if (stmt.where() == null || evalPredicate(stmt.where(), ctx)) {
                matched.add(row);
            }
        }

        if (matched.isEmpty()) {
            return QueryResult.ofMessage("Updated 0 row(s).", 0);
        }

        Set<Long> matchedIds = new HashSet<>();
        for (Row r : matched) {
            matchedIds.add(r.rowId());
        }

        List<Row> updatedRows = new ArrayList<>(matched.size());
        Set<Long> newIdsInBatch = new HashSet<>();
        Map<String, Set<Value>> batchUnique = new HashMap<>();
        BTree existingDataTree = new BTree(pager, schema.rootPageId());
        long nextRowId = schema.nextRowId();

        for (Row oldRow : matched) {
            EvalContext ctx = EvalContext.singleTable(schema, schema.name(), oldRow);
            Value[] newVals = new Value[cols.size()];
            for (int c = 0; c < cols.size(); c++) {
                newVals[c] = oldRow.get(c);
            }
            for (int i = 0; i < assignColIdx.length; i++) {
                int c = assignColIdx[i];
                Value eval = evalExpr(stmt.assignments().get(i).value(), ctx);
                newVals[c] = coerceSafely(eval, cols.get(c).type());
            }

            for (int c = 0; c < cols.size(); c++) {
                if (cols.get(c).notNull() && newVals[c].isNull()) {
                    throw new SqlExecutionException(
                            "NOT NULL constraint failed: " + schema.name() + "." + cols.get(c).name());
                }
            }

            long newRowId = schema.hasIntPrimaryKey() ? newVals[schema.primaryKeyIndex()].asInt() : oldRow.rowId();
            if (!newIdsInBatch.add(newRowId)) {
                throw new SqlExecutionException("PRIMARY KEY constraint failed: duplicate key " + newRowId);
            }
            if (newRowId != oldRow.rowId() && !matchedIds.contains(newRowId)
                    && existingDataTree.get(RecordCodec.encodeSortableLong(newRowId)) != null) {
                throw new SqlExecutionException("PRIMARY KEY constraint failed: duplicate key " + newRowId);
            }
            if (newRowId >= nextRowId) {
                nextRowId = (newRowId == Long.MAX_VALUE) ? Long.MAX_VALUE : newRowId + 1;
            }

            // Pre-validate index keys for ALL indexes (unique AND non-unique).
            for (TableSchema.IndexDef idx : schema.indexes().values()) {
                Value newVal = newVals[idx.columnIndex()];
                encodeIndexKeySafely(newVal, newRowId, idx.columnName());
                if (idx.unique() && !newVal.isNull()) {
                    Set<Value> seen = batchUnique.computeIfAbsent(idx.name(), k -> new HashSet<>());
                    if (!seen.add(newVal)) {
                        throw new SqlExecutionException(
                                "UNIQUE constraint failed: " + schema.name() + "." + idx.columnName());
                    }
                    if (indexContainsValueOutsideSet(idx, newVal, matchedIds)) {
                        throw new SqlExecutionException(
                                "UNIQUE constraint failed: " + schema.name() + "." + idx.columnName());
                    }
                }
            }

            Row newRow = new Row(newRowId, List.of(newVals));
            encodeRowSafely(newRow);
            updatedRows.add(newRow);
        }

        int[] dataRootRef = {schema.rootPageId()};
        BTree dataTree = new BTree(pager, dataRootRef[0], newRoot -> dataRootRef[0] = newRoot);
        Map<String, TableSchema.IndexDef> updatedIndexes = new LinkedHashMap<>(schema.indexes());

        for (Row oldRow : matched) {
            dataTree.delete(RecordCodec.encodeSortableLong(oldRow.rowId()));
            for (TableSchema.IndexDef idx : updatedIndexes.values()) {
                BTree idxTree = new BTree(pager, idx.rootPageId());
                idxTree.delete(RecordCodec.encodeIndexKey(oldRow.get(idx.columnIndex()), oldRow.rowId()));
            }
        }

        for (Row newRow : updatedRows) {
            dataTree.put(RecordCodec.encodeSortableLong(newRow.rowId()), RecordCodec.encodeRow(newRow));
            for (Map.Entry<String, TableSchema.IndexDef> entry : updatedIndexes.entrySet()) {
                TableSchema.IndexDef idx = entry.getValue();
                int[] idxRootRef = {idx.rootPageId()};
                BTree idxTree = new BTree(pager, idxRootRef[0], newRoot -> idxRootRef[0] = newRoot);
                idxTree.put(RecordCodec.encodeIndexKey(newRow.get(idx.columnIndex()), newRow.rowId()), new byte[0]);
                if (idxRootRef[0] != idx.rootPageId()) {
                    entry.setValue(idx.withRootPageId(idxRootRef[0]));
                }
            }
        }

        TableSchema updatedSchema = new TableSchema(
                schema.name(), schema.columns(), dataRootRef[0], nextRowId, updatedIndexes);
        persistSchemaToCatalog(updatedSchema);
        return QueryResult.ofMessage("Updated " + updatedRows.size() + " row(s).", updatedRows.size());
    }

    private QueryResult executeDelete(Statement.Delete stmt) throws IOException {
        TableSchema schema = requireTable(stmt.tableName());
        List<Row> candidates = fetchRowsForSingleTable(schema, stmt.where());
        List<Row> toDelete = new ArrayList<>();
        for (Row row : candidates) {
            EvalContext ctx = EvalContext.singleTable(schema, schema.name(), row);
            if (stmt.where() == null || evalPredicate(stmt.where(), ctx)) {
                toDelete.add(row);
            }
        }

        if (toDelete.isEmpty()) {
            return QueryResult.ofMessage("Deleted 0 row(s).", 0);
        }

        BTree dataTree = new BTree(pager, schema.rootPageId());
        for (Row row : toDelete) {
            dataTree.delete(RecordCodec.encodeSortableLong(row.rowId()));
            for (TableSchema.IndexDef idx : schema.indexes().values()) {
                BTree idxTree = new BTree(pager, idx.rootPageId());
                idxTree.delete(RecordCodec.encodeIndexKey(row.get(idx.columnIndex()), row.rowId()));
            }
        }
        return QueryResult.ofMessage("Deleted " + toDelete.size() + " row(s).", toDelete.size());
    }

    // ==================== Query Planning, Index Scans & EXPLAIN ====================

    private record AccessPlan(
            String strategy,
            String detail,
            TableSchema.IndexDef index,
            boolean primaryKeyAccess,
            Value exactKey,
            Value rangeLower,
            boolean lowerInclusive,
            Value rangeUpper,
            boolean upperInclusive) {
    }

    private AccessPlan planTableAccess(TableSchema schema, String tableAlias, Expr where, boolean hasJoins) {
        if (where == null) {
            return fullTableScan(schema);
        }
        List<Expr> conjuncts = flattenAnd(where);

        // 1. INT PRIMARY KEY equality or range scan.
        if (schema.hasIntPrimaryKey()) {
            String pkName = schema.primaryKeyColumn().name();
            for (Expr c : conjuncts) {
                Value eqVal = extractColumnLiteralMatch(
                        c, tableAlias, pkName, Expr.BinaryOperator.EQ, hasJoins);
                if (eqVal != null && eqVal.type() == DataType.INT) {
                    return new AccessPlan(
                            "PRIMARY KEY B+TREE LOOKUP",
                            schema.name() + "." + pkName + " = " + eqVal.toDisplayString(),
                            null, true, eqVal, null, false, null, false);
                }
            }
            AccessPlan pkRange = extractRangePlan(conjuncts, schema, tableAlias, pkName, null, true, hasJoins);
            if (pkRange != null) {
                return pkRange;
            }
        }

        // 2. Secondary B+Tree index equality lookup (falling back to full scan if literal exceeds key limit).
        for (TableSchema.IndexDef idx : schema.indexes().values()) {
            for (Expr c : conjuncts) {
                Value eqVal = extractColumnLiteralMatch(
                        c, tableAlias, idx.columnName(), Expr.BinaryOperator.EQ, hasJoins);
                if (eqVal != null && !eqVal.isNull()) {
                    try {
                        Value coerced = eqVal.coerceTo(schema.columns().get(idx.columnIndex()).type());
                        // Validate literal fits in B+Tree index key before committing to INDEX SCAN.
                        RecordCodec.encodeIndexKey(coerced, 0L);
                        return new AccessPlan(
                                "INDEX SCAN",
                                idx.name() + " ON " + schema.name() + "(" + idx.columnName() + " = "
                                        + coerced.toDisplayString() + ")",
                                idx, false, coerced, null, false, null, false);
                    } catch (IllegalArgumentException ignored) {
                        // Type mismatch or oversized TEXT literal falls back safely to FULL TABLE SCAN.
                    }
                }
            }
        }

        // 3. Secondary B+Tree index range scan.
        for (TableSchema.IndexDef idx : schema.indexes().values()) {
            AccessPlan idxRange = extractRangePlan(
                    conjuncts, schema, tableAlias, idx.columnName(), idx, false, hasJoins);
            if (idxRange != null) {
                return idxRange;
            }
        }

        return fullTableScan(schema);
    }

    private static AccessPlan fullTableScan(TableSchema schema) {
        return new AccessPlan("FULL TABLE SCAN", schema.name(), null, false, null, null, false, null, false);
    }

    private AccessPlan extractRangePlan(
            List<Expr> conjuncts,
            TableSchema schema,
            String tableAlias,
            String colName,
            TableSchema.IndexDef index,
            boolean isPk,
            boolean hasJoins) {
        DataType colType = schema.columns().get(schema.columnIndex(colName)).type();
        Value lower = null;
        boolean lowerInc = false;
        Value upper = null;
        boolean upperInc = false;

        for (Expr c : conjuncts) {
            Value gt = extractColumnLiteralMatch(c, tableAlias, colName, Expr.BinaryOperator.GT, hasJoins);
            Value gte = extractColumnLiteralMatch(c, tableAlias, colName, Expr.BinaryOperator.GTE, hasJoins);
            Value lt = extractColumnLiteralMatch(c, tableAlias, colName, Expr.BinaryOperator.LT, hasJoins);
            Value lte = extractColumnLiteralMatch(c, tableAlias, colName, Expr.BinaryOperator.LTE, hasJoins);
            try {
                if (gt != null && !gt.isNull()) {
                    Value v = gt.coerceTo(colType);
                    if (!isPk) {
                        RecordCodec.encodeIndexKey(v, 0L);
                    }
                    lower = v;
                    lowerInc = false;
                } else if (gte != null && !gte.isNull()) {
                    Value v = gte.coerceTo(colType);
                    if (!isPk) {
                        RecordCodec.encodeIndexKey(v, 0L);
                    }
                    lower = v;
                    lowerInc = true;
                } else if (lt != null && !lt.isNull()) {
                    Value v = lt.coerceTo(colType);
                    if (!isPk) {
                        RecordCodec.encodeIndexKey(v, 0L);
                    }
                    upper = v;
                    upperInc = false;
                } else if (lte != null && !lte.isNull()) {
                    Value v = lte.coerceTo(colType);
                    if (!isPk) {
                        RecordCodec.encodeIndexKey(v, 0L);
                    }
                    upper = v;
                    upperInc = true;
                }
            } catch (IllegalArgumentException ignored) {
                // Skip non-coercible or oversized literal (falls back to FULL TABLE SCAN).
            }
        }

        if (lower == null && upper == null) {
            return null;
        }
        String bounds = (lower != null ? (lowerInc ? ">= " : "> ") + lower.toDisplayString() : "")
                + (lower != null && upper != null ? " AND " : "")
                + (upper != null ? (upperInc ? "<= " : "< ") + upper.toDisplayString() : "");
        if (isPk) {
            return new AccessPlan(
                    "PRIMARY KEY B+TREE RANGE SCAN",
                    schema.name() + "." + colName + " " + bounds,
                    null, true, null, lower, lowerInc, upper, upperInc);
        }
        return new AccessPlan(
                "INDEX RANGE SCAN",
                index.name() + " ON " + schema.name() + "(" + colName + " " + bounds + ")",
                index, false, null, lower, lowerInc, upper, upperInc);
    }

    private static List<Expr> flattenAnd(Expr expr) {
        List<Expr> list = new ArrayList<>();
        if (expr instanceof Expr.BinaryOp bin && bin.op() == Expr.BinaryOperator.AND) {
            list.addAll(flattenAnd(bin.left()));
            list.addAll(flattenAnd(bin.right()));
        } else {
            list.add(expr);
        }
        return list;
    }

    private Value extractColumnLiteralMatch(
            Expr expr,
            String tableAlias,
            String colName,
            Expr.BinaryOperator wantedOp,
            boolean hasJoins) {
        if (!(expr instanceof Expr.BinaryOp bin)) {
            return null;
        }
        if (bin.op() == wantedOp
                && matchesColumn(bin.left(), tableAlias, colName, hasJoins)
                && isConstantExpr(bin.right())) {
            return evalExpr(bin.right(), EvalContext.EMPTY);
        }
        Expr.BinaryOperator flipped = flipComparison(bin.op());
        if (flipped == wantedOp
                && matchesColumn(bin.right(), tableAlias, colName, hasJoins)
                && isConstantExpr(bin.left())) {
            return evalExpr(bin.left(), EvalContext.EMPTY);
        }
        return null;
    }

    private static Expr.BinaryOperator flipComparison(Expr.BinaryOperator op) {
        return switch (op) {
            case EQ -> Expr.BinaryOperator.EQ;
            case LT -> Expr.BinaryOperator.GT;
            case LTE -> Expr.BinaryOperator.GTE;
            case GT -> Expr.BinaryOperator.LT;
            case GTE -> Expr.BinaryOperator.LTE;
            default -> null;
        };
    }

    /**
     * Matches column qualifiers strictly against the table's effective alias.
     */
    private static boolean matchesColumn(
            Expr expr, String effectiveAlias, String colName, boolean hasJoins) {
        if (!(expr instanceof Expr.ColumnRef cr)) {
            return false;
        }
        if (!cr.columnName().equalsIgnoreCase(colName)) {
            return false;
        }
        if (cr.tableQualifier() == null) {
            return !hasJoins;
        }
        return cr.tableQualifier().equalsIgnoreCase(effectiveAlias);
    }

    private static boolean isConstantExpr(Expr expr) {
        return switch (expr) {
            case Expr.Literal ignored -> true;
            case Expr.UnaryOp u -> isConstantExpr(u.operand());
            case Expr.BinaryOp b -> isConstantExpr(b.left()) && isConstantExpr(b.right());
            default -> false;
        };
    }

    private List<Row> fetchRowsForSingleTable(TableSchema schema, Expr where) throws IOException {
        AccessPlan plan = planTableAccess(schema, schema.name(), where, false);
        return executeAccessPlan(schema, plan);
    }

    private List<Row> executeAccessPlan(TableSchema schema, AccessPlan plan) throws IOException {
        BTree dataTree = new BTree(pager, schema.rootPageId());

        if (plan.primaryKeyAccess()) {
            if (plan.exactKey() != null) {
                byte[] raw = dataTree.get(RecordCodec.encodeSortableLong(plan.exactKey().asInt()));
                return raw == null ? List.of() : List.of(decodeAndValidateRow(schema, raw));
            }
            byte[] start = (plan.rangeLower() != null)
                    ? RecordCodec.encodeSortableLong(plan.rangeLower().asInt())
                    : null;
            byte[] end = (plan.rangeUpper() != null)
                    ? RecordCodec.encodeSortableLong(plan.rangeUpper().asInt())
                    : null;
            List<BTree.Entry> entries = dataTree.rangeScan(start, end, MAX_INTERMEDIATE_ROWS);
            List<Row> rows = new ArrayList<>(entries.size());
            for (BTree.Entry e : entries) {
                rows.add(decodeAndValidateRow(schema, e.value()));
            }
            return rows;
        }

        if (plan.index() != null) {
            BTree idxTree = new BTree(pager, plan.index().rootPageId());
            byte[] start;
            byte[] end;
            if (plan.exactKey() != null) {
                start = RecordCodec.encodeIndexKey(plan.exactKey(), Long.MIN_VALUE);
                end = RecordCodec.encodeIndexKey(plan.exactKey(), Long.MAX_VALUE);
            } else {
                start = (plan.rangeLower() != null)
                        ? RecordCodec.encodeIndexKey(plan.rangeLower(), Long.MIN_VALUE)
                        : null;
                end = (plan.rangeUpper() != null)
                        ? RecordCodec.encodeIndexKey(plan.rangeUpper(), Long.MAX_VALUE)
                        : null;
            }
            List<BTree.Entry> idxEntries = idxTree.rangeScan(start, end, MAX_INTERMEDIATE_ROWS);
            List<Row> rows = new ArrayList<>(idxEntries.size());
            Set<Long> seenIds = new HashSet<>();
            for (BTree.Entry idxEntry : idxEntries) {
                long rowId = RecordCodec.extractRowIdFromIndexKey(idxEntry.key());
                if (seenIds.add(rowId)) {
                    byte[] raw = dataTree.get(RecordCodec.encodeSortableLong(rowId));
                    if (raw != null) {
                        rows.add(decodeAndValidateRow(schema, raw));
                    }
                }
            }
            return rows;
        }

        List<BTree.Entry> entries = dataTree.rangeScan(null, null, MAX_INTERMEDIATE_ROWS);
        List<Row> rows = new ArrayList<>(entries.size());
        for (BTree.Entry e : entries) {
            rows.add(decodeAndValidateRow(schema, e.value()));
        }
        return rows;
    }

    private QueryResult executeExplain(Statement.Explain stmt) {
        List<List<Value>> planRows = new ArrayList<>();
        int step = 1;

        Statement inner = stmt.inner();
        if (inner instanceof Statement.Select sel) {
            if (sel.from() == null) {
                planRows.add(List.of(Value.ofInt(step++), Value.ofText("CONSTANT EVAL"), Value.ofText("No FROM table")));
            } else {
                TableSchema base = requireTable(sel.from().tableName());
                AccessPlan access = planTableAccess(
                        base, sel.from().effectiveAlias(), sel.where(), !sel.joins().isEmpty());
                planRows.add(List.of(
                        Value.ofInt(step++),
                        Value.ofText(access.strategy()),
                        Value.ofText(access.detail())));
                for (Statement.JoinClause j : sel.joins()) {
                    requireTable(j.table().tableName());
                    planRows.add(List.of(
                            Value.ofInt(step++),
                            Value.ofText(j.joinType().name() + " JOIN"),
                            Value.ofText(j.table().tableName() + " AS " + j.table().effectiveAlias())));
                }
                if (sel.where() != null) {
                    planRows.add(List.of(Value.ofInt(step++), Value.ofText("FILTER"), Value.ofText("WHERE predicate")));
                }
                if (!sel.groupBy().isEmpty() || containsAggregate(sel.items()) || sel.having() != null) {
                    planRows.add(List.of(
                            Value.ofInt(step++),
                            Value.ofText("AGGREGATE"),
                            Value.ofText(sel.groupBy().isEmpty()
                                    ? "Global aggregation"
                                    : "GROUP BY (" + sel.groupBy().size() + " key(s))")));
                }
                if (sel.distinct()) {
                    planRows.add(List.of(Value.ofInt(step++), Value.ofText("DISTINCT"), Value.ofText("Deduplicate rows")));
                }
                if (!sel.orderBy().isEmpty()) {
                    planRows.add(List.of(
                            Value.ofInt(step++),
                            Value.ofText("SORT"),
                            Value.ofText("ORDER BY (" + sel.orderBy().size() + " key(s))")));
                }
                if (sel.limit() != null || sel.offset() != null) {
                    planRows.add(List.of(
                            Value.ofInt(step++),
                            Value.ofText("SLICE"),
                            Value.ofText("LIMIT=" + sel.limit() + ", OFFSET=" + sel.offset())));
                }
            }
        } else if (inner instanceof Statement.Update upd) {
            TableSchema schema = requireTable(upd.tableName());
            AccessPlan access = planTableAccess(schema, schema.name(), upd.where(), false);
            planRows.add(List.of(Value.ofInt(step++), Value.ofText(access.strategy()), Value.ofText(access.detail())));
            planRows.add(List.of(Value.ofInt(step++), Value.ofText("UPDATE"), Value.ofText(schema.name())));
        } else if (inner instanceof Statement.Delete del) {
            TableSchema schema = requireTable(del.tableName());
            AccessPlan access = planTableAccess(schema, schema.name(), del.where(), false);
            planRows.add(List.of(Value.ofInt(step++), Value.ofText(access.strategy()), Value.ofText(access.detail())));
            planRows.add(List.of(Value.ofInt(step++), Value.ofText("DELETE"), Value.ofText(schema.name())));
        } else {
            planRows.add(List.of(Value.ofInt(step++), Value.ofText("DIRECT"), Value.ofText(inner.getClass().getSimpleName())));
        }

        return QueryResult.ofRows(List.of("step", "operation", "detail"), planRows);
    }

    // ==================== SELECT Execution ====================

    private QueryResult executeSelect(Statement.Select sel) throws IOException {
        List<TableBinding> bindings = new ArrayList<>();
        Set<String> seenAliases = new HashSet<>();
        List<EvalContext> contexts;

        if (sel.from() == null) {
            contexts = List.of(EvalContext.EMPTY);
        } else {
            TableSchema baseSchema = requireTable(sel.from().tableName());
            String baseAlias = sel.from().effectiveAlias();
            seenAliases.add(baseAlias.toLowerCase(Locale.ROOT));
            bindings.add(new TableBinding(baseSchema, baseAlias));

            // Pre-validate all JOIN table names & duplicate effective aliases before scanning.
            for (Statement.JoinClause join : sel.joins()) {
                TableSchema rightSchema = requireTable(join.table().tableName());
                String rightAlias = join.table().effectiveAlias();
                if (!seenAliases.add(rightAlias.toLowerCase(Locale.ROOT))) {
                    throw new SqlExecutionException("Duplicate table alias in query: " + rightAlias);
                }
                bindings.add(new TableBinding(rightSchema, rightAlias));
            }

            AccessPlan basePlan = planTableAccess(baseSchema, baseAlias, sel.where(), !sel.joins().isEmpty());
            List<Row> baseRows = executeAccessPlan(baseSchema, basePlan);

            contexts = new ArrayList<>(baseRows.size());
            for (Row r : baseRows) {
                contexts.add(EvalContext.singleTable(baseSchema, baseAlias, r));
            }

            for (int jIdx = 0; jIdx < sel.joins().size(); jIdx++) {
                Statement.JoinClause join = sel.joins().get(jIdx);
                TableBinding rightBinding = bindings.get(jIdx + 1);
                TableSchema rightSchema = rightBinding.schema();
                String rightAlias = rightBinding.alias();

                List<Row> rightRows = executeAccessPlan(rightSchema, fullTableScan(rightSchema));
                List<EvalContext> joined = new ArrayList<>();
                Row nullRightRow = nullRowFor(rightSchema);

                for (EvalContext leftCtx : contexts) {
                    boolean matchedAny = false;
                    for (Row rightRow : rightRows) {
                        EvalContext combined = leftCtx.withTable(rightSchema, rightAlias, rightRow);
                        if (evalPredicate(join.onCondition(), combined)) {
                            if (joined.size() >= MAX_INTERMEDIATE_ROWS) {
                                throw new SqlExecutionException(
                                        "JOIN intermediate result exceeded maximum of " + MAX_INTERMEDIATE_ROWS + " rows");
                            }
                            joined.add(combined);
                            matchedAny = true;
                        }
                    }
                    if (!matchedAny && join.joinType() == Statement.JoinType.LEFT) {
                        if (joined.size() >= MAX_INTERMEDIATE_ROWS) {
                            throw new SqlExecutionException(
                                    "JOIN intermediate result exceeded maximum of " + MAX_INTERMEDIATE_ROWS + " rows");
                        }
                        joined.add(leftCtx.withTable(rightSchema, rightAlias, nullRightRow));
                    }
                }
                contexts = joined;
            }
        }

        // 2. Apply WHERE filter.
        if (sel.where() != null) {
            List<EvalContext> filtered = new ArrayList<>();
            for (EvalContext ctx : contexts) {
                if (evalPredicate(sel.where(), ctx)) {
                    filtered.add(ctx);
                }
            }
            contexts = filtered;
        }

        // 3. Expand wildcards (* and alias.*).
        List<Statement.SelectItem> expandedItems = expandSelectItems(sel.items(), bindings);
        List<String> outputColumns = new ArrayList<>(expandedItems.size());
        for (Statement.SelectItem item : expandedItems) {
            outputColumns.add(deriveColumnLabel(item));
        }

        // 4. Validate column references on empty inputs so bad columns fail even on 0-row tables.
        if (contexts.isEmpty()) {
            for (Statement.SelectItem item : expandedItems) {
                validateExprColumns(item.expr(), bindings);
            }
            for (Expr g : sel.groupBy()) {
                validateExprColumns(g, bindings);
            }
            if (sel.having() != null) {
                validateExprColumns(sel.having(), bindings);
            }
        }

        // 5. Aggregation / GROUP BY vs simple row projection.
        boolean isAggregateQuery = !sel.groupBy().isEmpty()
                || containsAggregate(expandedItems)
                || sel.having() != null
                || orderByContainsAggregate(sel.orderBy());

        record ProjectedRow(List<Value> outputValues, List<Value> sortKeys) {
        }

        List<ProjectedRow> projected = new ArrayList<>();
        if (isAggregateQuery) {
            Map<List<Value>, List<EvalContext>> groups = new LinkedHashMap<>();
            if (sel.groupBy().isEmpty()) {
                groups.put(List.of(), contexts);
            } else {
                for (EvalContext ctx : contexts) {
                    List<Value> groupKey = new ArrayList<>(sel.groupBy().size());
                    for (Expr gExpr : sel.groupBy()) {
                        groupKey.add(evalExpr(gExpr, ctx));
                    }
                    groups.computeIfAbsent(groupKey, k -> new ArrayList<>()).add(ctx);
                }
            }

            for (List<EvalContext> groupRows : groups.values()) {
                if (sel.having() != null && !evalAggregatePredicate(sel.having(), groupRows)) {
                    continue;
                }
                List<Value> rowVals = new ArrayList<>(expandedItems.size());
                Map<String, Value> aliasValues = new HashMap<>();
                for (int i = 0; i < expandedItems.size(); i++) {
                    Statement.SelectItem item = expandedItems.get(i);
                    Value v = evalAggregateExpr(item.expr(), groupRows);
                    rowVals.add(v);
                    if (item.alias() != null) {
                        aliasValues.put(item.alias().toLowerCase(Locale.ROOT), v);
                    }
                }
                List<Value> sortKeys = evalOrderKeysForGroup(sel.orderBy(), groupRows, aliasValues);
                projected.add(new ProjectedRow(rowVals, sortKeys));
            }
        } else {
            for (EvalContext ctx : contexts) {
                List<Value> rowVals = new ArrayList<>(expandedItems.size());
                Map<String, Value> aliasValues = new HashMap<>();
                for (int i = 0; i < expandedItems.size(); i++) {
                    Statement.SelectItem item = expandedItems.get(i);
                    Value v = evalExpr(item.expr(), ctx);
                    rowVals.add(v);
                    if (item.alias() != null) {
                        aliasValues.put(item.alias().toLowerCase(Locale.ROOT), v);
                    }
                }
                List<Value> sortKeys = evalOrderKeysForRow(sel.orderBy(), ctx, aliasValues);
                projected.add(new ProjectedRow(rowVals, sortKeys));
            }
        }

        // 6. DISTINCT.
        if (sel.distinct()) {
            Set<List<Value>> seen = new LinkedHashSet<>();
            List<ProjectedRow> deduped = new ArrayList<>();
            for (ProjectedRow pr : projected) {
                if (seen.add(pr.outputValues())) {
                    deduped.add(pr);
                }
            }
            projected = deduped;
        }

        // 7. ORDER BY.
        if (!sel.orderBy().isEmpty()) {
            List<Statement.OrderByItem> orderSpec = sel.orderBy();
            projected.sort((a, b) -> {
                for (int i = 0; i < orderSpec.size(); i++) {
                    int cmp = a.sortKeys().get(i).compareTo(b.sortKeys().get(i));
                    if (cmp != 0) {
                        return orderSpec.get(i).ascending() ? cmp : -cmp;
                    }
                }
                return 0;
            });
        }

        // 8. OFFSET & LIMIT (overflow-safe integer arithmetic).
        int offset = sel.offset() != null ? sel.offset() : 0;
        int start = Math.min(offset, projected.size());
        int end = (sel.limit() != null)
                ? start + Math.min(sel.limit(), projected.size() - start)
                : projected.size();

        List<List<Value>> finalRows = new ArrayList<>(Math.max(0, end - start));
        for (int i = start; i < end; i++) {
            finalRows.add(projected.get(i).outputValues());
        }
        return QueryResult.ofRows(outputColumns, finalRows);
    }

    private List<Statement.SelectItem> expandSelectItems(
            List<Statement.SelectItem> items, List<TableBinding> bindings) {
        List<Statement.SelectItem> expanded = new ArrayList<>();
        for (Statement.SelectItem item : items) {
            if (!item.wildcard()) {
                expanded.add(item);
                continue;
            }
            if (bindings.isEmpty()) {
                throw new SqlExecutionException("Cannot use '*' without a FROM table");
            }
            if (item.tableWildcard() != null) {
                TableBinding target = null;
                for (TableBinding b : bindings) {
                    if (b.alias().equalsIgnoreCase(item.tableWildcard())) {
                        target = b;
                        break;
                    }
                }
                if (target == null) {
                    throw new SqlExecutionException("Unknown table qualifier: " + item.tableWildcard());
                }
                for (ColumnDef col : target.schema().columns()) {
                    // Pass null alias so unqualified ORDER BY still enforces ambiguity across JOINs.
                    expanded.add(Statement.SelectItem.ofExpr(
                            new Expr.ColumnRef(target.alias(), col.name()), null));
                }
            } else {
                for (TableBinding b : bindings) {
                    for (ColumnDef col : b.schema().columns()) {
                        expanded.add(Statement.SelectItem.ofExpr(
                                new Expr.ColumnRef(b.alias(), col.name()), null));
                    }
                }
            }
        }
        return expanded;
    }

    private static void validateExprColumns(Expr expr, List<TableBinding> bindings) {
        switch (expr) {
            case Expr.Literal ignored -> {
            }
            case Expr.ColumnRef cr -> {
                int matches = 0;
                for (TableBinding b : bindings) {
                    if (cr.tableQualifier() != null && !b.alias().equalsIgnoreCase(cr.tableQualifier())) {
                        continue;
                    }
                    if (b.schema().columnIndex(cr.columnName()) >= 0) {
                        matches++;
                    }
                }
                if (matches == 0) {
                    throw new SqlExecutionException("Unknown column: " + cr.displayName());
                }
                if (matches > 1) {
                    throw new SqlExecutionException("Ambiguous column reference: " + cr.columnName());
                }
            }
            case Expr.BinaryOp b -> {
                validateExprColumns(b.left(), bindings);
                validateExprColumns(b.right(), bindings);
            }
            case Expr.UnaryOp u -> validateExprColumns(u.operand(), bindings);
            case Expr.IsNull n -> validateExprColumns(n.operand(), bindings);
            case Expr.Like l -> {
                validateExprColumns(l.operand(), bindings);
                validateExprColumns(l.pattern(), bindings);
            }
            case Expr.InList in -> {
                validateExprColumns(in.operand(), bindings);
                for (Expr item : in.items()) {
                    validateExprColumns(item, bindings);
                }
            }
            case Expr.Aggregate agg -> {
                if (!agg.star()) {
                    validateExprColumns(agg.argument(), bindings);
                }
            }
        }
    }

    private static String deriveColumnLabel(Statement.SelectItem item) {
        if (item.alias() != null) {
            return item.alias();
        }
        Expr e = item.expr();
        if (e instanceof Expr.ColumnRef cr) {
            return cr.columnName();
        }
        if (e instanceof Expr.Aggregate agg) {
            return agg.displayName();
        }
        if (e instanceof Expr.Literal lit) {
            return lit.value().toDisplayString();
        }
        return e.toString();
    }

    private List<Value> evalOrderKeysForRow(
            List<Statement.OrderByItem> orderBy, EvalContext ctx, Map<String, Value> aliasValues) {
        if (orderBy.isEmpty()) {
            return List.of();
        }
        List<Value> keys = new ArrayList<>(orderBy.size());
        for (Statement.OrderByItem item : orderBy) {
            if (item.expr() instanceof Expr.ColumnRef cr && cr.tableQualifier() == null) {
                Value aliased = aliasValues.get(cr.columnName().toLowerCase(Locale.ROOT));
                if (aliased != null) {
                    keys.add(aliased);
                    continue;
                }
            }
            keys.add(evalExpr(item.expr(), ctx));
        }
        return keys;
    }

    private List<Value> evalOrderKeysForGroup(
            List<Statement.OrderByItem> orderBy,
            List<EvalContext> groupRows,
            Map<String, Value> aliasValues) {
        if (orderBy.isEmpty()) {
            return List.of();
        }
        List<Value> keys = new ArrayList<>(orderBy.size());
        for (Statement.OrderByItem item : orderBy) {
            if (item.expr() instanceof Expr.ColumnRef cr && cr.tableQualifier() == null) {
                Value aliased = aliasValues.get(cr.columnName().toLowerCase(Locale.ROOT));
                if (aliased != null) {
                    keys.add(aliased);
                    continue;
                }
            }
            keys.add(evalAggregateExpr(item.expr(), groupRows));
        }
        return keys;
    }

    // ==================== Expression & Aggregate Evaluation ====================

    private boolean evalPredicate(Expr expr, EvalContext ctx) {
        Value v = evalExpr(expr, ctx);
        return v.type() == DataType.BOOLEAN && v.asBoolean();
    }

    private boolean evalAggregatePredicate(Expr expr, List<EvalContext> groupRows) {
        Value v = evalAggregateExpr(expr, groupRows);
        return v.type() == DataType.BOOLEAN && v.asBoolean();
    }

    private Value evalAggregateExpr(Expr expr, List<EvalContext> groupRows) {
        return switch (expr) {
            case Expr.Aggregate agg -> computeAggregate(agg, groupRows);
            case Expr.Literal lit -> lit.value();
            case Expr.ColumnRef cr -> groupRows.isEmpty() ? Value.ofNull() : evalExpr(cr, groupRows.get(0));
            case Expr.UnaryOp u -> evalUnaryValue(u.op(), evalAggregateExpr(u.operand(), groupRows));
            case Expr.IsNull isNull -> {
                Value v = evalAggregateExpr(isNull.operand(), groupRows);
                yield Value.ofBoolean(isNull.negated() ? !v.isNull() : v.isNull());
            }
            case Expr.Like like -> evalLikeValues(
                    evalAggregateExpr(like.operand(), groupRows),
                    evalAggregateExpr(like.pattern(), groupRows),
                    like.negated());
            case Expr.InList in -> {
                Value target = evalAggregateExpr(in.operand(), groupRows);
                List<Value> listVals = new ArrayList<>(in.items().size());
                for (Expr item : in.items()) {
                    listVals.add(evalAggregateExpr(item, groupRows));
                }
                yield evalInValues(target, listVals, in.negated());
            }
            case Expr.BinaryOp bin -> {
                if (bin.op() == Expr.BinaryOperator.AND) {
                    Value l = evalAggregateExpr(bin.left(), groupRows);
                    if (l.type() == DataType.BOOLEAN && !l.asBoolean()) {
                        yield Value.ofBoolean(false);
                    }
                    Value r = evalAggregateExpr(bin.right(), groupRows);
                    yield evalThreeValuedAnd(l, r);
                }
                if (bin.op() == Expr.BinaryOperator.OR) {
                    Value l = evalAggregateExpr(bin.left(), groupRows);
                    if (l.type() == DataType.BOOLEAN && l.asBoolean()) {
                        yield Value.ofBoolean(true);
                    }
                    Value r = evalAggregateExpr(bin.right(), groupRows);
                    yield evalThreeValuedOr(l, r);
                }
                yield evalBinaryValue(
                        bin.op(),
                        evalAggregateExpr(bin.left(), groupRows),
                        evalAggregateExpr(bin.right(), groupRows));
            }
        };
    }

    private Value computeAggregate(Expr.Aggregate agg, List<EvalContext> groupRows) {
        if (agg.func() == Expr.AggregateFunc.COUNT && agg.star()) {
            return Value.ofInt(groupRows.size());
        }

        List<Value> vals = new ArrayList<>();
        Set<Value> distinctSeen = agg.distinct() ? new HashSet<>() : null;
        for (EvalContext ctx : groupRows) {
            Value v = evalExpr(agg.argument(), ctx);
            if (v.isNull()) {
                continue;
            }
            if (distinctSeen == null || distinctSeen.add(v)) {
                vals.add(v);
            }
        }

        return switch (agg.func()) {
            case COUNT -> Value.ofInt(vals.size());
            case SUM -> {
                if (vals.isEmpty()) {
                    yield Value.ofNull();
                }
                boolean anyDouble = false;
                long intSum = 0L;
                double dblSum = 0.0;
                for (Value v : vals) {
                    if (!v.type().isNumeric()) {
                        throw new SqlExecutionException("SUM requires numeric values, got " + v.type());
                    }
                    if (v.type() == DataType.DOUBLE) {
                        anyDouble = true;
                        dblSum += v.asDouble();
                    } else {
                        try {
                            intSum = Math.addExact(intSum, v.asInt());
                        } catch (ArithmeticException e) {
                            throw new SqlExecutionException("Integer overflow in SUM", e);
                        }
                        dblSum += v.asInt();
                    }
                }
                yield anyDouble ? Value.ofDouble(dblSum) : Value.ofInt(intSum);
            }
            case AVG -> {
                if (vals.isEmpty()) {
                    yield Value.ofNull();
                }
                double sum = 0.0;
                for (Value v : vals) {
                    if (!v.type().isNumeric()) {
                        throw new SqlExecutionException("AVG requires numeric values, got " + v.type());
                    }
                    sum += v.asDouble();
                }
                yield Value.ofDouble(sum / vals.size());
            }
            case MIN -> {
                if (vals.isEmpty()) {
                    yield Value.ofNull();
                }
                Value best = vals.get(0);
                for (int i = 1; i < vals.size(); i++) {
                    if (vals.get(i).compareTo(best) < 0) {
                        best = vals.get(i);
                    }
                }
                yield best;
            }
            case MAX -> {
                if (vals.isEmpty()) {
                    yield Value.ofNull();
                }
                Value best = vals.get(0);
                for (int i = 1; i < vals.size(); i++) {
                    if (vals.get(i).compareTo(best) > 0) {
                        best = vals.get(i);
                    }
                }
                yield best;
            }
        };
    }

    private Value evalExpr(Expr expr, EvalContext ctx) {
        return switch (expr) {
            case Expr.Literal lit -> lit.value();
            case Expr.ColumnRef cr -> ctx.resolve(cr.tableQualifier(), cr.columnName());
            case Expr.UnaryOp u -> evalUnaryValue(u.op(), evalExpr(u.operand(), ctx));
            case Expr.IsNull isNull -> {
                Value v = evalExpr(isNull.operand(), ctx);
                yield Value.ofBoolean(isNull.negated() ? !v.isNull() : v.isNull());
            }
            case Expr.Like like -> evalLikeValues(
                    evalExpr(like.operand(), ctx),
                    evalExpr(like.pattern(), ctx),
                    like.negated());
            case Expr.InList in -> {
                Value target = evalExpr(in.operand(), ctx);
                List<Value> listVals = new ArrayList<>(in.items().size());
                for (Expr item : in.items()) {
                    listVals.add(evalExpr(item, ctx));
                }
                yield evalInValues(target, listVals, in.negated());
            }
            case Expr.BinaryOp bin -> {
                if (bin.op() == Expr.BinaryOperator.AND) {
                    Value l = evalExpr(bin.left(), ctx);
                    if (l.type() == DataType.BOOLEAN && !l.asBoolean()) {
                        yield Value.ofBoolean(false);
                    }
                    Value r = evalExpr(bin.right(), ctx);
                    yield evalThreeValuedAnd(l, r);
                }
                if (bin.op() == Expr.BinaryOperator.OR) {
                    Value l = evalExpr(bin.left(), ctx);
                    if (l.type() == DataType.BOOLEAN && l.asBoolean()) {
                        yield Value.ofBoolean(true);
                    }
                    Value r = evalExpr(bin.right(), ctx);
                    yield evalThreeValuedOr(l, r);
                }
                yield evalBinaryValue(bin.op(), evalExpr(bin.left(), ctx), evalExpr(bin.right(), ctx));
            }
            case Expr.Aggregate ignored ->
                    throw new SqlExecutionException("Aggregate function not allowed in this context");
        };
    }

    private static Value evalUnaryValue(Expr.UnaryOperator op, Value operand) {
        if (operand.isNull()) {
            return Value.ofNull();
        }
        return switch (op) {
            case NOT -> {
                if (operand.type() != DataType.BOOLEAN) {
                    throw new SqlExecutionException("NOT requires BOOLEAN operand, got " + operand.type());
                }
                yield Value.ofBoolean(!operand.asBoolean());
            }
            case NEG -> {
                if (operand.type() == DataType.INT) {
                    try {
                        yield Value.ofInt(Math.negateExact(operand.asInt()));
                    } catch (ArithmeticException e) {
                        throw new SqlExecutionException("Integer overflow in unary negation", e);
                    }
                }
                if (operand.type() == DataType.DOUBLE) {
                    yield Value.ofDouble(-operand.asDouble());
                }
                throw new SqlExecutionException("Unary '-' requires numeric operand, got " + operand.type());
            }
        };
    }

    private static Value evalThreeValuedAnd(Value l, Value r) {
        if ((l.type() == DataType.BOOLEAN && !l.asBoolean())
                || (r.type() == DataType.BOOLEAN && !r.asBoolean())) {
            return Value.ofBoolean(false);
        }
        if (l.isNull() || r.isNull()) {
            return Value.ofNull();
        }
        if (l.type() != DataType.BOOLEAN || r.type() != DataType.BOOLEAN) {
            throw new SqlExecutionException("AND requires BOOLEAN operands");
        }
        return Value.ofBoolean(l.asBoolean() && r.asBoolean());
    }

    private static Value evalThreeValuedOr(Value l, Value r) {
        if ((l.type() == DataType.BOOLEAN && l.asBoolean())
                || (r.type() == DataType.BOOLEAN && r.asBoolean())) {
            return Value.ofBoolean(true);
        }
        if (l.isNull() || r.isNull()) {
            return Value.ofNull();
        }
        if (l.type() != DataType.BOOLEAN || r.type() != DataType.BOOLEAN) {
            throw new SqlExecutionException("OR requires BOOLEAN operands");
        }
        return Value.ofBoolean(l.asBoolean() || r.asBoolean());
    }

    private static Value evalBinaryValue(Expr.BinaryOperator op, Value l, Value r) {
        if (l.isNull() || r.isNull()) {
            return Value.ofNull();
        }
        return switch (op) {
            case EQ, NEQ, LT, LTE, GT, GTE -> {
                OptionalInt cmpOpt;
                try {
                    cmpOpt = l.sqlCompare(r);
                } catch (IllegalArgumentException e) {
                    throw new SqlExecutionException(e.getMessage(), e);
                }
                if (cmpOpt.isEmpty()) {
                    yield Value.ofNull();
                }
                int cmp = cmpOpt.getAsInt();
                boolean res = switch (op) {
                    case EQ -> cmp == 0;
                    case NEQ -> cmp != 0;
                    case LT -> cmp < 0;
                    case LTE -> cmp <= 0;
                    case GT -> cmp > 0;
                    case GTE -> cmp >= 0;
                    default -> throw new IllegalStateException();
                };
                yield Value.ofBoolean(res);
            }
            case ADD, SUB, MUL, DIV, MOD -> evalArithmetic(op, l, r);
            default -> throw new IllegalStateException("Unexpected binary operator: " + op);
        };
    }

    private static Value evalArithmetic(Expr.BinaryOperator op, Value l, Value r) {
        if (!l.type().isNumeric() || !r.type().isNumeric()) {
            throw new SqlExecutionException("Arithmetic operator " + op + " requires numeric operands");
        }
        if (l.type() == DataType.INT && r.type() == DataType.INT) {
            long a = l.asInt();
            long b = r.asInt();
            try {
                return switch (op) {
                    case ADD -> Value.ofInt(Math.addExact(a, b));
                    case SUB -> Value.ofInt(Math.subtractExact(a, b));
                    case MUL -> Value.ofInt(Math.multiplyExact(a, b));
                    case DIV -> {
                        if (b == 0L) {
                            throw new SqlExecutionException("Division by zero");
                        }
                        if (a == Long.MIN_VALUE && b == -1L) {
                            throw new SqlExecutionException("Integer overflow in division");
                        }
                        yield Value.ofInt(a / b);
                    }
                    case MOD -> {
                        if (b == 0L) {
                            throw new SqlExecutionException("Modulo by zero");
                        }
                        if (a == Long.MIN_VALUE && b == -1L) {
                            throw new SqlExecutionException("Integer overflow in modulo");
                        }
                        yield Value.ofInt(a % b);
                    }
                    default -> throw new IllegalStateException();
                };
            } catch (ArithmeticException e) {
                throw new SqlExecutionException("Integer overflow in " + op, e);
            }
        }

        double a = l.asDouble();
        double b = r.asDouble();
        return switch (op) {
            case ADD -> Value.ofDouble(a + b);
            case SUB -> Value.ofDouble(a - b);
            case MUL -> Value.ofDouble(a * b);
            case DIV -> {
                if (b == 0.0) {
                    throw new SqlExecutionException("Division by zero");
                }
                yield Value.ofDouble(a / b);
            }
            case MOD -> {
                if (b == 0.0) {
                    throw new SqlExecutionException("Modulo by zero");
                }
                yield Value.ofDouble(a % b);
            }
            default -> throw new IllegalStateException();
        };
    }

    private static Value evalLikeValues(Value target, Value pattern, boolean negated) {
        if (target.isNull() || pattern.isNull()) {
            return Value.ofNull();
        }
        if (target.type() != DataType.TEXT || pattern.type() != DataType.TEXT) {
            throw new SqlExecutionException("LIKE requires TEXT operands");
        }
        boolean matched = sqlLikeMatch(pattern.asText(), target.asText());
        return Value.ofBoolean(negated ? !matched : matched);
    }

    private static Value evalInValues(Value target, List<Value> items, boolean negated) {
        if (target.isNull()) {
            return Value.ofNull();
        }
        boolean sawNull = false;
        for (Value item : items) {
            if (item.isNull()) {
                sawNull = true;
                continue;
            }
            OptionalInt cmp;
            try {
                cmp = target.sqlCompare(item);
            } catch (IllegalArgumentException e) {
                throw new SqlExecutionException(e.getMessage(), e);
            }
            if (cmp.isPresent() && cmp.getAsInt() == 0) {
                return Value.ofBoolean(!negated);
            }
        }
        if (sawNull) {
            return Value.ofNull();
        }
        return Value.ofBoolean(negated);
    }

    /**
     * Iterative polynomial-time SQL {@code LIKE} matcher ({@code %} = 0+ chars, {@code _} = 1 char)
     * with pattern and text length caps and early exit. Immune to regex ReDoS.
     */
    public static boolean sqlLikeMatch(String pattern, String text) {
        if (pattern.length() > MAX_LIKE_PATTERN_LENGTH) {
            throw new SqlExecutionException(
                    "LIKE pattern exceeds maximum allowed length of " + MAX_LIKE_PATTERN_LENGTH);
        }
        if (text.length() > MAX_LIKE_TEXT_LENGTH) {
            throw new SqlExecutionException(
                    "LIKE target text exceeds maximum allowed length of " + MAX_LIKE_TEXT_LENGTH);
        }
        int pLen = pattern.length();
        int tLen = text.length();
        boolean[] dp = new boolean[tLen + 1];
        boolean[] next = new boolean[tLen + 1];
        dp[0] = true;

        int pi = 0;
        while (pi < pLen) {
            char pc = pattern.charAt(pi);
            boolean anyTrue = false;
            if (pc == '%') {
                while (pi < pLen && pattern.charAt(pi) == '%') {
                    pi++;
                }
                next[0] = dp[0];
                anyTrue = next[0];
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti] || next[ti - 1];
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            } else if (pc == '_') {
                pi++;
                next[0] = false;
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti - 1];
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            } else {
                pi++;
                next[0] = false;
                for (int ti = 1; ti <= tLen; ti++) {
                    boolean val = dp[ti - 1] && text.charAt(ti - 1) == pc;
                    next[ti] = val;
                    if (val) {
                        anyTrue = true;
                    }
                }
            }
            if (!anyTrue) {
                return false;
            }
            boolean[] tmp = dp;
            dp = next;
            next = tmp;
        }
        return dp[tLen];
    }

    // ==================== Helpers ====================

    private static Value coerceSafely(Value value, DataType target) {
        try {
            return value.coerceTo(target);
        } catch (IllegalArgumentException e) {
            throw new SqlExecutionException(e.getMessage(), e);
        }
    }

    private static void encodeRowSafely(Row row) {
        try {
            RecordCodec.encodeRow(row);
        } catch (IllegalArgumentException e) {
            throw new SqlExecutionException(e.getMessage(), e);
        }
    }

    private static void encodeIndexKeySafely(Value val, long rowId, String colName) {
        try {
            RecordCodec.encodeIndexKey(val, rowId);
        } catch (IllegalArgumentException e) {
            throw new SqlExecutionException(
                    "Indexed column '" + colName + "' value exceeds maximum index key size: " + e.getMessage(), e);
        }
    }

    private boolean indexContainsValue(TableSchema.IndexDef idx, Value val, long ignoreRowId) throws IOException {
        BTree idxTree = new BTree(pager, idx.rootPageId());
        byte[] start = RecordCodec.encodeIndexKey(val, Long.MIN_VALUE);
        byte[] end = RecordCodec.encodeIndexKey(val, Long.MAX_VALUE);
        for (BTree.Entry e : idxTree.rangeScan(start, end)) {
            long rowId = RecordCodec.extractRowIdFromIndexKey(e.key());
            if (rowId != ignoreRowId) {
                return true;
            }
        }
        return false;
    }

    private boolean indexContainsValueOutsideSet(
            TableSchema.IndexDef idx, Value val, Set<Long> ignoredRowIds) throws IOException {
        BTree idxTree = new BTree(pager, idx.rootPageId());
        byte[] start = RecordCodec.encodeIndexKey(val, Long.MIN_VALUE);
        byte[] end = RecordCodec.encodeIndexKey(val, Long.MAX_VALUE);
        for (BTree.Entry e : idxTree.rangeScan(start, end)) {
            long rowId = RecordCodec.extractRowIdFromIndexKey(e.key());
            if (!ignoredRowIds.contains(rowId)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsAggregate(List<Statement.SelectItem> items) {
        for (Statement.SelectItem item : items) {
            if (!item.wildcard() && exprContainsAggregate(item.expr())) {
                return true;
            }
        }
        return false;
    }

    private static boolean orderByContainsAggregate(List<Statement.OrderByItem> orderBy) {
        for (Statement.OrderByItem item : orderBy) {
            if (exprContainsAggregate(item.expr())) {
                return true;
            }
        }
        return false;
    }

    private static boolean exprContainsAggregate(Expr expr) {
        return switch (expr) {
            case Expr.Aggregate ignored -> true;
            case Expr.BinaryOp b -> exprContainsAggregate(b.left()) || exprContainsAggregate(b.right());
            case Expr.UnaryOp u -> exprContainsAggregate(u.operand());
            case Expr.IsNull n -> exprContainsAggregate(n.operand());
            case Expr.Like l -> exprContainsAggregate(l.operand()) || exprContainsAggregate(l.pattern());
            case Expr.InList in -> {
                if (exprContainsAggregate(in.operand())) {
                    yield true;
                }
                for (Expr item : in.items()) {
                    if (exprContainsAggregate(item)) {
                        yield true;
                    }
                }
                yield false;
            }
            case Expr.Literal ignored -> false;
            case Expr.ColumnRef ignored -> false;
        };
    }

    private static Row nullRowFor(TableSchema schema) {
        List<Value> nulls = new ArrayList<>(schema.columns().size());
        for (int i = 0; i < schema.columns().size(); i++) {
            nulls.add(Value.ofNull());
        }
        return new Row(-1L, nulls);
    }

    private void ensureOpen() {
        if (broken) {
            throw new IllegalStateException("Database is in a broken state after I/O failure; reopen to recover");
        }
        if (closed) {
            throw new IllegalStateException("Database is already closed");
        }
    }

    @Override
    public void close() throws IOException {
        boolean locked = false;
        try {
            locked = rwLock.writeLock().tryLock(500, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            if (closed) {
                return;
            }
            closed = true;
            boolean releaseTxnHold = false;
            if (explicitTxnActive) {
                if (txnOwnerThread == Thread.currentThread()) {
                    releaseTxnHold = true;
                }
                try {
                    pager.rollbackTransaction(activeTxnId, wal);
                } catch (IOException ignored) {
                    // Best-effort rollback of uncommitted txn on close.
                }
                explicitTxnActive = false;
                txnOwnerThread = null;
                txnCatalogSnapshot = null;
            }
            IOException firstError = null;
            try {
                wal.close();
            } catch (IOException e) {
                firstError = e;
            }
            try {
                pager.close();
            } catch (IOException e) {
                if (firstError == null) {
                    firstError = e;
                }
            }
            if (releaseTxnHold) {
                rwLock.writeLock().unlock();
            }
            if (firstError != null) {
                throw firstError;
            }
        } finally {
            if (locked) {
                rwLock.writeLock().unlock();
            }
        }
    }

    private static void safeClose(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // Suppress secondary error.
        }
    }

    private record TableBinding(TableSchema schema, String alias) {
    }

    private record TableRowEntry(TableSchema schema, String alias, Row row) {
    }

    private static final class EvalContext {
        static final EvalContext EMPTY = new EvalContext(List.of());
        private final List<TableRowEntry> entries;

        private EvalContext(List<TableRowEntry> entries) {
            this.entries = entries;
        }

        static EvalContext singleTable(TableSchema schema, String alias, Row row) {
            return new EvalContext(List.of(new TableRowEntry(schema, alias, row)));
        }

        EvalContext withTable(TableSchema schema, String alias, Row row) {
            List<TableRowEntry> next = new ArrayList<>(entries.size() + 1);
            next.addAll(entries);
            next.add(new TableRowEntry(schema, alias, row));
            return new EvalContext(next);
        }

        /**
         * Resolves a column strictly against each table's effective alias.
         */
        Value resolve(String qualifier, String colName) {
            Value found = null;
            int matches = 0;
            for (TableRowEntry entry : entries) {
                if (qualifier != null && !entry.alias().equalsIgnoreCase(qualifier)) {
                    continue;
                }
                int idx = entry.schema().columnIndex(colName);
                if (idx >= 0) {
                    found = entry.row().get(idx);
                    matches++;
                }
            }
            if (matches == 0) {
                String ref = qualifier != null ? qualifier + "." + colName : colName;
                throw new SqlExecutionException("Unknown column: " + ref);
            }
            if (matches > 1) {
                throw new SqlExecutionException("Ambiguous column reference: " + colName);
            }
            return found;
        }
    }

    public static final class SqlExecutionException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public SqlExecutionException(String message) {
            super(message);
        }

        public SqlExecutionException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
