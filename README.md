# MiniSQL — Relational SQL Database from Scratch in Pure Java 21

An embedded, disk-backed relational SQL database engine built from scratch in pure **Java 21** with **zero external dependencies**.

## Architecture

MiniSQL implements a full relational storage and execution stack across six clean packages (`com.tanay.minisql`):

- **Data Model & Binary Codec (`model/`)**: Typed immutable values (`INT`, `DOUBLE`, `TEXT`, `BOOLEAN`, `NULL`) with SQL 3-valued comparison, order-preserving binary key encoding, and a deterministic binary `RecordCodec` with strict size/column bounds (zero Java `ObjectInputStream` serialization).
- **Paged Storage & B+Tree (`storage/`)**: Fixed 4096-byte pages (`Page`) with magic/version header validation on Page 0, `FileChannel`-backed `Pager` with an LRU buffer pool and persistent free-page reuse list, and a disk-backed `BTree` supporting leaf & internal node splits, ordered leaf-linked range scans, updates, deletes, and full page reclamation.
- **ACID Write-Ahead Log (`wal/`)**: Companion `.wal` file with length-prefixed CRC32-checksummed frames (`BEGIN`, `PAGE_WRITE`, `COMMIT`, `ROLLBACK`, `CHECKPOINT`). Crash recovery replays committed transactions since the last checkpoint, discards uncommitted/rolled-back transactions, and cleanly truncates incomplete or corrupt trailing frames.
- **SQL Frontend (`sql/`)**: Bounded `Lexer`, sealed `Expr` and `Statement` ASTs, and a depth-capped recursive-descent `SqlParser`.
- **Query Planner & Engine (`engine/`)**: Thread-safe `Database` (`ReentrantReadWriteLock`), persisted system catalog B+Tree surviving restarts, primary key & secondary B+Tree index acceleration, `EXPLAIN` plan reporting, ACID transactions, and an ASCII box `QueryResult` formatter.
- **CLI & Interactive REPL (`cli/`)**: Non-interactive `--exec` mode and multi-line `minisql>` REPL supporting `.tables`, `.schema [table]`, `.help`, and `.exit`.

## Supported SQL

| Category | Statements & Features |
| --- | --- |
| **DDL & Catalog** | `CREATE TABLE [IF NOT EXISTS]` (`INT`, `DOUBLE`, `TEXT`, `BOOLEAN`, `PRIMARY KEY`, `NOT NULL`, `UNIQUE`), `DROP TABLE [IF EXISTS]`, `CREATE [UNIQUE] INDEX [IF NOT EXISTS]`, `SHOW TABLES`, `DESCRIBE` |
| **DML** | Multi-row `INSERT INTO ... VALUES (...), (...)`, `UPDATE ... SET ... [WHERE]`, `DELETE FROM ... [WHERE]` |
| **Queries** | `SELECT [DISTINCT]`, `INNER JOIN` / `LEFT [OUTER] JOIN ... ON`, `WHERE` (`AND`/`OR`/`NOT`/`LIKE`/`IN`/`IS [NOT] NULL`/arithmetic), `GROUP BY`, `HAVING`, `COUNT`/`SUM`/`AVG`/`MIN`/`MAX`, `ORDER BY [ASC\|DESC]`, `LIMIT` / `OFFSET` |
| **Transactions & Plans** | `BEGIN`, `COMMIT`, `ROLLBACK`, `EXPLAIN <statement>` |

## Security & Robustness Design

- **File Hardening**: Both `.db` and `.wal` files reject symlinks and non-regular files and enforce owner-only POSIX permissions (`0600` file / `0700` newly created parent directory).
- **Parser & Execution Bounds**: Enforces max SQL length (64 KiB), max token count (4,096), max expression nesting depth (64), polynomial-time ReDoS-safe `LIKE` matching (1,024-char pattern cap), and strict binary codec size limits.

## Project Layout

```text
src/main/java/com/tanay/minisql/
├── model/      DataType, Value, ColumnDef, TableSchema, Row, RecordCodec
├── storage/    Page, Pager, BTree
├── wal/        WalManager
├── sql/        Token, Lexer, Expr, Statement, SqlParser
├── engine/     Database, QueryResult
└── cli/        Main
src/test/java/com/tanay/minisql/
└── MiniSqlTestSuite.java
scripts/
├── build.sh
└── test.sh
```

## Quick Start

Requires **JDK 21+**. Scripts resolve JDK 21+ in order: `MINISQL_JDK_HOME` → `JAVA_HOME` → `PATH`.

### Build & Test

```bash
./scripts/build.sh
./scripts/test.sh
# or with an explicit JDK 21 path:
MINISQL_JDK_HOME=/path/to/jdk21 ./scripts/test.sh
```

### Run CLI / Interactive REPL

```bash
# Non-interactive SQL execution
java -cp build/main com.tanay.minisql.cli.Main --db ./demo.db --exec "
  CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL);
  INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob');
  SELECT * FROM users ORDER BY id ASC;
"

# Interactive REPL
java -cp build/main com.tanay.minisql.cli.Main --db ./demo.db
```
