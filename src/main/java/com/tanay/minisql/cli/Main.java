package com.tanay.minisql.cli;

import com.tanay.minisql.engine.Database;
import com.tanay.minisql.engine.QueryResult;
import com.tanay.minisql.sql.Lexer;
import com.tanay.minisql.sql.Statement;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/**
 * CLI entrypoint and interactive multi-line REPL for MiniSQL.
 */
public final class Main {

    private static final String DEFAULT_DB_FILE = "minisql.db";

    private Main() {
    }

    public static void main(String[] args) {
        Path dbPath = Path.of(DEFAULT_DB_FILE);
        String execSql = null;

        try {
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--help", "-h" -> {
                        printUsage();
                        return;
                    }
                    case "--db" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--db requires a file path");
                        }
                        try {
                            dbPath = Path.of(args[++i]);
                        } catch (InvalidPathException e) {
                            throw new IllegalArgumentException("invalid --db path: " + e.getMessage());
                        }
                    }
                    case "--exec" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--exec requires a SQL string");
                        }
                        execSql = args[++i];
                    }
                    default -> throw new IllegalArgumentException("unknown argument '" + arg + "'");
                }
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Error: " + e.getMessage());
            printUsage();
            System.exit(1);
            return;
        }

        Database db = null;
        try {
            db = Database.open(dbPath);
            final Database openedDb = db;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    openedDb.close();
                } catch (IOException ignored) {
                    // Best-effort close on JVM shutdown.
                }
            }, "minisql-shutdown-hook"));

            if (execSql != null) {
                List<QueryResult> results = db.executeScript(execSql);
                for (QueryResult r : results) {
                    System.out.println(r.formatTable());
                }
                return;
            }

            runRepl(db, dbPath);
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            System.exit(1);
        } finally {
            if (db != null) {
                try {
                    db.close();
                } catch (IOException ignored) {
                    // Already exiting.
                }
            }
        }
    }

    private static void runRepl(Database db, Path dbPath) throws IOException {
        System.out.println("MiniSQL 1.0 (Pure Java 21 Embedded SQL Engine)");
        System.out.println("Database: " + dbPath.toAbsolutePath().normalize());
        System.out.println("Type SQL statements ending with ';', or '.tables', '.schema [table]', '.help', '.exit'.");

        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        StringBuilder buffer = new StringBuilder();

        while (true) {
            System.out.print(buffer.isEmpty() ? "minisql> " : "    ...> ");
            System.out.flush();

            String line = reader.readLine();
            if (line == null) {
                System.out.println();
                break;
            }

            String trimmed = line.trim();
            if (buffer.isEmpty()) {
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (trimmed.startsWith(".")) {
                    if (!handleMetaCommand(db, trimmed)) {
                        break;
                    }
                    continue;
                }
            }

            long nextLen = (long) buffer.length() + (buffer.isEmpty() ? 0 : 1) + line.length();
            if (nextLen > Lexer.MAX_SQL_LENGTH) {
                buffer.setLength(0);
                System.err.println(
                        "Error: REPL input buffer exceeded maximum SQL length of "
                                + Lexer.MAX_SQL_LENGTH + " characters; buffer cleared.");
                continue;
            }

            if (!buffer.isEmpty()) {
                buffer.append('\n');
            }
            buffer.append(line);

            if (endsWithUnquotedSemicolon(buffer.toString())) {
                String sql = buffer.toString();
                buffer.setLength(0);
                try {
                    List<QueryResult> results = db.executeScript(sql);
                    for (QueryResult r : results) {
                        System.out.println(r.formatTable());
                    }
                } catch (Exception e) {
                    System.err.println("Error: " + e.getMessage());
                }
            }
        }
    }

    private static boolean handleMetaCommand(Database db, String cmdLine) {
        String[] parts = cmdLine.split("\\s+");
        String cmd = parts[0].toLowerCase(Locale.ROOT);
        try {
            switch (cmd) {
                case ".exit", ".quit" -> {
                    return false;
                }
                case ".help" -> System.out.println("""
                        Meta commands:
                          .tables            List all tables
                          .schema [table]    Show schema for a table (or all tables)
                          .help              Show this help
                          .exit / .quit      Close database and exit
                        """);
                case ".tables" -> System.out.println(
                        db.executeStatement(new Statement.ShowTables()).formatTable());
                case ".schema" -> {
                    if (parts.length >= 2) {
                        System.out.println(
                                db.executeStatement(new Statement.Describe(parts[1])).formatTable());
                    } else {
                        QueryResult tables = db.executeStatement(new Statement.ShowTables());
                        if (tables.rows().isEmpty()) {
                            System.out.println("(no tables)");
                        } else {
                            for (var row : tables.rows()) {
                                String tName = row.get(0).asText();
                                System.out.println("-- Table: " + QueryResult.sanitizeTerminalText(tName));
                                System.out.println(
                                        db.executeStatement(new Statement.Describe(tName)).formatTable());
                            }
                        }
                    }
                }
                default -> System.err.println("Unknown meta command: " + cmd + " (try .help)");
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
        }
        return true;
    }

    /**
     * Checks whether a buffered SQL string terminates with a semicolon outside quotes,
     * {@code --} line comments, and {@code /* ... *\/} block comments.
     */
    public static boolean endsWithUnquotedSemicolon(String sql) {
        boolean inSingle = false;
        boolean inDouble = false;
        boolean inLineComment = false;
        boolean inBlockComment = false;
        char lastSignificant = 0;

        int len = sql.length();
        for (int i = 0; i < len; i++) {
            char c = sql.charAt(i);
            if (inLineComment) {
                if (c == '\n') {
                    inLineComment = false;
                }
                continue;
            }
            if (inBlockComment) {
                if (c == '*' && i + 1 < len && sql.charAt(i + 1) == '/') {
                    inBlockComment = false;
                    i++;
                }
                continue;
            }
            if (inSingle) {
                if (c == '\'') {
                    if (i + 1 < len && sql.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        inSingle = false;
                    }
                }
                continue;
            }
            if (inDouble) {
                if (c == '"') {
                    if (i + 1 < len && sql.charAt(i + 1) == '"') {
                        i++;
                    } else {
                        inDouble = false;
                    }
                }
                continue;
            }
            if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                inLineComment = true;
                i++;
                continue;
            }
            if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                inBlockComment = true;
                i++;
                continue;
            }
            if (c == '\'') {
                inSingle = true;
                lastSignificant = c;
            } else if (c == '"') {
                inDouble = true;
                lastSignificant = c;
            } else if (!Character.isWhitespace(c)) {
                lastSignificant = c;
            }
        }
        return !inSingle && !inDouble && !inBlockComment && lastSignificant == ';';
    }

    private static void printUsage() {
        System.out.println("""
                MiniSQL — Pure Java 21 Embedded Relational SQL Database

                Usage:
                  java -cp build/main com.tanay.minisql.cli.Main [options]

                Options:
                  --db <path>       Path to database file (default: minisql.db)
                  --exec "<sql>"    Execute SQL statement(s) non-interactively and exit
                  --help, -h        Show this help message
                """);
    }
}
