package com.tanay.minisql.engine;

import com.tanay.minisql.model.DataType;
import com.tanay.minisql.model.Value;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Structured SQL execution result with a terminal-safe ASCII box table formatter.
 */
public final class QueryResult {

    private final List<String> columns;
    private final List<List<Value>> rows;
    private final int affectedRows;
    private final String message;
    private final boolean tabular;

    private QueryResult(
            List<String> columns,
            List<List<Value>> rows,
            int affectedRows,
            String message,
            boolean tabular) {
        this.columns = List.copyOf(columns);
        List<List<Value>> rowCopies = new ArrayList<>(rows.size());
        for (List<Value> r : rows) {
            rowCopies.add(List.copyOf(r));
        }
        this.rows = List.copyOf(rowCopies);
        this.affectedRows = affectedRows;
        this.message = message;
        this.tabular = tabular;
    }

    public static QueryResult ofRows(List<String> columns, List<List<Value>> rows) {
        Objects.requireNonNull(columns, "columns must not be null");
        Objects.requireNonNull(rows, "rows must not be null");
        return new QueryResult(columns, rows, rows.size(), null, true);
    }

    public static QueryResult ofMessage(String message, int affectedRows) {
        Objects.requireNonNull(message, "message must not be null");
        return new QueryResult(List.of(), List.of(), affectedRows, message, false);
    }

    public List<String> columns() {
        return columns;
    }

    public List<List<Value>> rows() {
        return rows;
    }

    public int affectedRows() {
        return affectedRows;
    }

    public String message() {
        return message;
    }

    public boolean isTabular() {
        return tabular;
    }

    /**
     * Renders the result as a clean ASCII box table (sanitizing control/ANSI characters
     * in column names and cell values) or a status line for DDL/DML statements.
     */
    public String formatTable() {
        if (!tabular) {
            return message != null ? sanitizeTerminalText(message) : "OK";
        }
        int colCount = columns.size();
        String[] safeCols = new String[colCount];
        int[] widths = new int[colCount];
        boolean[] rightAlign = new boolean[colCount];

        List<String[]> safeRows = new ArrayList<>(rows.size());
        for (int r = 0; r < rows.size(); r++) {
            safeRows.add(new String[colCount]);
        }

        for (int c = 0; c < colCount; c++) {
            safeCols[c] = sanitizeTerminalText(columns.get(c));
            widths[c] = safeCols[c].length();
            boolean sawNumeric = false;
            boolean sawNonNumeric = false;
            for (int r = 0; r < rows.size(); r++) {
                Value v = rows.get(r).get(c);
                String cell = sanitizeTerminalText(v.toDisplayString());
                safeRows.get(r)[c] = cell;
                if (cell.length() > widths[c]) {
                    widths[c] = cell.length();
                }
                if (!v.isNull()) {
                    if (v.type() == DataType.INT || v.type() == DataType.DOUBLE) {
                        sawNumeric = true;
                    } else {
                        sawNonNumeric = true;
                    }
                }
            }
            rightAlign[c] = sawNumeric && !sawNonNumeric;
        }

        StringBuilder sep = new StringBuilder();
        sep.append('+');
        for (int w : widths) {
            sep.append("-".repeat(w + 2)).append('+');
        }
        String border = sep.toString();

        StringBuilder out = new StringBuilder();
        out.append(border).append('\n');
        out.append('|');
        for (int c = 0; c < colCount; c++) {
            out.append(' ').append(padRight(safeCols[c], widths[c])).append(" |");
        }
        out.append('\n').append(border).append('\n');

        for (String[] rowCells : safeRows) {
            out.append('|');
            for (int c = 0; c < colCount; c++) {
                String padded = rightAlign[c]
                        ? padLeft(rowCells[c], widths[c])
                        : padRight(rowCells[c], widths[c]);
                out.append(' ').append(padded).append(" |");
            }
            out.append('\n');
        }
        out.append(border).append('\n');
        out.append('(').append(rows.size()).append(rows.size() == 1 ? " row)" : " rows)");
        return out.toString();
    }

    /**
     * Strips ASCII control characters ({@code < 0x20} and {@code 0x7F}, including ANSI ESC)
     * so untrusted cell values cannot inject terminal escape sequences or break box framing.
     */
    public static String sanitizeTerminalText(String text) {
        if (text == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                sb.append('?');
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String padRight(String s, int width) {
        int pad = width - s.length();
        return pad > 0 ? s + " ".repeat(pad) : s;
    }

    private static String padLeft(String s, int width) {
        int pad = width - s.length();
        return pad > 0 ? " ".repeat(pad) + s : s;
    }

    @Override
    public String toString() {
        return formatTable();
    }
}
