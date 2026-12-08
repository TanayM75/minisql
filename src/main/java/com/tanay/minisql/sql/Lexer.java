package com.tanay.minisql.sql;

import com.tanay.minisql.sql.Token.TokenType;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * SQL lexer with strict input length and token count bounds to prevent DoS.
 */
public final class Lexer {

    public static final int MAX_SQL_LENGTH = 64 * 1024; // 64 KiB
    public static final int MAX_TOKENS = 4096;
    private static final int MAX_SNIPPET_LENGTH = 64;

    private static final Map<String, TokenType> KEYWORDS = Map.ofEntries(
            Map.entry("SELECT", TokenType.SELECT),
            Map.entry("DISTINCT", TokenType.DISTINCT),
            Map.entry("FROM", TokenType.FROM),
            Map.entry("WHERE", TokenType.WHERE),
            Map.entry("AS", TokenType.AS),
            Map.entry("JOIN", TokenType.JOIN),
            Map.entry("INNER", TokenType.INNER),
            Map.entry("LEFT", TokenType.LEFT),
            Map.entry("OUTER", TokenType.OUTER),
            Map.entry("ON", TokenType.ON),
            Map.entry("GROUP", TokenType.GROUP),
            Map.entry("BY", TokenType.BY),
            Map.entry("HAVING", TokenType.HAVING),
            Map.entry("ORDER", TokenType.ORDER),
            Map.entry("ASC", TokenType.ASC),
            Map.entry("DESC", TokenType.DESC),
            Map.entry("LIMIT", TokenType.LIMIT),
            Map.entry("OFFSET", TokenType.OFFSET),
            Map.entry("INSERT", TokenType.INSERT),
            Map.entry("INTO", TokenType.INTO),
            Map.entry("VALUES", TokenType.VALUES),
            Map.entry("UPDATE", TokenType.UPDATE),
            Map.entry("SET", TokenType.SET),
            Map.entry("DELETE", TokenType.DELETE),
            Map.entry("CREATE", TokenType.CREATE),
            Map.entry("DROP", TokenType.DROP),
            Map.entry("TABLE", TokenType.TABLE),
            Map.entry("TABLES", TokenType.TABLES),
            Map.entry("INDEX", TokenType.INDEX),
            Map.entry("IF", TokenType.IF),
            Map.entry("EXISTS", TokenType.EXISTS),
            Map.entry("SHOW", TokenType.SHOW),
            Map.entry("DESCRIBE", TokenType.DESCRIBE),
            Map.entry("PRIMARY", TokenType.PRIMARY),
            Map.entry("KEY", TokenType.KEY),
            Map.entry("NOT", TokenType.NOT),
            Map.entry("NULL", TokenType.NULL),
            Map.entry("UNIQUE", TokenType.UNIQUE),
            Map.entry("AND", TokenType.AND),
            Map.entry("OR", TokenType.OR),
            Map.entry("IS", TokenType.IS),
            Map.entry("LIKE", TokenType.LIKE),
            Map.entry("IN", TokenType.IN),
            Map.entry("TRUE", TokenType.TRUE),
            Map.entry("FALSE", TokenType.FALSE),
            Map.entry("BEGIN", TokenType.BEGIN),
            Map.entry("COMMIT", TokenType.COMMIT),
            Map.entry("ROLLBACK", TokenType.ROLLBACK),
            Map.entry("TRANSACTION", TokenType.TRANSACTION),
            Map.entry("EXPLAIN", TokenType.EXPLAIN),
            Map.entry("INT", TokenType.INT_TYPE),
            Map.entry("INTEGER", TokenType.INT_TYPE),
            Map.entry("BIGINT", TokenType.INT_TYPE),
            Map.entry("DOUBLE", TokenType.DOUBLE_TYPE),
            Map.entry("FLOAT", TokenType.DOUBLE_TYPE),
            Map.entry("REAL", TokenType.DOUBLE_TYPE),
            Map.entry("TEXT", TokenType.TEXT_TYPE),
            Map.entry("VARCHAR", TokenType.TEXT_TYPE),
            Map.entry("STRING", TokenType.TEXT_TYPE),
            Map.entry("BOOLEAN", TokenType.BOOLEAN_TYPE),
            Map.entry("BOOL", TokenType.BOOLEAN_TYPE),
            Map.entry("COUNT", TokenType.COUNT),
            Map.entry("SUM", TokenType.SUM),
            Map.entry("AVG", TokenType.AVG),
            Map.entry("MIN", TokenType.MIN),
            Map.entry("MAX", TokenType.MAX));

    private final String input;
    private final int maxTokens;
    private int pos;

    public Lexer(String input) {
        this(input, MAX_SQL_LENGTH, MAX_TOKENS);
    }

    public Lexer(String input, int maxSqlLength, int maxTokens) {
        Objects.requireNonNull(input, "SQL input must not be null");
        if (input.length() > maxSqlLength) {
            throw new SqlSyntaxException(
                    "SQL statement length (" + input.length() + ") exceeds maximum of " + maxSqlLength);
        }
        this.input = input;
        this.maxTokens = maxTokens;
        this.pos = 0;
    }

    public List<Token> tokenize() {
        List<Token> tokens = new ArrayList<>();
        int len = input.length();

        while (pos < len) {
            skipWhitespaceAndComments();
            if (pos >= len) {
                break;
            }
            if (tokens.size() >= maxTokens) {
                throw new SqlSyntaxException("SQL statement exceeds maximum token count of " + maxTokens);
            }

            int start = pos;
            char c = input.charAt(pos);

            switch (c) {
                case '(' -> { pos++; tokens.add(new Token(TokenType.LPAREN, "(", start)); }
                case ')' -> { pos++; tokens.add(new Token(TokenType.RPAREN, ")", start)); }
                case ',' -> { pos++; tokens.add(new Token(TokenType.COMMA, ",", start)); }
                case '.' -> { pos++; tokens.add(new Token(TokenType.DOT, ".", start)); }
                case ';' -> { pos++; tokens.add(new Token(TokenType.SEMICOLON, ";", start)); }
                case '+' -> { pos++; tokens.add(new Token(TokenType.PLUS, "+", start)); }
                case '-' -> { pos++; tokens.add(new Token(TokenType.MINUS, "-", start)); }
                case '*' -> { pos++; tokens.add(new Token(TokenType.STAR, "*", start)); }
                case '/' -> { pos++; tokens.add(new Token(TokenType.SLASH, "/", start)); }
                case '%' -> { pos++; tokens.add(new Token(TokenType.PERCENT, "%", start)); }
                case '=' -> { pos++; tokens.add(new Token(TokenType.EQ, "=", start)); }
                case '!' -> {
                    if (pos + 1 < len && input.charAt(pos + 1) == '=') {
                        pos += 2;
                        tokens.add(new Token(TokenType.NEQ, "!=", start));
                    } else {
                        throw new SqlSyntaxException("Unexpected character '!' at position " + start);
                    }
                }
                case '<' -> {
                    if (pos + 1 < len && input.charAt(pos + 1) == '=') {
                        pos += 2;
                        tokens.add(new Token(TokenType.LTE, "<=", start));
                    } else if (pos + 1 < len && input.charAt(pos + 1) == '>') {
                        pos += 2;
                        tokens.add(new Token(TokenType.NEQ, "<>", start));
                    } else {
                        pos++;
                        tokens.add(new Token(TokenType.LT, "<", start));
                    }
                }
                case '>' -> {
                    if (pos + 1 < len && input.charAt(pos + 1) == '=') {
                        pos += 2;
                        tokens.add(new Token(TokenType.GTE, ">=", start));
                    } else {
                        pos++;
                        tokens.add(new Token(TokenType.GT, ">", start));
                    }
                }
                case '\'' -> tokens.add(readStringLiteral());
                case '"' -> tokens.add(readQuotedIdentifier());
                default -> {
                    if (c >= '0' && c <= '9') {
                        tokens.add(readNumber());
                    } else if (isIdentStart(c)) {
                        tokens.add(readWord());
                    } else {
                        throw new SqlSyntaxException(
                                "Unexpected character '" + sanitizeChar(c) + "' at position " + start);
                    }
                }
            }
        }

        tokens.add(new Token(TokenType.EOF, "", len));
        return tokens;
    }

    private void skipWhitespaceAndComments() {
        int len = input.length();
        while (pos < len) {
            char c = input.charAt(pos);
            if (Character.isWhitespace(c)) {
                pos++;
            } else if (c == '-' && pos + 1 < len && input.charAt(pos + 1) == '-') {
                pos += 2;
                while (pos < len && input.charAt(pos) != '\n') {
                    pos++;
                }
            } else if (c == '/' && pos + 1 < len && input.charAt(pos + 1) == '*') {
                int commentStart = pos;
                pos += 2;
                boolean closed = false;
                while (pos + 1 < len) {
                    if (input.charAt(pos) == '*' && input.charAt(pos + 1) == '/') {
                        pos += 2;
                        closed = true;
                        break;
                    }
                    pos++;
                }
                if (!closed) {
                    throw new SqlSyntaxException("Unterminated block comment at position " + commentStart);
                }
            } else {
                break;
            }
        }
    }

    private Token readStringLiteral() {
        int start = pos++;
        StringBuilder sb = new StringBuilder();
        int len = input.length();
        while (pos < len) {
            char c = input.charAt(pos++);
            if (c == '\'') {
                if (pos < len && input.charAt(pos) == '\'') {
                    sb.append('\'');
                    pos++;
                } else {
                    return new Token(TokenType.STRING_LITERAL, sb.toString(), start);
                }
            } else {
                sb.append(c);
            }
        }
        throw new SqlSyntaxException("Unterminated string literal at position " + start);
    }

    private Token readQuotedIdentifier() {
        int start = pos++;
        StringBuilder sb = new StringBuilder();
        int len = input.length();
        while (pos < len) {
            char c = input.charAt(pos++);
            if (c == '"') {
                if (pos < len && input.charAt(pos) == '"') {
                    sb.append('"');
                    pos++;
                } else {
                    if (sb.isEmpty()) {
                        throw new SqlSyntaxException("Empty quoted identifier at position " + start);
                    }
                    return new Token(TokenType.IDENT, sb.toString(), start);
                }
            } else {
                sb.append(c);
            }
        }
        throw new SqlSyntaxException("Unterminated quoted identifier at position " + start);
    }

    private Token readNumber() {
        int start = pos;
        int len = input.length();
        while (pos < len && input.charAt(pos) >= '0' && input.charAt(pos) <= '9') {
            pos++;
        }
        boolean isDouble = false;
        if (pos < len && input.charAt(pos) == '.') {
            if (pos + 1 < len && input.charAt(pos + 1) >= '0' && input.charAt(pos + 1) <= '9') {
                isDouble = true;
                pos++;
                while (pos < len && input.charAt(pos) >= '0' && input.charAt(pos) <= '9') {
                    pos++;
                }
            }
        }
        String text = input.substring(start, pos);
        return new Token(isDouble ? TokenType.DOUBLE_LITERAL : TokenType.INT_LITERAL, text, start);
    }

    private Token readWord() {
        int start = pos;
        int len = input.length();
        while (pos < len && isIdentPart(input.charAt(pos))) {
            pos++;
        }
        String word = input.substring(start, pos);
        TokenType kw = KEYWORDS.get(word.toUpperCase(Locale.ROOT));
        return new Token(kw != null ? kw : TokenType.IDENT, word, start);
    }

    private static boolean isIdentStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return isIdentStart(c) || (c >= '0' && c <= '9');
    }

    private static String sanitizeChar(char c) {
        return (c >= 0x20 && c < 0x7F) ? String.valueOf(c) : ("0x" + Integer.toHexString(c));
    }

    public static String truncateSnippet(String raw) {
        if (raw == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(Math.min(raw.length(), MAX_SNIPPET_LENGTH + 3));
        int limit = Math.min(raw.length(), MAX_SNIPPET_LENGTH);
        for (int i = 0; i < limit; i++) {
            char c = raw.charAt(i);
            sb.append((c >= 0x20 && c < 0x7F) ? c : '?');
        }
        if (raw.length() > MAX_SNIPPET_LENGTH) {
            sb.append("...");
        }
        return sb.toString();
    }

    public static final class SqlSyntaxException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public SqlSyntaxException(String message) {
            super(message);
        }
    }
}
