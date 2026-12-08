package com.tanay.minisql.sql;

import java.util.Objects;

/**
 * Lexical token produced by {@link Lexer}.
 */
public record Token(TokenType type, String text, int position) {

    public enum TokenType {
        // Keywords
        SELECT, DISTINCT, FROM, WHERE, AS,
        JOIN, INNER, LEFT, OUTER, ON,
        GROUP, BY, HAVING, ORDER, ASC, DESC, LIMIT, OFFSET,
        INSERT, INTO, VALUES,
        UPDATE, SET, DELETE,
        CREATE, DROP, TABLE, TABLES, INDEX, IF, EXISTS, SHOW, DESCRIBE,
        PRIMARY, KEY, NOT, NULL, UNIQUE,
        AND, OR, IS, LIKE, IN,
        TRUE, FALSE,
        BEGIN, COMMIT, ROLLBACK, TRANSACTION,
        EXPLAIN,
        // Types
        INT_TYPE, DOUBLE_TYPE, TEXT_TYPE, BOOLEAN_TYPE,
        // Aggregates
        COUNT, SUM, AVG, MIN, MAX,
        // Identifiers & Literals
        IDENT, INT_LITERAL, DOUBLE_LITERAL, STRING_LITERAL,
        // Operators & Punctuation
        EQ, NEQ, LT, LTE, GT, GTE,
        PLUS, MINUS, STAR, SLASH, PERCENT,
        LPAREN, RPAREN, COMMA, DOT, SEMICOLON,
        EOF
    }

    public Token {
        Objects.requireNonNull(type, "TokenType must not be null");
        Objects.requireNonNull(text, "Token text must not be null");
    }
}
