package com.tanay.minisql.sql;

import com.tanay.minisql.model.ColumnDef;
import com.tanay.minisql.model.DataType;
import com.tanay.minisql.model.Value;
import com.tanay.minisql.sql.Lexer.SqlSyntaxException;
import com.tanay.minisql.sql.Token.TokenType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Recursive-descent SQL parser with a strict expression nesting depth cap ({@link #MAX_PARSE_DEPTH}).
 */
public final class SqlParser {

    public static final int MAX_PARSE_DEPTH = 64;
    public static final int MAX_EXPR_NODES = 256;
    public static final int MAX_JOIN_TABLES = 16;
    public static final int MAX_IN_LIST_ITEMS = 256;

    private final List<Token> tokens;
    private final int maxDepth;
    private int pos;
    private int depth;
    private int exprNodes;

    public SqlParser(List<Token> tokens) {
        this(tokens, MAX_PARSE_DEPTH);
    }

    public SqlParser(List<Token> tokens, int maxDepth) {
        this.tokens = Objects.requireNonNull(tokens, "tokens must not be null");
        this.maxDepth = maxDepth;
        this.pos = 0;
        this.depth = 0;
    }

    public static Statement parse(String sql) {
        List<Statement> stmts = parseAll(sql);
        if (stmts.isEmpty()) {
            throw new SqlSyntaxException("Empty SQL statement");
        }
        if (stmts.size() > 1) {
            throw new SqlSyntaxException("Expected a single SQL statement, got " + stmts.size());
        }
        return stmts.get(0);
    }

    public static List<Statement> parseAll(String sql) {
        List<Token> tokens = new Lexer(sql).tokenize();
        return new SqlParser(tokens).parseStatements();
    }

    public List<Statement> parseStatements() {
        List<Statement> statements = new ArrayList<>();
        while (!check(TokenType.EOF)) {
            if (match(TokenType.SEMICOLON)) {
                continue;
            }
            statements.add(parseStatement());
            if (!check(TokenType.EOF)) {
                expect(TokenType.SEMICOLON, "Expected ';' between statements");
            }
        }
        return statements;
    }

    private Statement parseStatement() {
        exprNodes = 0;
        Token t = peek();
        return switch (t.type()) {
            case CREATE -> parseCreate();
            case DROP -> parseDrop();
            case SHOW -> parseShow();
            case DESCRIBE, DESC -> parseDescribe();
            case INSERT -> parseInsert();
            case SELECT -> parseSelect();
            case UPDATE -> parseUpdate();
            case DELETE -> parseDelete();
            case BEGIN -> parseBegin();
            case COMMIT -> parseCommit();
            case ROLLBACK -> parseRollback();
            case EXPLAIN -> parseExplain();
            default -> throw syntaxError("Unexpected token '" + Lexer.truncateSnippet(t.text()) + "'", t);
        };
    }

    // ==================== DDL ====================

    private Statement parseCreate() {
        expect(TokenType.CREATE, "Expected CREATE");
        if (match(TokenType.TABLE)) {
            boolean ifNotExists = false;
            if (match(TokenType.IF)) {
                expect(TokenType.NOT, "Expected NOT after IF");
                expect(TokenType.EXISTS, "Expected EXISTS after IF NOT");
                ifNotExists = true;
            }
            String tableName = expectIdentifier("table name");
            expect(TokenType.LPAREN, "Expected '(' after table name");
            List<ColumnDef> columns = new ArrayList<>();
            do {
                columns.add(parseColumnDef());
            } while (match(TokenType.COMMA));
            expect(TokenType.RPAREN, "Expected ')' after column definitions");
            return new Statement.CreateTable(tableName, ifNotExists, columns);
        }

        boolean unique = match(TokenType.UNIQUE);
        if (match(TokenType.INDEX)) {
            boolean ifNotExists = false;
            if (match(TokenType.IF)) {
                expect(TokenType.NOT, "Expected NOT after IF");
                expect(TokenType.EXISTS, "Expected EXISTS after IF NOT");
                ifNotExists = true;
            }
            String indexName = expectIdentifier("index name");
            expect(TokenType.ON, "Expected ON after index name");
            String tableName = expectIdentifier("table name");
            expect(TokenType.LPAREN, "Expected '(' before indexed column");
            String columnName = expectIdentifier("column name");
            expect(TokenType.RPAREN, "Expected ')' after indexed column");
            return new Statement.CreateIndex(indexName, ifNotExists, unique, tableName, columnName);
        }

        throw syntaxError("Expected TABLE or INDEX after CREATE", peek());
    }

    private ColumnDef parseColumnDef() {
        String colName = expectIdentifier("column name");
        DataType type = parseDataType();

        boolean primaryKey = false;
        boolean notNull = false;
        boolean unique = false;

        while (true) {
            if (match(TokenType.PRIMARY)) {
                expect(TokenType.KEY, "Expected KEY after PRIMARY");
                primaryKey = true;
            } else if (match(TokenType.NOT)) {
                expect(TokenType.NULL, "Expected NULL after NOT");
                notNull = true;
            } else if (match(TokenType.UNIQUE)) {
                unique = true;
            } else if (match(TokenType.NULL)) {
                // Explicit nullable column
            } else {
                break;
            }
        }
        return new ColumnDef(colName, type, primaryKey, notNull, unique);
    }

    private DataType parseDataType() {
        Token t = advance();
        return switch (t.type()) {
            case INT_TYPE -> DataType.INT;
            case DOUBLE_TYPE -> DataType.DOUBLE;
            case TEXT_TYPE -> {
                // Allow optional VARCHAR(n) length syntax.
                if (match(TokenType.LPAREN)) {
                    expect(TokenType.INT_LITERAL, "Expected integer length inside VARCHAR(...)");
                    expect(TokenType.RPAREN, "Expected ')' after VARCHAR length");
                }
                yield DataType.TEXT;
            }
            case BOOLEAN_TYPE -> DataType.BOOLEAN;
            default -> throw syntaxError(
                    "Expected column type (INT, DOUBLE, TEXT, BOOLEAN), got '" + Lexer.truncateSnippet(t.text()) + "'",
                    t);
        };
    }

    private Statement parseDrop() {
        expect(TokenType.DROP, "Expected DROP");
        expect(TokenType.TABLE, "Expected TABLE after DROP");
        boolean ifExists = false;
        if (match(TokenType.IF)) {
            expect(TokenType.EXISTS, "Expected EXISTS after IF");
            ifExists = true;
        }
        String tableName = expectIdentifier("table name");
        return new Statement.DropTable(tableName, ifExists);
    }

    private Statement parseShow() {
        expect(TokenType.SHOW, "Expected SHOW");
        expect(TokenType.TABLES, "Expected TABLES after SHOW");
        return new Statement.ShowTables();
    }

    private Statement parseDescribe() {
        advance(); // DESCRIBE or DESC
        String tableName = expectIdentifier("table name");
        return new Statement.Describe(tableName);
    }

    // ==================== DML ====================

    private Statement parseInsert() {
        expect(TokenType.INSERT, "Expected INSERT");
        expect(TokenType.INTO, "Expected INTO after INSERT");
        String tableName = expectIdentifier("table name");

        List<String> columns = new ArrayList<>();
        if (match(TokenType.LPAREN)) {
            do {
                columns.add(expectIdentifier("column name"));
            } while (match(TokenType.COMMA));
            expect(TokenType.RPAREN, "Expected ')' after column list");
        }

        expect(TokenType.VALUES, "Expected VALUES");
        List<List<Expr>> rows = new ArrayList<>();
        do {
            expect(TokenType.LPAREN, "Expected '(' for VALUES row");
            List<Expr> rowExprs = new ArrayList<>();
            do {
                rowExprs.add(parseExpr());
            } while (match(TokenType.COMMA));
            expect(TokenType.RPAREN, "Expected ')' after VALUES row");
            rows.add(rowExprs);
        } while (match(TokenType.COMMA));

        return new Statement.Insert(tableName, columns, rows);
    }

    private Statement.Select parseSelect() {
        expect(TokenType.SELECT, "Expected SELECT");
        boolean distinct = match(TokenType.DISTINCT);

        List<Statement.SelectItem> items = new ArrayList<>();
        do {
            if (match(TokenType.STAR)) {
                items.add(Statement.SelectItem.allColumns());
            } else if (check(TokenType.IDENT) && checkNext(TokenType.DOT) && checkAt(2, TokenType.STAR)) {
                String qualifier = advance().text();
                advance(); // '.'
                advance(); // '*'
                items.add(Statement.SelectItem.tableColumns(qualifier));
            } else {
                Expr expr = parseExpr();
                String alias = null;
                if (match(TokenType.AS)) {
                    alias = expectIdentifier("column alias");
                } else if (check(TokenType.IDENT)) {
                    alias = advance().text();
                }
                items.add(Statement.SelectItem.ofExpr(expr, alias));
            }
        } while (match(TokenType.COMMA));

        Statement.TableRef from = null;
        List<Statement.JoinClause> joins = new ArrayList<>();
        if (match(TokenType.FROM)) {
            from = parseTableRef();
            while (true) {
                Statement.JoinType joinType;
                if (match(TokenType.INNER)) {
                    expect(TokenType.JOIN, "Expected JOIN after INNER");
                    joinType = Statement.JoinType.INNER;
                } else if (match(TokenType.LEFT)) {
                    match(TokenType.OUTER);
                    expect(TokenType.JOIN, "Expected JOIN after LEFT");
                    joinType = Statement.JoinType.LEFT;
                } else if (match(TokenType.JOIN)) {
                    joinType = Statement.JoinType.INNER;
                } else {
                    break;
                }
                Statement.TableRef joinTable = parseTableRef();
                expect(TokenType.ON, "Expected ON clause for JOIN");
                Expr onCond = parseExpr();
                if (joins.size() >= MAX_JOIN_TABLES) {
                    throw syntaxError("JOIN count exceeds maximum of " + MAX_JOIN_TABLES, peek());
                }
                joins.add(new Statement.JoinClause(joinType, joinTable, onCond));
            }
        }

        Expr where = null;
        if (match(TokenType.WHERE)) {
            where = parseExpr();
        }

        List<Expr> groupBy = new ArrayList<>();
        if (match(TokenType.GROUP)) {
            expect(TokenType.BY, "Expected BY after GROUP");
            do {
                groupBy.add(parseExpr());
            } while (match(TokenType.COMMA));
        }

        Expr having = null;
        if (match(TokenType.HAVING)) {
            having = parseExpr();
        }

        List<Statement.OrderByItem> orderBy = new ArrayList<>();
        if (match(TokenType.ORDER)) {
            expect(TokenType.BY, "Expected BY after ORDER");
            do {
                Expr expr = parseExpr();
                boolean asc = true;
                if (match(TokenType.ASC)) {
                    asc = true;
                } else if (match(TokenType.DESC)) {
                    asc = false;
                }
                orderBy.add(new Statement.OrderByItem(expr, asc));
            } while (match(TokenType.COMMA));
        }

        Integer limit = null;
        if (match(TokenType.LIMIT)) {
            limit = parseNonNegativeInt("LIMIT");
        }

        Integer offset = null;
        if (match(TokenType.OFFSET)) {
            offset = parseNonNegativeInt("OFFSET");
        }

        return new Statement.Select(distinct, items, from, joins, where, groupBy, having, orderBy, limit, offset);
    }

    private Statement.TableRef parseTableRef() {
        String tableName = expectIdentifier("table name");
        String alias = null;
        if (match(TokenType.AS)) {
            alias = expectIdentifier("table alias");
        } else if (check(TokenType.IDENT)) {
            alias = advance().text();
        }
        return new Statement.TableRef(tableName, alias);
    }

    private Statement parseUpdate() {
        expect(TokenType.UPDATE, "Expected UPDATE");
        String tableName = expectIdentifier("table name");
        expect(TokenType.SET, "Expected SET after table name");

        List<Statement.Assignment> assignments = new ArrayList<>();
        do {
            String colName = expectIdentifier("column name");
            expect(TokenType.EQ, "Expected '=' in SET assignment");
            Expr val = parseExpr();
            assignments.add(new Statement.Assignment(colName, val));
        } while (match(TokenType.COMMA));

        Expr where = null;
        if (match(TokenType.WHERE)) {
            where = parseExpr();
        }
        return new Statement.Update(tableName, assignments, where);
    }

    private Statement parseDelete() {
        expect(TokenType.DELETE, "Expected DELETE");
        expect(TokenType.FROM, "Expected FROM after DELETE");
        String tableName = expectIdentifier("table name");
        Expr where = null;
        if (match(TokenType.WHERE)) {
            where = parseExpr();
        }
        return new Statement.Delete(tableName, where);
    }

    // ==================== Transactions & EXPLAIN ====================

    private Statement parseBegin() {
        expect(TokenType.BEGIN, "Expected BEGIN");
        match(TokenType.TRANSACTION);
        return new Statement.Begin();
    }

    private Statement parseCommit() {
        expect(TokenType.COMMIT, "Expected COMMIT");
        match(TokenType.TRANSACTION);
        return new Statement.Commit();
    }

    private Statement parseRollback() {
        expect(TokenType.ROLLBACK, "Expected ROLLBACK");
        match(TokenType.TRANSACTION);
        return new Statement.Rollback();
    }

    private Statement parseExplain() {
        enterDepth();
        try {
            expect(TokenType.EXPLAIN, "Expected EXPLAIN");
            if (check(TokenType.EXPLAIN)) {
                throw syntaxError("Nested EXPLAIN is not supported", peek());
            }
            Statement inner = parseStatement();
            return new Statement.Explain(inner);
        } finally {
            depth--;
        }
    }

    // ==================== Expressions (Recursive Descent with Depth Cap) ====================

    private Expr parseExpr() {
        enterDepth();
        try {
            return parseOr();
        } finally {
            depth--;
        }
    }

    private Expr parseOr() {
        Expr left = parseAnd();
        while (match(TokenType.OR)) {
            Expr right = parseAnd();
            countExprNode();
            left = new Expr.BinaryOp(left, Expr.BinaryOperator.OR, right);
        }
        return left;
    }

    private Expr parseAnd() {
        Expr left = parseNot();
        while (match(TokenType.AND)) {
            Expr right = parseNot();
            countExprNode();
            left = new Expr.BinaryOp(left, Expr.BinaryOperator.AND, right);
        }
        return left;
    }

    private Expr parseNot() {
        if (match(TokenType.NOT)) {
            enterDepth();
            try {
                countExprNode();
                return new Expr.UnaryOp(Expr.UnaryOperator.NOT, parseNot());
            } finally {
                depth--;
            }
        }
        return parseComparison();
    }

    private Expr parseComparison() {
        Expr left = parseAdditive();

        if (match(TokenType.IS)) {
            boolean negated = match(TokenType.NOT);
            expect(TokenType.NULL, "Expected NULL after IS [NOT]");
            countExprNode();
            return new Expr.IsNull(left, negated);
        }

        if (match(TokenType.NOT)) {
            if (match(TokenType.LIKE)) {
                countExprNode();
                return new Expr.Like(left, parseAdditive(), true);
            }
            if (match(TokenType.IN)) {
                countExprNode();
                return new Expr.InList(left, parseInList(), true);
            }
            throw syntaxError("Expected LIKE or IN after NOT", peek());
        }

        if (match(TokenType.LIKE)) {
            countExprNode();
            return new Expr.Like(left, parseAdditive(), false);
        }

        if (match(TokenType.IN)) {
            countExprNode();
            return new Expr.InList(left, parseInList(), false);
        }

        Expr.BinaryOperator op = switch (peek().type()) {
            case EQ -> Expr.BinaryOperator.EQ;
            case NEQ -> Expr.BinaryOperator.NEQ;
            case LT -> Expr.BinaryOperator.LT;
            case LTE -> Expr.BinaryOperator.LTE;
            case GT -> Expr.BinaryOperator.GT;
            case GTE -> Expr.BinaryOperator.GTE;
            default -> null;
        };
        if (op != null) {
            advance();
            Expr right = parseAdditive();
            countExprNode();
            return new Expr.BinaryOp(left, op, right);
        }
        return left;
    }

    private List<Expr> parseInList() {
        expect(TokenType.LPAREN, "Expected '(' after IN");
        List<Expr> items = new ArrayList<>();
        do {
            if (items.size() >= MAX_IN_LIST_ITEMS) {
                throw syntaxError("IN list exceeds maximum of " + MAX_IN_LIST_ITEMS + " items", peek());
            }
            items.add(parseExpr());
        } while (match(TokenType.COMMA));
        expect(TokenType.RPAREN, "Expected ')' after IN list");
        return items;
    }

    private Expr parseAdditive() {
        Expr left = parseMultiplicative();
        while (check(TokenType.PLUS) || check(TokenType.MINUS)) {
            TokenType opTok = advance().type();
            Expr right = parseMultiplicative();
            Expr.BinaryOperator op = (opTok == TokenType.PLUS)
                    ? Expr.BinaryOperator.ADD
                    : Expr.BinaryOperator.SUB;
            countExprNode();
            left = new Expr.BinaryOp(left, op, right);
        }
        return left;
    }

    private Expr parseMultiplicative() {
        Expr left = parseUnary();
        while (check(TokenType.STAR) || check(TokenType.SLASH) || check(TokenType.PERCENT)) {
            TokenType opTok = advance().type();
            Expr right = parseUnary();
            Expr.BinaryOperator op = switch (opTok) {
                case STAR -> Expr.BinaryOperator.MUL;
                case SLASH -> Expr.BinaryOperator.DIV;
                case PERCENT -> Expr.BinaryOperator.MOD;
                default -> throw new IllegalStateException();
            };
            countExprNode();
            left = new Expr.BinaryOp(left, op, right);
        }
        return left;
    }

    private Expr parseUnary() {
        if (match(TokenType.MINUS)) {
            enterDepth();
            try {
                Expr operand = parseUnary();
                if (operand instanceof Expr.Literal lit) {
                    if (lit.value().type() == DataType.INT) {
                        return new Expr.Literal(Value.ofInt(Math.negateExact(lit.value().asInt())));
                    }
                    if (lit.value().type() == DataType.DOUBLE) {
                        return new Expr.Literal(Value.ofDouble(-lit.value().asDouble()));
                    }
                }
                countExprNode();
                return new Expr.UnaryOp(Expr.UnaryOperator.NEG, operand);
            } catch (ArithmeticException e) {
                throw syntaxError("Integer literal out of range", peek());
            } finally {
                depth--;
            }
        }
        if (match(TokenType.PLUS)) {
            enterDepth();
            try {
                return parseUnary();
            } finally {
                depth--;
            }
        }
        return parsePrimary();
    }

    private Expr parsePrimary() {
        countExprNode();
        Token t = peek();
        return switch (t.type()) {
            case INT_LITERAL -> {
                advance();
                try {
                    yield new Expr.Literal(Value.ofInt(Long.parseLong(t.text())));
                } catch (NumberFormatException e) {
                    throw syntaxError("Integer literal out of range: " + Lexer.truncateSnippet(t.text()), t);
                }
            }
            case DOUBLE_LITERAL -> {
                advance();
                try {
                    yield new Expr.Literal(Value.ofDouble(Double.parseDouble(t.text())));
                } catch (NumberFormatException e) {
                    throw syntaxError("Invalid double literal: " + Lexer.truncateSnippet(t.text()), t);
                }
            }
            case STRING_LITERAL -> {
                advance();
                yield new Expr.Literal(Value.ofText(t.text()));
            }
            case TRUE -> {
                advance();
                yield new Expr.Literal(Value.ofBoolean(true));
            }
            case FALSE -> {
                advance();
                yield new Expr.Literal(Value.ofBoolean(false));
            }
            case NULL -> {
                advance();
                yield new Expr.Literal(Value.ofNull());
            }
            case COUNT, SUM, AVG, MIN, MAX -> parseAggregate();
            case LPAREN -> {
                advance();
                Expr inner = parseExpr();
                expect(TokenType.RPAREN, "Expected ')'");
                yield inner;
            }
            case IDENT -> {
                advance();
                if (match(TokenType.DOT)) {
                    String col = expectIdentifier("column name after '.'");
                    yield new Expr.ColumnRef(t.text(), col);
                }
                yield new Expr.ColumnRef(null, t.text());
            }
            default -> throw syntaxError(
                    "Unexpected token in expression: '" + Lexer.truncateSnippet(t.text()) + "'", t);
        };
    }

    private Expr parseAggregate() {
        Token fnTok = advance();
        Expr.AggregateFunc func = switch (fnTok.type()) {
            case COUNT -> Expr.AggregateFunc.COUNT;
            case SUM -> Expr.AggregateFunc.SUM;
            case AVG -> Expr.AggregateFunc.AVG;
            case MIN -> Expr.AggregateFunc.MIN;
            case MAX -> Expr.AggregateFunc.MAX;
            default -> throw new IllegalStateException();
        };
        expect(TokenType.LPAREN, "Expected '(' after " + func);
        if (func == Expr.AggregateFunc.COUNT && match(TokenType.STAR)) {
            expect(TokenType.RPAREN, "Expected ')' after COUNT(*)");
            return new Expr.Aggregate(func, null, true, false);
        }
        boolean distinct = match(TokenType.DISTINCT);
        Expr arg = parseExpr();
        expect(TokenType.RPAREN, "Expected ')' after aggregate argument");
        return new Expr.Aggregate(func, arg, false, distinct);
    }

    // ==================== Parser Helpers ====================

    private int parseNonNegativeInt(String clause) {
        Token t = expect(TokenType.INT_LITERAL, "Expected non-negative integer after " + clause);
        try {
            int val = Integer.parseInt(t.text());
            if (val < 0) {
                throw syntaxError(clause + " must be non-negative", t);
            }
            return val;
        } catch (NumberFormatException e) {
            throw syntaxError(clause + " integer out of range", t);
        }
    }

    private String expectIdentifier(String expectedWhat) {
        Token t = peek();
        if (t.type() == TokenType.IDENT) {
            return advance().text();
        }
        throw syntaxError("Expected " + expectedWhat + ", got '" + Lexer.truncateSnippet(t.text()) + "'", t);
    }

    private void enterDepth() {
        if (++depth > maxDepth) {
            throw new SqlSyntaxException("SQL expression nesting exceeds maximum depth of " + maxDepth);
        }
    }

    private void countExprNode() {
        if (++exprNodes > MAX_EXPR_NODES) {
            throw new SqlSyntaxException(
                    "SQL expression complexity exceeds maximum of " + MAX_EXPR_NODES + " nodes");
        }
    }

    private Token peek() {
        return tokens.get(pos);
    }

    private boolean check(TokenType type) {
        return peek().type() == type;
    }

    private boolean checkNext(TokenType type) {
        return pos + 1 < tokens.size() && tokens.get(pos + 1).type() == type;
    }

    private boolean checkAt(int offset, TokenType type) {
        return pos + offset < tokens.size() && tokens.get(pos + offset).type() == type;
    }

    private Token advance() {
        Token t = tokens.get(pos);
        if (pos + 1 < tokens.size()) {
            pos++;
        }
        return t;
    }

    private boolean match(TokenType type) {
        if (check(type)) {
            advance();
            return true;
        }
        return false;
    }

    private Token expect(TokenType type, String message) {
        if (check(type)) {
            return advance();
        }
        throw syntaxError(message + " (got '" + Lexer.truncateSnippet(peek().text()) + "')", peek());
    }

    private static SqlSyntaxException syntaxError(String message, Token token) {
        return new SqlSyntaxException(message + " at position " + token.position());
    }
}
