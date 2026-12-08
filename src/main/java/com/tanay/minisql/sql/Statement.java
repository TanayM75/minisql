package com.tanay.minisql.sql;

import com.tanay.minisql.model.ColumnDef;

import java.util.List;
import java.util.Objects;

/**
 * Sealed AST representation of SQL statements supported by MiniSQL.
 */
public sealed interface Statement
        permits Statement.CreateTable,
                Statement.DropTable,
                Statement.CreateIndex,
                Statement.ShowTables,
                Statement.Describe,
                Statement.Insert,
                Statement.Select,
                Statement.Update,
                Statement.Delete,
                Statement.Begin,
                Statement.Commit,
                Statement.Rollback,
                Statement.Explain {

    enum JoinType {
        INNER,
        LEFT
    }

    record SelectItem(Expr expr, String alias, boolean wildcard, String tableWildcard) {
        public static SelectItem allColumns() {
            return new SelectItem(null, null, true, null);
        }

        public static SelectItem tableColumns(String tableAlias) {
            return new SelectItem(null, null, true, Objects.requireNonNull(tableAlias));
        }

        public static SelectItem ofExpr(Expr expr, String alias) {
            return new SelectItem(Objects.requireNonNull(expr), alias, false, null);
        }
    }

    record TableRef(String tableName, String alias) {
        public TableRef {
            Objects.requireNonNull(tableName, "tableName must not be null");
        }

        public String effectiveAlias() {
            return alias != null ? alias : tableName;
        }
    }

    record JoinClause(JoinType joinType, TableRef table, Expr onCondition) {
        public JoinClause {
            Objects.requireNonNull(joinType, "joinType must not be null");
            Objects.requireNonNull(table, "table must not be null");
            Objects.requireNonNull(onCondition, "onCondition must not be null");
        }
    }

    record OrderByItem(Expr expr, boolean ascending) {
        public OrderByItem {
            Objects.requireNonNull(expr, "expr must not be null");
        }
    }

    record Assignment(String columnName, Expr value) {
        public Assignment {
            Objects.requireNonNull(columnName, "columnName must not be null");
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    record CreateTable(String tableName, boolean ifNotExists, List<ColumnDef> columns) implements Statement {
        public CreateTable {
            Objects.requireNonNull(tableName, "tableName must not be null");
            columns = List.copyOf(columns);
        }
    }

    record DropTable(String tableName, boolean ifExists) implements Statement {
        public DropTable {
            Objects.requireNonNull(tableName, "tableName must not be null");
        }
    }

    record CreateIndex(
            String indexName,
            boolean ifNotExists,
            boolean unique,
            String tableName,
            String columnName) implements Statement {
        public CreateIndex {
            Objects.requireNonNull(indexName, "indexName must not be null");
            Objects.requireNonNull(tableName, "tableName must not be null");
            Objects.requireNonNull(columnName, "columnName must not be null");
        }
    }

    record ShowTables() implements Statement {
    }

    record Describe(String tableName) implements Statement {
        public Describe {
            Objects.requireNonNull(tableName, "tableName must not be null");
        }
    }

    record Insert(String tableName, List<String> columns, List<List<Expr>> rows) implements Statement {
        public Insert {
            Objects.requireNonNull(tableName, "tableName must not be null");
            columns = (columns == null) ? List.of() : List.copyOf(columns);
            List<List<Expr>> copy = new java.util.ArrayList<>(rows.size());
            for (List<Expr> r : rows) {
                copy.add(List.copyOf(r));
            }
            rows = List.copyOf(copy);
        }
    }

    record Select(
            boolean distinct,
            List<SelectItem> items,
            TableRef from,
            List<JoinClause> joins,
            Expr where,
            List<Expr> groupBy,
            Expr having,
            List<OrderByItem> orderBy,
            Integer limit,
            Integer offset) implements Statement {
        public Select {
            items = List.copyOf(items);
            joins = (joins == null) ? List.of() : List.copyOf(joins);
            groupBy = (groupBy == null) ? List.of() : List.copyOf(groupBy);
            orderBy = (orderBy == null) ? List.of() : List.copyOf(orderBy);
        }
    }

    record Update(String tableName, List<Assignment> assignments, Expr where) implements Statement {
        public Update {
            Objects.requireNonNull(tableName, "tableName must not be null");
            assignments = List.copyOf(assignments);
        }
    }

    record Delete(String tableName, Expr where) implements Statement {
        public Delete {
            Objects.requireNonNull(tableName, "tableName must not be null");
        }
    }

    record Begin() implements Statement {
    }

    record Commit() implements Statement {
    }

    record Rollback() implements Statement {
    }

    record Explain(Statement inner) implements Statement {
        public Explain {
            Objects.requireNonNull(inner, "inner statement must not be null");
        }
    }
}
