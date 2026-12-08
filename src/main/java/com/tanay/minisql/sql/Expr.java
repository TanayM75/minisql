package com.tanay.minisql.sql;

import com.tanay.minisql.model.Value;

import java.util.List;
import java.util.Objects;

/**
 * Sealed AST representation of SQL expressions.
 */
public sealed interface Expr
        permits Expr.Literal,
                Expr.ColumnRef,
                Expr.BinaryOp,
                Expr.UnaryOp,
                Expr.IsNull,
                Expr.Like,
                Expr.InList,
                Expr.Aggregate {

    enum BinaryOperator {
        AND, OR,
        EQ, NEQ, LT, LTE, GT, GTE,
        ADD, SUB, MUL, DIV, MOD
    }

    enum UnaryOperator {
        NOT, NEG
    }

    enum AggregateFunc {
        COUNT, SUM, AVG, MIN, MAX
    }

    record Literal(Value value) implements Expr {
        public Literal {
            Objects.requireNonNull(value, "Literal value must not be null");
        }
    }

    record ColumnRef(String tableQualifier, String columnName) implements Expr {
        public ColumnRef {
            Objects.requireNonNull(columnName, "columnName must not be null");
        }

        public String displayName() {
            return tableQualifier != null ? tableQualifier + "." + columnName : columnName;
        }
    }

    record BinaryOp(Expr left, BinaryOperator op, Expr right) implements Expr {
        public BinaryOp {
            Objects.requireNonNull(left, "left must not be null");
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(right, "right must not be null");
        }
    }

    record UnaryOp(UnaryOperator op, Expr operand) implements Expr {
        public UnaryOp {
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(operand, "operand must not be null");
        }
    }

    record IsNull(Expr operand, boolean negated) implements Expr {
        public IsNull {
            Objects.requireNonNull(operand, "operand must not be null");
        }
    }

    record Like(Expr operand, Expr pattern, boolean negated) implements Expr {
        public Like {
            Objects.requireNonNull(operand, "operand must not be null");
            Objects.requireNonNull(pattern, "pattern must not be null");
        }
    }

    record InList(Expr operand, List<Expr> items, boolean negated) implements Expr {
        public InList {
            Objects.requireNonNull(operand, "operand must not be null");
            Objects.requireNonNull(items, "items must not be null");
            items = List.copyOf(items);
        }
    }

    record Aggregate(AggregateFunc func, Expr argument, boolean star, boolean distinct) implements Expr {
        public Aggregate {
            Objects.requireNonNull(func, "func must not be null");
            if (!star && argument == null) {
                throw new IllegalArgumentException("Non-star aggregate requires an argument expression");
            }
        }

        public String displayName() {
            String inner = star ? "*" : (distinct ? "DISTINCT " + exprLabel(argument) : exprLabel(argument));
            return func.name() + "(" + inner + ")";
        }

        private static String exprLabel(Expr e) {
            if (e instanceof ColumnRef cr) {
                return cr.displayName();
            }
            if (e instanceof Literal lit) {
                return lit.value().toDisplayString();
            }
            return e.toString();
        }
    }
}
