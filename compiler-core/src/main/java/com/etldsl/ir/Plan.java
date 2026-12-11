package com.etldsl.ir;

import com.etldsl.diagnostics.Position;
import com.etldsl.types.Schema;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import java.util.List;
import java.util.Map;

/** A topologically ordered, typed plan. Column references are resolved within each input. */
public record Plan(String name, List<Dataset> datasets, List<Output> outputs) {
    public Plan {
        datasets = List.copyOf(datasets);
        outputs = List.copyOf(outputs);
    }

    public enum Format { CSV, POSTGRESQL }
    public record Endpoint(Format format, String location) {}
    public record Output(String dataset, Schema schema, Endpoint endpoint, Position position) {}

    public sealed interface Dataset permits Source, Filter, Validate, Projection, Distinct, Deduplicate, Union,
            Sort, Limit, Join, Lookup, Group {
        String name();
        Schema schema();
        Position position();
        List<String> inputs();
    }
    public record Source(String name, Schema schema, Endpoint endpoint, Map<String, TextFormat> formats,
                         Position position) implements Dataset {
        public Source { formats = Map.copyOf(formats); }
        @Override public List<String> inputs() { return List.of(); }
    }
    public record Filter(String name, Schema schema, String input, Expr predicate, Position position)
            implements Dataset {
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Validate(String name, Schema schema, String input, List<ValidationRule> rules, Position position)
            implements Dataset {
        public Validate { rules = List.copyOf(rules); }
        @Override public List<String> inputs() { return List.of(input); }

        public String failure(ValidationRule rule, String reason) {
            return "VALIDATE '" + name + "' on dataset '" + input + "', rule '" + rule.name() + "': " + reason
                    + (rule.message() == null ? "" : " " + rule.message());
        }
    }
    public sealed interface ValidationRule permits Check, Required, Unique {
        String name();
        String message();
    }
    public record Check(String name, Expr predicate, String message) implements ValidationRule {}
    public record Required(String name, Column column, String message) implements ValidationRule {
        public String reason(String status) {
            return "Required field '" + column.name() + "' is " + status + ".";
        }
    }
    public record Unique(String name, List<String> keys, String message) implements ValidationRule {
        public Unique { keys = List.copyOf(keys); }
        public String reason() { return "Duplicate key for columns " + keys + "."; }
    }
    public record Projection(String name, Schema schema, String input, List<Selection> selections, Position position)
            implements Dataset {
        public Projection { selections = List.copyOf(selections); }
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Distinct(String name, Schema schema, String input, Position position) implements Dataset {
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Deduplicate(String name, Schema schema, String input, List<String> keys, List<OrderKey> order,
                              Position position) implements Dataset {
        public Deduplicate {
            keys = List.copyOf(keys);
            order = List.copyOf(order);
        }
        @Override public List<String> inputs() { return List.of(input); }
        public String tieError() {
            return "DEDUPLICATE '" + name + "': distinct rows share the winning order for keys " + keys
                    + ". Add a tie-breaking ORDER BY column.";
        }
    }
    public record Union(String name, Schema schema, String left, String right, boolean all, Position position)
            implements Dataset {
        @Override public List<String> inputs() { return List.of(left, right); }
    }
    /** Ordered keys default to ascending with NULL values last in both directions. */
    public record OrderKey(String column, boolean descending) {}
    public record Sort(String name, Schema schema, String input, List<OrderKey> order, Position position) implements Dataset {
        public Sort { order = List.copyOf(order); }
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Limit(String name, Schema schema, String input, int count, Position position) implements Dataset {
        @Override public List<String> inputs() { return List.of(input); }
    }
    public enum JoinKind { INNER, LEFT }
    public record Join(String name, Schema schema, String left, String right, List<JoinKey> keys, JoinKind kind,
                       Position position)
            implements Dataset {
        public Join { keys = List.copyOf(keys); }
        @Override public List<String> inputs() { return List.of(left, right); }
    }
    public record Lookup(String name, Schema schema, String input, String reference, List<JoinKey> keys,
                         List<LookupColumn> columns, Unmatched unmatched, LookupOrder order, Position position)
            implements Dataset {
        public Lookup {
            keys = List.copyOf(keys);
            columns = List.copyOf(columns);
        }
        @Override public List<String> inputs() { return List.of(input, reference); }

        public String unmatchedError() {
            return "LOOKUP '" + name + "': no match in '" + reference + "' for source keys " + sourceKeys() + ".";
        }

        public String duplicateError() {
            String reason = order == null ? "multiple matching reference rows"
                    : "multiple reference rows tied for FIRST BY '" + order.column() + "'";
            return "LOOKUP '" + name + "': " + reason + " in '" + reference + "' for source keys " + sourceKeys() + ".";
        }

        private List<String> sourceKeys() {
            return keys.stream().map(JoinKey::left).toList();
        }
    }
    public enum Unmatched { KEEP, DROP, FAIL }
    public record LookupColumn(String column, String alias) {}
    /** A null order in Lookup means duplicate matches fail. FIRST BY puts null order values last. */
    public record LookupOrder(String column, boolean descending) {}
    public record Group(String name, Schema schema, String input, List<String> keys,
                        List<Aggregate> aggregates, Position position) implements Dataset {
        public Group {
            keys = List.copyOf(keys);
            aggregates = List.copyOf(aggregates);
        }
        @Override public List<String> inputs() { return List.of(input); }
    }

    public record Selection(String name, Expr expression) {}
    public record JoinKey(String left, String right, Type type) {}
    public enum Function { SUM, COUNT, AVG, MIN, MAX }
    /** A null column means COUNT(*). */
    public record Aggregate(Function function, String column, String alias, Type type) {}

    public sealed interface Expr permits Column, Literal, Binary, Unary, Cast, Call, Advanced, Case {
        Type type();
    }
    public record Column(String name, Type type) implements Expr {}
    public record Literal(Object value, Type type) implements Expr {}
    public record Binary(String operator, Expr left, Expr right, Type type) implements Expr {}
    public record Unary(String operator, Expr operand, Type type) implements Expr {}
    public enum Conversion { IMPLICIT, EXACT, TRUNCATE }
    public record Cast(Expr operand, Type type, Conversion conversion, TextFormat format, Position position) implements Expr {
        public String label() {
            return "CAST from " + operand.type() + " to " + type + " at " + position;
        }
    }

    public enum ScalarFunction { COALESCE, TRIM, UPPER, LOWER, REPLACE }
    public record Call(ScalarFunction function, List<Expr> arguments, Type type) implements Expr {
        public Call { arguments = List.copyOf(arguments); }
    }

    public enum AdvancedFunction {
        ABS, ROUND, FLOOR, CEIL, YEAR, MONTH, DAY, HOUR, MINUTE, SECOND,
        DATE_ADD, DATE_SUB, DATE_DIFF, TIMESTAMP_ADD, TIMESTAMP_SUB, TIMESTAMP_DIFF;

        public boolean numeric() {
            return switch (this) {
                case ABS, ROUND, FLOOR, CEIL -> true;
                default -> false;
            };
        }
    }
    public enum TimeUnit { DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND }
    public record Advanced(AdvancedFunction function, List<Expr> arguments, Type type, TimeUnit unit, Position position)
            implements Expr {
        public Advanced { arguments = List.copyOf(arguments); }
        public String label() { return function + " at " + position; }
    }

    public record Case(List<When> branches, Expr otherwise, Type type) implements Expr {
        public Case { branches = List.copyOf(branches); }
    }
    public record When(Expr condition, Expr value) {}
}
