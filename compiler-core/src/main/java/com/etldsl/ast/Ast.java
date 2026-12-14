package com.etldsl.ast;

import com.etldsl.diagnostics.Position;
import com.etldsl.types.Type;
import java.util.List;

public final class Ast {
    private Ast() {}

    public enum Format { CSV, JSON, POSTGRESQL }
    public enum Function { SUM, COUNT, AVG, MIN, MAX }
    public enum LiteralKind { NUMBER, STRING, BOOLEAN, DATE, TIMESTAMP, NULL }

    public record Program(String name, List<Parameter> parameters, List<Connection> connections, List<Statement> statements) {}
    public record Parameter(String name, Type type, Literal defaultValue, Position position) {}
    public record Connection(String name, List<ConnectionProperty> properties, Position position) {}
    public record ConnectionProperty(String name, String environment, Position position) {}
    public sealed interface Statement permits Source, Transform, Output {
        Position position();
    }
    public record Endpoint(Format format, Expr location, List<CsvOption> csvOptions, String connection,
                           boolean query, boolean directory, Position position) {}
    public record CsvOption(String name, List<String> arguments, Position position) {}
    public record FormatClause(String text, Position position) {}
    public record Field(String name, Type type, FormatClause format, Position position) {}
    public record ErrorPolicy(String action, String rejected, String limit, boolean percent, Position position) {}
    public record Source(String name, Endpoint endpoint, boolean infer, List<Field> fields, ErrorPolicy errors, Position position)
            implements Statement {}
    public record Transform(String name, Operation operation, Position position) implements Statement {}
    public record Output(String dataset, Endpoint endpoint, List<Renaming> mapping, String mode, List<String> keys,
                         boolean createIfMissing, String batchSize, Position position)
            implements Statement {}

    public sealed interface Operation permits Filter, Validate, Select, MapColumns, Rename, Distinct, Deduplicate, Union,
            Sort, Limit, Join, Lookup, Group, Quality, Profile {}
    public record Filter(String input, Expr predicate) implements Operation {}
    public record Validate(String input, List<ValidationRule> rules, ErrorPolicy errors) implements Operation {}
    public record Quality(String input, String breakdown) implements Operation {}
    public record Profile(String input, List<Column> columns) implements Operation {}
    public sealed interface ValidationRule permits Check, Required, Unique {
        String name();
        String message();
        Position position();
    }
    public record Check(String name, Expr predicate, String message, Position position) implements ValidationRule {}
    public record Required(String name, Column column, String message, Position position) implements ValidationRule {}
    public record Unique(String name, List<Column> keys, String message, Position position) implements ValidationRule {}
    public record Select(String input, List<Projection> columns, ErrorPolicy errors) implements Operation {}
    public record MapColumns(String input, List<Projection> columns, ErrorPolicy errors) implements Operation {}
    public record Rename(String input, List<Renaming> columns) implements Operation {}
    public record Distinct(String input) implements Operation {}
    public record Deduplicate(String input, List<Column> keys, List<Ordering> order) implements Operation {}
    public record Union(String left, String right, boolean all) implements Operation {}
    public record Sort(String input, List<Ordering> order) implements Operation {}
    public record Limit(String input, String count, Position position) implements Operation {}
    public record Ordering(Column column, boolean descending) {}
    public record Join(String left, String right, Expr on, boolean leftOuter) implements Operation {}
    public record Lookup(String input, String reference, List<Renaming> keys, List<Renaming> columns,
                         List<LookupPolicy> policies) implements Operation {}
    public sealed interface LookupPolicy permits Unmatched, Duplicate {
        Position position();
    }
    public record Unmatched(String action, Position position) implements LookupPolicy {}
    public record Duplicate(String orderBy, boolean descending, Position position) implements LookupPolicy {}
    public record Group(String input, List<Column> keys, List<Aggregate> aggregates) implements Operation {}
    public record Renaming(String column, String alias, Position position) {}
    public record Projection(Expr expr, String alias, Position position) {}
    public record Aggregate(Function function, Column column, String alias, Position position) {}

    public sealed interface Expr permits Column, Literal, ParameterRef, Binary, Unary, Cast, Call, Case {
        Position position();
    }
    public record Column(String qualifier, String name, Position position) implements Expr {}
    public record Literal(LiteralKind kind, String value, Position position) implements Expr {}
    public record ParameterRef(String name, Position position) implements Expr {}
    public record Binary(String operator, Expr left, Expr right, Position position) implements Expr {}
    public record Unary(String operator, Expr operand, Position position) implements Expr {}
    public record Cast(Expr operand, Type type, FormatClause format, boolean truncate, Position position) implements Expr {}
    public record Call(String function, List<Expr> arguments, Position position) implements Expr {}
    public record Case(List<When> branches, Expr otherwise, Position position) implements Expr {}
    public record When(Expr condition, Expr value) {}
}
