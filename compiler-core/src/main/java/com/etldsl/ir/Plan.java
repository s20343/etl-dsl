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

    public sealed interface Dataset permits Source, Filter, Projection, Distinct, Join, Group {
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
    public record Projection(String name, Schema schema, String input, List<Selection> selections, Position position)
            implements Dataset {
        public Projection { selections = List.copyOf(selections); }
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Distinct(String name, Schema schema, String input, Position position) implements Dataset {
        @Override public List<String> inputs() { return List.of(input); }
    }
    public record Join(String name, Schema schema, String left, String right, List<JoinKey> keys, Position position)
            implements Dataset {
        public Join { keys = List.copyOf(keys); }
        @Override public List<String> inputs() { return List.of(left, right); }
    }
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
    public enum Function { SUM, COUNT, AVG }
    /** A null column means COUNT(*). */
    public record Aggregate(Function function, String column, String alias, Type type) {}

    public sealed interface Expr permits Column, Literal, Binary, Unary, Cast {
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
}
