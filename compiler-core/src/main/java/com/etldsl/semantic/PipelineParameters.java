package com.etldsl.semantic;

import com.etldsl.ast.Ast;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.diagnostics.Position;
import com.etldsl.ir.Plan;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;
import java.util.LinkedHashMap;
import java.util.Map;

final class PipelineParameters {
    private PipelineParameters() {}

    static Map<String, Plan.Literal> bind(Ast.Program program, Map<String, String> overrides) {
        var declarations = new LinkedHashMap<String, Ast.Parameter>();
        for (var parameter : program.parameters()) {
            if (declarations.putIfAbsent(parameter.name(), parameter) != null) {
                throw error(parameter.position(), "Duplicate parameter '" + parameter.name() + "'.");
            }
        }
        for (var name : overrides.keySet()) {
            if (!declarations.containsKey(name)) {
                throw new CompilationException("Configuration", null, "Unknown parameter '" + name + "'.",
                        "Check the parameter name in --param or --param-null.");
            }
        }
        var values = new LinkedHashMap<String, Plan.Literal>();
        declarations.forEach((name, parameter) -> {
            var fallback = defaultValue(parameter);
            if (!overrides.containsKey(name) && fallback == null) {
                throw error(parameter.position(), "Missing required parameter '" + name + "'. Use --param " + name + "=VALUE.");
            }
            values.put(name, overrides.containsKey(name) ? convert(parameter, overrides.get(name), parameter.position()) : fallback);
        });
        return Map.copyOf(values);
    }

    private static Plan.Literal defaultValue(Ast.Parameter parameter) {
        var literal = parameter.defaultValue();
        if (literal == null) return null;
        if (literal.kind() != Ast.LiteralKind.NULL) {
            boolean compatible = switch (parameter.type().kind()) {
                case STRING -> literal.kind() == Ast.LiteralKind.STRING;
                case BOOLEAN -> literal.kind() == Ast.LiteralKind.BOOLEAN;
                case INTEGER, LONG, DECIMAL -> literal.kind() == Ast.LiteralKind.NUMBER;
                case DATE -> literal.kind() == Ast.LiteralKind.DATE || literal.kind() == Ast.LiteralKind.STRING;
                case TIMESTAMP -> literal.kind() == Ast.LiteralKind.TIMESTAMP || literal.kind() == Ast.LiteralKind.STRING;
            };
            if (!compatible) throw error(literal.position(), "Default for parameter '" + parameter.name()
                    + "' must be a " + parameter.type() + " literal.");
        }
        return convert(parameter, literal.value(), literal.position());
    }

    private static Plan.Literal convert(Ast.Parameter parameter, String text, Position position) {
        var type = parameter.type();
        String label = "Parameter '" + parameter.name() + "'";
        if (text == null) return new Plan.Literal(null, type);
        try {
            Object value = switch (type.kind()) {
                case STRING -> type.length() == 0 ? text : TypeValues.boundedString(text, type.length(), label);
                case BOOLEAN -> TypeValues.parseBoolean(text, label);
                case DATE -> TypeValues.date(text, label);
                case TIMESTAMP -> TypeValues.timestamp(text, label);
                case INTEGER -> TypeValues.integral(TypeValues.parseNumber(text, type, null, label), type, false, label).intValue();
                case LONG -> TypeValues.integral(TypeValues.parseNumber(text, type, null, label), type, false, label);
                case DECIMAL -> TypeValues.exactDecimal(TypeValues.parseNumber(text, type, null, label),
                        type.precision(), type.scale(), label);
            };
            return new Plan.Literal(value, type);
        } catch (IllegalArgumentException invalid) {
            throw error(position, invalid.getMessage());
        }
    }

    private static CompilationException error(Position position, String detail) {
        return new CompilationException("Semantic", position, detail);
    }
}
