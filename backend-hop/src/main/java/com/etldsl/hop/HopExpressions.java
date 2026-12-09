package com.etldsl.hop;

import com.etldsl.ir.Plan;
import com.etldsl.types.Type;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.pipeline.transforms.janino.JaninoMeta;
import org.apache.hop.pipeline.transforms.janino.JaninoMetaFunction;

/** Emits scalar formulas for Hop's native User Defined Java Expression transform. */
final class HopExpressions {
    private static final String BIG = "java.math.BigDecimal";
    private static final String ROUND = "java.math.RoundingMode.HALF_UP";
    private final List<JaninoMetaFunction> functions = new ArrayList<>();
    private final List<String> columns;

    HopExpressions(List<String> columns) {
        this.columns = columns;
    }

    JaninoMeta metadata() {
        var meta = new JaninoMeta();
        meta.setDefault();
        meta.setFunctions(functions);
        return meta;
    }

    String add(Type type, String formula) {
        var field = new JaninoMetaFunction();
        String name = "__etl_expr_" + functions.size() + "_";
        field.setFieldName(name);
        field.setFormula(formula);
        field.setValueType(valueType(type));
        field.setValueLength(-1);
        field.setValuePrecision(-1);
        functions.add(field);
        return name;
    }

    String expression(Plan.Expr expr) {
        return switch (expr) {
            case Plan.Column column -> HopPipelineBuilder.field(columns.indexOf(column.name()));
            case Plan.Literal literal -> add(literal.type(), literal(literal));
            case Plan.Cast cast -> cast(expression(cast.operand()), cast.operand().type(), cast.type());
            case Plan.Unary unary -> unary(unary, expression(unary.operand()));
            case Plan.Binary binary -> binary(binary, expression(binary.left()), expression(binary.right()));
        };
    }

    String cast(String field, Type from, Type to) {
        if (from == to) return field;
        String calculation = switch (to) {
            case STRING -> from == Type.DECIMAL ? field + ".toPlainString()" : field + ".toString()";
            case INTEGER -> switch (from) {
                case STRING -> "Integer.valueOf(" + field + ".trim()).longValue()";
                case DECIMAL -> "(long) " + field + ".setScale(0, java.math.RoundingMode.DOWN).intValueExact()";
                default -> "(long) Math.toIntExact(" + field + ")";
            };
            case LONG -> switch (from) {
                case STRING -> "Long.valueOf(" + field + ".trim())";
                case DECIMAL -> field + ".setScale(0, java.math.RoundingMode.DOWN).longValueExact()";
                default -> field;
            };
            case DECIMAL -> from == Type.STRING
                    ? "new " + BIG + "(" + field + ".trim())" : BIG + ".valueOf(" + field + ")";
            case BOOLEAN -> field + ".trim().equalsIgnoreCase(\"true\") ? Boolean.TRUE : "
                    + field + ".trim().equalsIgnoreCase(\"false\") ? Boolean.FALSE : Boolean.valueOf("
                    + "Integer.parseInt(\"Invalid text for BOOLEAN\" + " + field + ") != 0)";
        };
        if (from == Type.STRING && to.numeric()) {
            String pattern = to == Type.DECIMAL
                    ? "[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
                    : "[+-]?[0-9]+";
            String fail = to == Type.DECIMAL ? decimalFailure("Invalid text for DECIMAL")
                    : "Long.valueOf(\"Invalid text for " + to + "\")";
            calculation = field + ".trim().matches(" + string(pattern) + ") ? " + calculation + " : " + fail;
        }
        var result = add(to, field + " == null ? null : (" + calculation + ")");
        return to == Type.DECIMAL ? decimal(result) : result;
    }

    String decimal(String field) {
        var rounded = add(Type.DECIMAL, field + " == null ? null : " + field + ".setScale("
                + Type.DECIMAL_SCALE + ", " + ROUND + ")");
        return add(Type.DECIMAL, rounded + " == null || " + rounded + ".precision() <= "
                + Type.DECIMAL_PRECISION + " ? " + rounded + " : " + decimalFailure("DECIMAL overflow"));
    }

    private String decimalFailure(String message) {
        return BIG + ".valueOf(Long.parseLong(" + string(message) + "))";
    }

    String divide(String sum, String count) {
        return decimal(add(Type.DECIMAL, sum + " == null || " + count + " == 0L ? null : "
                + sum + ".divide(" + BIG + ".valueOf(" + count + "), " + Type.DECIMAL_SCALE + ", " + ROUND + ")"));
    }

    private String unary(Plan.Unary unary, String value) {
        return switch (unary.operator()) {
            case "IS NULL" -> add(Type.BOOLEAN, value + " == null");
            case "IS NOT NULL" -> add(Type.BOOLEAN, value + " != null");
            case "NOT" -> add(Type.BOOLEAN, value + " == null ? null : Boolean.valueOf(!" + value + ")");
            case "+" -> value;
            case "-" -> add(unary.type(), value + " == null ? null : "
                    + (unary.type() == Type.DECIMAL ? value + ".negate()" : "Long.valueOf(Math.negateExact(" + value + "))"));
            default -> throw new IllegalStateException(unary.operator());
        };
    }

    private String binary(Plan.Binary binary, String left, String right) {
        String operator = binary.operator();
        if (operator.equals("AND") || operator.equals("OR")) {
            var decisive = operator.equals("AND") ? "Boolean.FALSE" : "Boolean.TRUE";
            var otherwise = operator.equals("AND") ? "Boolean.TRUE" : "Boolean.FALSE";
            return add(Type.BOOLEAN, decisive + ".equals(" + left + ") || " + decisive + ".equals(" + right + ") ? "
                    + decisive + " : (" + isNull(left, right) + " ? null : " + otherwise + ")");
        }
        if (binary.type().numeric()) {
            if (binary.type() == Type.LONG) {
                String method = switch (operator) {
                    case "+" -> "addExact";
                    case "-" -> "subtractExact";
                    case "*" -> "multiplyExact";
                    default -> throw new IllegalStateException(operator);
                };
                return add(Type.LONG, isNull(left, right) + " ? null : Long.valueOf(Math." + method
                        + "(" + left + ", " + right + "))");
            }
            String a = asDecimal(binary.left().type(), left);
            String b = asDecimal(binary.right().type(), right);
            String calculation = switch (operator) {
                case "+" -> a + ".add(" + b + ")";
                case "-" -> a + ".subtract(" + b + ")";
                case "*" -> a + ".multiply(" + b + ")";
                case "/" -> a + ".divide(" + b + ", " + Type.DECIMAL_SCALE + ", " + ROUND + ")";
                default -> throw new IllegalStateException(operator);
            };
            return decimal(add(Type.DECIMAL, isNull(left, right) + " ? null : " + calculation));
        }

        String comparison;
        if (binary.left().type().numeric() && binary.right().type().numeric()) {
            String relation = switch (operator) {
                case "=" -> "==";
                case "<>" -> "!=";
                default -> operator;
            };
            comparison = asDecimal(binary.left().type(), left) + ".compareTo("
                    + asDecimal(binary.right().type(), right) + ") " + relation + " 0";
        } else {
            comparison = (operator.equals("=") ? "" : "!") + left + ".equals(" + right + ")";
        }
        return add(Type.BOOLEAN, isNull(left, right) + " ? null : Boolean.valueOf(" + comparison + ")");
    }

    private String isNull(String left, String right) {
        return left + " == null || " + right + " == null";
    }

    private String asDecimal(Type type, String field) {
        return type == Type.DECIMAL ? field : BIG + ".valueOf(" + field + ")";
    }

    private String literal(Plan.Literal literal) {
        if (literal.value() == null) return "null";
        return switch (literal.type()) {
            case STRING -> string((String) literal.value());
            case BOOLEAN -> literal.value().equals(true) ? "Boolean.TRUE" : "Boolean.FALSE";
            case INTEGER, LONG -> literal.value() + "L";
            case DECIMAL -> "new " + BIG + "(" + string(literal.value().toString()) + ")";
        };
    }

    private String string(String value) {
        // Encode code units so user data cannot alter the generated Java expression or Hop XML.
        return "new String(new char[]{" + value.chars().mapToObj(c -> "(char)" + c)
                .collect(Collectors.joining(",")) + "})";
    }

    static int valueType(Type type) {
        return switch (type) {
            case STRING -> IValueMeta.TYPE_STRING;
            case INTEGER, LONG -> IValueMeta.TYPE_INTEGER;
            case DECIMAL -> IValueMeta.TYPE_BIGNUMBER;
            case BOOLEAN -> IValueMeta.TYPE_BOOLEAN;
        };
    }
}
