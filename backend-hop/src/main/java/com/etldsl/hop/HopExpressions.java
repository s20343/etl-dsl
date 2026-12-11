package com.etldsl.hop;

import com.etldsl.ir.Plan;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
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
    private final String temporaryPrefix;
    private String guard;

    HopExpressions(List<String> columns) {
        this(columns, "__etl_expr_");
    }

    HopExpressions(List<String> columns, String temporaryPrefix) {
        this.columns = columns;
        this.temporaryPrefix = temporaryPrefix;
    }

    JaninoMeta metadata() {
        var meta = new JaninoMeta();
        meta.setDefault();
        meta.setFunctions(functions);
        return meta;
    }

    String add(Type type, String formula) {
        var field = new JaninoMetaFunction();
        String name = temporaryPrefix + functions.size() + "_";
        field.setFieldName(name);
        field.setFormula(guard == null ? formula : "Boolean.TRUE.equals(" + guard + ") ? (" + formula + ") : null");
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
            case Plan.Cast cast -> cast(expression(cast.operand()), cast.operand().type(), cast.type(),
                    cast.conversion() == Plan.Conversion.TRUNCATE, cast.format(), cast.label());
            case Plan.Unary unary -> unary(unary, expression(unary.operand()));
            case Plan.Binary binary -> binary(binary, expression(binary.left()), expression(binary.right()));
            case Plan.Call call -> call(call);
            case Plan.Advanced advanced -> advanced(advanced);
            case Plan.Case conditional -> conditional(conditional);
        };
    }

    private String advanced(Plan.Advanced call) {
        String helper = "com.etldsl.backend.ScalarValues.";
        var arguments = call.arguments().stream().map(this::expression).toList();
        String first = arguments.getFirst();
        String function = string(call.function().name());
        String label = string(call.label());
        Type type = call.type();
        if (call.function().numeric()) {
            if (!type.isDecimal()) {
                return add(type, helper + "integral(" + function + ", " + first + ", " + type.equals(Type.INTEGER) + ", " + label + ")");
            }
            return decimal(add(type, helper + "decimal(" + function + ", " + first + ", " + type.scale() + ")"), type, call.label());
        }
        return switch (call.function()) {
            case SECOND -> add(type, helper + "second(" + first + ")");
            case YEAR, MONTH, DAY, HOUR, MINUTE -> add(type, helper + "extract(" + function + ", " + first + ")");
            case DATE_DIFF, TIMESTAMP_DIFF -> add(type, helper + "difference(" + first + ", " + arguments.get(1) + ", "
                    + string(call.unit().name()) + ", " + (call.function() == Plan.AdvancedFunction.DATE_DIFF) + ")");
            default -> add(type, helper + "shift(" + first + ", " + arguments.get(1) + ", "
                    + string(call.unit().name()) + ", " + type.equals(Type.DATE) + ", "
                    + call.function().name().endsWith("_SUB") + ", " + label + ")");
        };
    }

    private <T> T guarded(String enabled, Supplier<T> calculation) {
        String previous = guard;
        guard = enabled;
        try {
            return calculation.get();
        } finally {
            guard = previous;
        }
    }

    private String conditional(Plan.Case conditional) {
        record Branch(String matches, String value) {}
        var branches = new ArrayList<Branch>();
        String remaining = guard;
        for (var branch : conditional.branches()) {
            String matches = guarded(remaining, () ->
                    add(Type.BOOLEAN, "Boolean.valueOf(Boolean.TRUE.equals(" + expression(branch.condition()) + "))"));
            branches.add(new Branch(matches, guarded(matches, () -> expression(branch.value()))));
            remaining = guarded(remaining, () -> add(Type.BOOLEAN, "Boolean.valueOf(!Boolean.TRUE.equals(" + matches + "))"));
        }
        String result = guarded(remaining, () -> expression(conditional.otherwise()));
        for (var branch : branches.reversed()) {
            result = add(conditional.type(), "Boolean.TRUE.equals(" + branch.matches() + ") ? "
                    + branch.value() + " : " + result);
        }
        return result;
    }

    private String call(Plan.Call call) {
        if (call.function() == Plan.ScalarFunction.COALESCE) return coalesce(call);
        var arguments = call.arguments().stream().map(this::expression).toList();
        String text = arguments.getFirst();
        if (call.function() == Plan.ScalarFunction.REPLACE) {
            String target = arguments.get(1);
            String replacement = arguments.get(2);
            return add(Type.STRING, isNull(text, target) + " || " + replacement
                    + " == null ? null : " + target + ".isEmpty() ? " + text + " : "
                    + text + ".replace((CharSequence) " + target + ", (CharSequence) " + replacement + ")");
        }
        String operation = switch (call.function()) {
            case TRIM -> ".replaceAll(" + string(TypeValues.EDGE_WHITESPACE) + ", \"\")";
            case UPPER -> ".toUpperCase(java.util.Locale.ROOT)";
            case LOWER -> ".toLowerCase(java.util.Locale.ROOT)";
            default -> throw new IllegalStateException("Unexpected string function " + call.function());
        };
        return add(call.type(), text + " == null ? null : " + text + operation);
    }

    private String coalesce(Plan.Call call) {
        var values = new ArrayList<String>();
        String remaining = guard;
        for (var arguments = call.arguments().iterator(); arguments.hasNext();) {
            var argument = arguments.next();
            String value = guarded(remaining, () -> expression(argument));
            values.add(value);
            if (arguments.hasNext()) {
                remaining = guarded(remaining, () -> add(Type.BOOLEAN, "Boolean.valueOf(" + value + " == null)"));
            }
        }
        String result = values.removeLast();
        for (String value : values.reversed()) {
            result = add(call.type(), value + " != null ? " + value + " : " + result);
        }
        return result;
    }

    String csvCell(String field) {
        return add(Type.STRING, field + " == null ? null : \"\\\"\" + "
                + field + ".replace(\"\\\"\", \"\\\"\\\"\") + \"\\\"\"");
    }

    void checkLookup(Plan.Lookup lookup, String count) {
        String missing = lookup.unmatched() == Plan.Unmatched.FAIL
                ? reject("Boolean", lookup.unmatchedError()) : "Boolean.TRUE";
        add(Type.BOOLEAN, count + " == null ? " + missing + " : (" + count + " > 1L ? "
                + reject("Boolean", lookup.duplicateError()) + " : Boolean.TRUE)");
    }

    void checkTie(String count, String message) {
        add(Type.BOOLEAN, count + " > 1L ? " + reject("Boolean", message) + " : Boolean.TRUE");
    }

    void checkRule(Plan.Validate validation, Plan.Check check) {
        String value = expression(check.predicate());
        add(Type.BOOLEAN, "Boolean.TRUE.equals(" + value + ") ? Boolean.TRUE : (" + value + " == null ? "
                + reject("Boolean", validation.failure(check, "CHECK evaluated to NULL.")) + " : "
                + reject("Boolean", validation.failure(check, "CHECK evaluated to FALSE.")) + ")");
    }

    void checkRequired(Plan.Validate validation, Plan.Required rule) {
        String value = expression(rule.column());
        String failNull = reject("Boolean", validation.failure(rule, rule.reason("NULL")));
        String valid = "Boolean.TRUE";
        if (rule.column().type().isString()) {
            String failEmpty = reject("Boolean", validation.failure(rule, rule.reason("empty")));
            String failWhitespace = reject("Boolean", validation.failure(rule, rule.reason("whitespace-only")));
            valid = value + ".isEmpty() ? " + failEmpty + " : (" + value + ".replaceAll("
                    + string(TypeValues.EDGE_WHITESPACE) + ", \"\").isEmpty() ? " + failWhitespace + " : Boolean.TRUE)";
        }
        add(Type.BOOLEAN, value + " == null ? " + failNull + " : (" + valid + ")");
    }

    private List<String> classifyRule(Plan.ValidationRule rule, List<String> diagnostic) {
        String oldReason = diagnostic.get(2);
        String enabled = add(Type.BOOLEAN, "Boolean.valueOf(" + oldReason + " == null)");
        return guarded(enabled, () -> {
            String reason;
            String category;
            if (rule instanceof Plan.Check check) {
                var value = expression(check.predicate());
                reason = add(Type.STRING, "Boolean.TRUE.equals(" + value + ") ? null : " + value + " == null ? "
                        + string(check.explain(check.reason(true))) + " : " + string(check.explain(check.reason(false))));
                category = value + " == null ? \"CHECK_NULL\" : \"CHECK_FALSE\"";
            } else if (rule instanceof Plan.Required required) {
                var value = expression(required.column());
                String nullReason = string(required.explain(required.reason("NULL")));
                String textReason = required.column().type().isString()
                        ? value + ".isEmpty() ? " + string(required.explain(required.reason("empty"))) + " : "
                            + value + ".replaceAll(" + string(TypeValues.EDGE_WHITESPACE) + ", \"\").isEmpty() ? "
                            + string(required.explain(required.reason("whitespace-only"))) + " : null"
                        : "null";
                reason = add(Type.STRING, value + " == null ? " + nullReason + " : " + textReason);
                category = "\"REQUIRED\"";
            } else {
                throw new IllegalStateException("UNIQUE requires sorted rows.");
            }
            return List.of(add(Type.STRING, string(rule.name())), add(Type.STRING, category), reason);
        });
    }

    List<String> firstDiagnostic(Plan.ValidationRule rule, List<String> previous) {
        var current = classifyRule(rule, previous);
        return java.util.stream.IntStream.range(0, current.size()).mapToObj(index -> add(Type.STRING,
                current.getLast() + " == null ? " + previous.get(index) + " : " + current.get(index))).toList();
    }

    String cast(String field, Type from, Type to) {
        return cast(field, from, to, false, null, "CAST from " + from + " to " + to);
    }

    String cast(String field, Type from, Type to, boolean truncate, TextFormat format, String label) {
        if (from.equals(to) || from.equals(Type.INTEGER) && to.equals(Type.LONG)) return field;
        if (to.temporal()) {
            if (from.equals(Type.DATE)) {
                return add(to, field + " == null ? null : " + field + " + " + string(TypeValues.MIDNIGHT));
            }
            if (from.equals(Type.TIMESTAMP)) {
                return evaluate(to, "String", "String", field, (truncate ? "" :
                        "if (!input.endsWith(" + string(TypeValues.MIDNIGHT) + ")) { "
                        + fail(TypeValues.datePrecisionError(label)) + " } ") + "return input.substring(0, 10);");
            }
            return temporal(field, to, (TextFormat.Temporal) format, label);
        }
        if (to.isString()) {
            String value = from.isString() || from.temporal() ? field
                    : add(Type.STRING, field + " == null ? null : " + field
                    + (from.isDecimal() ? ".toPlainString()" : ".toString()"));
            if (format != null) value = format(value, from, format, label);
            return to.length() == 0 ? value : boundedString(value, to.length(), label);
        }
        if (to.equals(Type.BOOLEAN)) {
            return evaluate(to, "Boolean", "String", field, """
                    if (input.trim().equalsIgnoreCase("true")) return Boolean.TRUE;
                    if (input.trim().equalsIgnoreCase("false")) return Boolean.FALSE;
                    """ + fail(label + ": invalid BOOLEAN (expected true or false)"));
        }

        String number = from.isString() ? parseNumber(field, to, (TextFormat.Number) format, label)
                : from.isDecimal() ? field : add(Type.DECIMAL, field + " == null ? null : " + asDecimal(from, field));
        if (to.isDecimal()) return decimal(number, to, label);
        String read = to.equals(Type.INTEGER) ? "(long) whole.intValueExact()" : "whole.longValueExact()";
        String guard = truncate ? "" : "if (input.stripTrailingZeros().scale() > 0) { "
                + fail(TypeValues.integralPrecisionError(to, label)) + " } ";
        return evaluate(to, "Long", BIG, number, guard
                + "try { " + BIG + " whole = input.setScale(0, java.math.RoundingMode.DOWN); return " + read
                + "; } catch (ArithmeticException overflow) { " + fail(label + ": numeric overflow for " + to) + " }");
    }

    private String parseNumber(String field, Type target, TextFormat.Number format, String label) {
        String regex = format != null ? format.regex() : target.isDecimal() ? TypeValues.DECIMAL_TEXT : TypeValues.INTEGRAL_TEXT;
        String invalid = TypeValues.numberError(target, format, label);
        String normalize = format == null ? "" : "text = text.replace(" + string(format.grouping()) + ", \"\")"
                + ".replace(" + string(format.decimal()) + ", \".\"); ";
        return evaluate(Type.DECIMAL, BIG, "String", field, "String text = input.trim(); "
                + "if (!text.matches(" + string(regex) + ")) { " + fail(invalid) + " } " + normalize
                + "try { return new " + BIG + "(text); } catch (NumberFormatException ex) { " + fail(invalid) + " }");
    }

    private String temporal(String field, Type type, TextFormat.Temporal format, String label) {
        boolean date = type.equals(Type.DATE);
        String regex = format != null ? format.regex() : date ? TypeValues.DATE_TEXT : TypeValues.TIMESTAMP_TEXT;
        String input = format != null ? "input, " + formatter(format.pattern(), true)
                : date ? "input" : "input.replace(' ', 'T')";
        String parse = date ? "java.time.LocalDate.parse(" + input + ").toString()"
                : "java.time.LocalDateTime.parse(" + input + ").format(" + formatter(TypeValues.TIMESTAMP_FORMAT, false) + ")";
        String invalid = TypeValues.temporalError(type, format, label);
        return evaluate(type, "String", "String", field, "if (!input.matches(" + string(regex) + ")) { "
                + fail(invalid) + " } try { return " + parse
                + "; } catch (java.time.DateTimeException ex) { " + fail(invalid) + " }");
    }

    private String format(String field, Type type, TextFormat format, String label) {
        if (format instanceof TextFormat.Temporal temporal) {
            var date = type.equals(Type.DATE);
            String checked = date ? field : timestampScale(field, temporal.fractionDigits(), label);
            String parser = date ? "java.time.LocalDate" : "java.time.LocalDateTime";
            return add(Type.STRING, checked + " == null ? null : " + parser + ".parse(" + checked + ").format("
                    + formatter(temporal.pattern(), false) + ")");
        }
        var number = (TextFormat.Number) format;
        return evaluate(Type.STRING, "String", "String", field, "int dot = input.indexOf('.'); "
                + "String whole = dot < 0 ? input : input.substring(0, dot); "
                + "String grouped = whole.replaceAll(" + string(TypeValues.GROUPING_POSITIONS) + ", "
                + string(java.util.regex.Matcher.quoteReplacement(number.grouping())) + "); "
                + "return dot < 0 ? grouped : grouped + " + string(number.decimal()) + " + input.substring(dot + 1);");
    }

    private String formatter(String pattern, boolean strict) {
        return "java.time.format.DateTimeFormatter.ofPattern(" + string(pattern) + ", java.util.Locale.ROOT)"
                + (strict ? ".withResolverStyle(java.time.format.ResolverStyle.STRICT)" : "");
    }

    /** Keeps exported formulas self-contained while reporting domain errors at their field or CAST. */
    private String evaluate(Type type, String returns, String argument, String field, String body) {
        return add(type, "new Object() { public " + returns + " convert(" + argument
                + " input) { if (input == null) return null; " + body + " } }.convert(" + field + ")");
    }

    private String fail(String message) {
        return "throw new IllegalArgumentException(" + string(message) + ");";
    }

    String boundedString(String field, int length, String label) {
        return add(Type.STRING, field + " == null || " + field + ".codePointCount(0, " + field + ".length()) <= "
                + length + " ? " + field + " : " + textFailure(label + ": string truncation would exceed STRING(" + length + ")"));
    }

    String notNull(String field, Type type, String label) {
        String returns = switch (type.kind()) {
            case STRING, DATE, TIMESTAMP -> "String";
            case INTEGER, LONG -> "Long";
            case DECIMAL -> BIG;
            case BOOLEAN -> "Boolean";
        };
        return add(type, field + " != null ? " + field + " : "
                + reject(returns, label + ": NULL cannot be written to a NOT NULL column"));
    }

    String smallInt(String field, String label) {
        return add(Type.INTEGER, field + " == null || (" + field + " >= -32768L && " + field + " <= 32767L) ? "
                + field + " : " + reject("Long", label + ": numeric overflow for PostgreSQL SMALLINT"));
    }

    String timestampScale(String field, int scale, String label) {
        return add(Type.TIMESTAMP, field + " == null || " + field + ".substring(" + (20 + scale)
                + ").matches(\"0*\") ? " + field + " : " + textFailure(label + ": precision loss for TIMESTAMP(" + scale + ")"));
    }

    String decimal(String field, Type type, String label) {
        return decimal(field, type.precision(), type.scale(), label, true);
    }

    String decimal(String field, int precision, int scale, String label, boolean normalize) {
        String target = "DECIMAL(" + precision + "," + scale + ")";
        // Check before setScale so oversized exponents cannot generate enormous intermediate values.
        String prefix = field + " == null || " + field + ".signum() == 0 ? " + field + " : ";
        String check = prefix + "((long) " + field + ".precision() - " + field + ".scale() > "
                + ((long) precision - scale) + "L ? " + decimalFailure(label + ": numeric overflow for " + target)
                + " : (" + field + ".stripTrailingZeros().scale() > (" + scale + ") ? "
                + decimalFailure(label + ": precision loss for " + target) + " : " + field + "))";
        var checked = add(Type.DECIMAL, check);
        return normalize ? add(Type.DECIMAL, checked + " == null ? null : (" + checked
                + ".signum() == 0 ? java.math.BigDecimal.ZERO : " + checked
                + ").setScale(" + scale + ", java.math.RoundingMode.UNNECESSARY)") : checked;
    }

    private String decimalFailure(String message) {
        return reject(BIG, message);
    }

    private String textFailure(String message) {
        return reject("String", message);
    }

    private String reject(String returns, String message) {
        return "new Object() { public " + returns + " reject() { " + fail(message) + " } }.reject()";
    }

    String divide(String sum, String count, Type type, String label) {
        return decimal(add(Type.DECIMAL, sum + " == null || " + count + " == 0L ? null : "
                + sum + ".divide(" + BIG + ".valueOf(" + count + "), " + type.scale() + ", " + ROUND + ")"),
                type, label);
    }

    private String unary(Plan.Unary unary, String value) {
        return switch (unary.operator()) {
            case "IS NULL" -> add(Type.BOOLEAN, value + " == null");
            case "IS NOT NULL" -> add(Type.BOOLEAN, value + " != null");
            case "NOT" -> add(Type.BOOLEAN, value + " == null ? null : Boolean.valueOf(!" + value + ")");
            case "+" -> value;
            case "-" -> add(unary.type(), value + " == null ? null : "
                    + (unary.type().isDecimal() ? value + ".negate()" : "Long.valueOf(Math.negateExact(" + value + "))"));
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
            if (binary.type().equals(Type.LONG)) {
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
                case "/" -> a + ".divide(" + b + ", " + binary.type().scale() + ", " + ROUND + ")";
                default -> throw new IllegalStateException(operator);
            };
            return decimal(add(binary.type(), isNull(left, right) + " ? null : " + calculation),
                    binary.type(), "Arithmetic '" + operator + "'");
        }

        String comparison;
        if (binary.left().type().numeric() && binary.right().type().numeric() || binary.left().type().temporal()) {
            String relation = switch (operator) {
                case "=" -> "==";
                case "<>" -> "!=";
                default -> operator;
            };
            String a = binary.left().type().temporal() ? left : asDecimal(binary.left().type(), left);
            String b = binary.right().type().temporal() ? right : asDecimal(binary.right().type(), right);
            comparison = a + ".compareTo(" + b + ") " + relation + " 0";
        } else {
            comparison = (operator.equals("=") ? "" : "!") + left + ".equals(" + right + ")";
        }
        return add(Type.BOOLEAN, isNull(left, right) + " ? null : Boolean.valueOf(" + comparison + ")");
    }

    private String isNull(String left, String right) {
        return left + " == null || " + right + " == null";
    }

    private String asDecimal(Type type, String field) {
        return type.isDecimal() ? field : BIG + ".valueOf(" + field + ")";
    }

    private String literal(Plan.Literal literal) {
        if (literal.value() == null) return "null";
        return switch (literal.type().kind()) {
            case STRING, DATE, TIMESTAMP -> string((String) literal.value());
            case BOOLEAN -> literal.value().equals(true) ? "Boolean.TRUE" : "Boolean.FALSE";
            case INTEGER, LONG -> literal.value() + "L";
            case DECIMAL -> "new " + BIG + "(" + string(literal.value().toString()) + ")";
        };
    }

    static String string(String value) {
        // Encode code units so user data cannot alter the generated Java expression or Hop XML.
        return "new String(new char[]{" + value.chars().mapToObj(c -> "(char)" + c)
                .collect(Collectors.joining(",")) + "})";
    }

    static int valueType(Type type) {
        return switch (type.kind()) {
            // Canonical date/time strings sort chronologically in Hop and avoid JVM timezone coercion.
            case STRING, DATE, TIMESTAMP -> IValueMeta.TYPE_STRING;
            case INTEGER, LONG -> IValueMeta.TYPE_INTEGER;
            case DECIMAL -> IValueMeta.TYPE_BIGNUMBER;
            case BOOLEAN -> IValueMeta.TYPE_BOOLEAN;
        };
    }
}
