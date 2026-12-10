package com.etldsl.types;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Value rules for the framework-independent type system. */
public final class TypeValues {
    public static final String DECIMAL_TEXT = "[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?";
    public static final String DATE_TEXT = "(?!0000)[0-9]{4}-[0-9]{2}-[0-9]{2}";
    public static final String TIMESTAMP_TEXT = DATE_TEXT + "[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]{1,6})?";
    public static final String TIMESTAMP_FORMAT = "uuuu-MM-dd'T'HH:mm:ss.SSSSSS";
    public static final String INTEGRAL_TEXT = "[+-]?[0-9]+";
    public static final String GROUPING_POSITIONS = "(?<=[0-9])(?=(?:[0-9]{3})+$)";
    public static final String MIDNIGHT = "T00:00:00.000000";
    public static final String EDGE_WHITESPACE = "(?U)\\A\\s+|\\s+\\z";
    private static final Pattern DECIMAL_PATTERN = Pattern.compile(DECIMAL_TEXT);
    private static final Pattern DATE_PATTERN = Pattern.compile(DATE_TEXT);
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile(TIMESTAMP_TEXT);
    private static final DateTimeFormatter TIMESTAMP_OUTPUT = DateTimeFormatter.ofPattern(TIMESTAMP_FORMAT, Locale.ROOT);

    private TypeValues() {}

    public static String date(String text, String label) {
        return date(text, null, label);
    }

    public static String date(String text, TextFormat.Temporal format, String label) {
        if (text == null) return null;
        try {
            if (format != null && text.matches(format.regex())) return LocalDate.parse(text, format.formatter()).toString();
            if (format == null && DATE_PATTERN.matcher(text).matches()) return LocalDate.parse(text).toString();
        } catch (DateTimeParseException invalid) {
            // Report the same diagnostic for an invalid calendar date or format.
        }
        throw new IllegalArgumentException(temporalError(Type.DATE, format, label));
    }

    public static String timestamp(String text, String label) {
        return timestamp(text, null, label);
    }

    public static String timestamp(String text, TextFormat.Temporal format, String label) {
        if (text == null) return null;
        try {
            if (format != null && text.matches(format.regex())) {
                return LocalDateTime.parse(text, format.formatter()).format(TIMESTAMP_OUTPUT);
            }
            if (format == null && TIMESTAMP_PATTERN.matcher(text).matches()) {
                return LocalDateTime.parse(text.replace(' ', 'T')).format(TIMESTAMP_OUTPUT);
            }
        } catch (DateTimeParseException invalid) {
            // Report the same diagnostic for an invalid calendar date, time or format.
        }
        throw new IllegalArgumentException(temporalError(Type.TIMESTAMP, format, label));
    }

    public static String temporalError(Type type, TextFormat.Temporal format, String label) {
        String expected = type.equals(Type.DATE) ? "YYYY-MM-DD, year 0001–9999"
                : "local ISO date and time, at most six fractional digits";
        if (format != null) expected = "FORMAT '" + format.spec() + "'";
        return label + ": invalid " + type + " (expected " + expected + ")";
    }

    public static BigDecimal parseNumber(String text, Type target, TextFormat.Number format, String label) {
        if (text == null) return null;
        var trimmed = text.trim();
        try {
            if (format != null) {
                if (!trimmed.matches(format.regex())) throw new NumberFormatException();
                trimmed = trimmed.replace(format.grouping(), "").replace(format.decimal(), ".");
            } else if (target.isDecimal() ? !DECIMAL_PATTERN.matcher(trimmed).matches() : !trimmed.matches(INTEGRAL_TEXT)) {
                throw new NumberFormatException();
            }
            return new BigDecimal(trimmed);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(numberError(target, format, label), invalid);
        }
    }

    public static String numberError(Type target, TextFormat.Number format, String label) {
        return label + ": Invalid text for " + target.kind()
                + (format == null ? "" : " (expected FORMAT '" + format.spec() + "')");
    }

    public static Long integral(BigDecimal value, Type target, boolean truncate, String label) {
        if (value == null) return null;
        if (!truncate && value.stripTrailingZeros().scale() > 0) {
            throw new ArithmeticException(integralPrecisionError(target, label));
        }
        try {
            var whole = value.setScale(0, RoundingMode.DOWN);
            return target.equals(Type.INTEGER) ? (long) whole.intValueExact() : whole.longValueExact();
        } catch (ArithmeticException overflow) {
            throw new ArithmeticException(label + ": numeric overflow for " + target);
        }
    }

    public static String integralPrecisionError(Type target, String label) {
        return label + ": precision loss for " + target + ". Use TRUNCATE to discard the fractional part.";
    }

    public static Boolean parseBoolean(String text, String label) {
        if (text == null) return null;
        if (text.trim().equalsIgnoreCase("true")) return true;
        if (text.trim().equalsIgnoreCase("false")) return false;
        throw new IllegalArgumentException(label + ": invalid BOOLEAN (expected true or false)");
    }

    public static String timestampToDate(String text, boolean truncate, String label) {
        if (text == null) return null;
        if (!truncate && !text.endsWith(MIDNIGHT)) throw new IllegalArgumentException(datePrecisionError(label));
        return text.substring(0, 10);
    }

    public static String datePrecisionError(String label) {
        return label + ": precision loss for DATE. Use TRUNCATE to discard the time of day.";
    }

    public static String format(String canonical, Type type, TextFormat format, String label) {
        if (canonical == null || format == null) return canonical;
        if (format instanceof TextFormat.Temporal temporal) {
            if (type.equals(Type.DATE)) return LocalDate.parse(canonical).format(temporal.formatter());
            timestampScale(canonical, temporal.fractionDigits(), label);
            return LocalDateTime.parse(canonical).format(temporal.formatter());
        }
        var number = (TextFormat.Number) format;
        var parts = canonical.split("\\.", 2);
        var grouped = parts[0].replaceAll(GROUPING_POSITIONS, Matcher.quoteReplacement(number.grouping()));
        return parts.length == 1 ? grouped : grouped + number.decimal() + parts[1];
    }

    public static BigDecimal exactDecimal(BigDecimal value, int precision, int scale, String label) {
        if (value == null) return null;
        if (value.signum() == 0) return BigDecimal.ZERO.setScale(scale);
        if ((long) value.precision() - value.scale() > (long) precision - scale) {
            throw new ArithmeticException(label + ": numeric overflow for DECIMAL(" + precision + "," + scale + ")");
        }
        if (value.stripTrailingZeros().scale() > scale) {
            throw new ArithmeticException(label + ": precision loss for DECIMAL(" + precision + "," + scale + ")");
        }
        return value.setScale(scale, RoundingMode.UNNECESSARY);
    }

    public static String boundedString(String text, int length, String label) {
        if (text != null && text.codePointCount(0, text.length()) > length) {
            throw new IllegalArgumentException(label + ": string truncation would exceed STRING(" + length + ")");
        }
        return text;
    }

    public static String timestampScale(String value, int scale, String label) {
        if (value != null && !value.substring(20 + scale).chars().allMatch(ch -> ch == '0')) {
            throw new IllegalArgumentException(label + ": precision loss for TIMESTAMP(" + scale + ")");
        }
        return value;
    }
}
