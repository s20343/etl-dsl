package com.etldsl.backend;

import com.etldsl.types.TypeValues;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.Locale;

/** Scalar numeric and local-calendar operations shared by Spark and exported Hop formulas. */
public final class ScalarValues {
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern(TypeValues.TIMESTAMP_FORMAT, Locale.ROOT);

    private ScalarValues() {}

    public static Long integral(String function, Long value, boolean integer, String label) {
        if (value == null || !function.equals("ABS")) return value;
        try {
            return integer ? (long) Math.absExact(Math.toIntExact(value)) : Math.absExact(value);
        } catch (ArithmeticException failure) {
            throw new ArithmeticException(label + ": numeric overflow for " + (integer ? "INTEGER" : "LONG"));
        }
    }

    public static BigDecimal decimal(String function, BigDecimal value, int scale) {
        if (value == null) return null;
        return switch (function) {
            case "ABS" -> value.abs();
            case "ROUND" -> value.setScale(scale, RoundingMode.HALF_UP);
            case "FLOOR" -> value.setScale(0, RoundingMode.FLOOR);
            case "CEIL" -> value.setScale(0, RoundingMode.CEILING);
            default -> throw new IllegalArgumentException(function);
        };
    }

    public static Long extract(String function, String value) {
        if (value == null) return null;
        ChronoField field = switch (function) {
            case "YEAR" -> ChronoField.YEAR;
            case "MONTH" -> ChronoField.MONTH_OF_YEAR;
            case "DAY" -> ChronoField.DAY_OF_MONTH;
            case "HOUR" -> ChronoField.HOUR_OF_DAY;
            case "MINUTE" -> ChronoField.MINUTE_OF_HOUR;
            default -> throw new IllegalArgumentException(function);
        };
        return value.length() == 10 ? LocalDate.parse(value).getLong(field) : LocalDateTime.parse(value).getLong(field);
    }

    public static BigDecimal second(String value) {
        if (value == null) return null;
        var time = LocalDateTime.parse(value);
        return BigDecimal.valueOf(time.getSecond() * 1_000_000L + time.getNano() / 1000, 6);
    }

    public static String shift(String value, Long amount, String unit, boolean date, boolean subtract, String label) {
        if (value == null || amount == null) return null;
        try {
            if (date) {
                var input = LocalDate.parse(value);
                var result = subtract ? input.minusDays(amount) : input.plusDays(amount);
                checkYear(result.getYear());
                return result.toString();
            }
            var input = LocalDateTime.parse(value);
            var duration = unit(unit);
            var result = subtract ? input.minus(amount, duration) : input.plus(amount, duration);
            checkYear(result.getYear());
            return result.format(TIMESTAMP);
        } catch (DateTimeException | ArithmeticException failure) {
            throw new IllegalArgumentException(label + ": temporal overflow outside years 0001 to 9999.", failure);
        }
    }

    public static Long difference(String start, String end, String unit, boolean date) {
        if (start == null || end == null) return null;
        if (date) return ChronoUnit.DAYS.between(LocalDate.parse(start), LocalDate.parse(end));
        return unit(unit).between(LocalDateTime.parse(start), LocalDateTime.parse(end));
    }

    private static ChronoUnit unit(String unit) {
        return switch (unit) {
            case "MILLISECOND" -> ChronoUnit.MILLIS;
            case "MICROSECOND" -> ChronoUnit.MICROS;
            default -> ChronoUnit.valueOf(unit + "S");
        };
    }

    private static void checkYear(int year) {
        if (year < 1 || year > 9999) throw new DateTimeException("Year outside the DSL range.");
    }
}
