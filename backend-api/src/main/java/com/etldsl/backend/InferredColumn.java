package com.etldsl.backend;

import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;
import java.math.BigDecimal;
import java.util.regex.Pattern;

/** Accumulates a scalar type over all records using exact numeric precision. */
final class InferredColumn {
    private static final Pattern NUMBER = Pattern.compile("[+-]?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?");
    private static final Pattern DATE = Pattern.compile(TypeValues.DATE_TEXT);
    private static final Pattern TIMESTAMP = Pattern.compile(TypeValues.TIMESTAMP_TEXT);
    private static final BigDecimal MIN_INT = BigDecimal.valueOf(Integer.MIN_VALUE);
    private static final BigDecimal MAX_INT = BigDecimal.valueOf(Integer.MAX_VALUE);
    private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);
    private enum Kind { EMPTY, NUMBER, BOOLEAN, DATE, TIMESTAMP, TEXT }

    private final Type override;
    private Kind kind = Kind.EMPTY;
    private boolean decimal;
    private boolean fitsInt = true;
    private boolean fitsLong = true;
    private int wholeDigits;
    private int scale;

    InferredColumn(Type override) { this.override = override; }

    void observeCsv(String text) {
        if (override != null || kind == Kind.TEXT || text == null) return;
        if (text.length() <= Type.MAX_PRECISION + 3 && NUMBER.matcher(text).matches()) {
            observeNumber(new BigDecimal(text), text.contains("."));
        } else if (text.equalsIgnoreCase("true") || text.equalsIgnoreCase("false")) {
            observe(Kind.BOOLEAN);
        } else {
            observe(textKind(text));
        }
    }

    void observeJson(JsonRecords.Scalar value) {
        if (override != null || kind == Kind.TEXT || value == null) return;
        switch (value.kind()) {
            case STRING -> observe(textKind(value.text()));
            case BOOLEAN -> observe(Kind.BOOLEAN);
            case NUMBER -> {
                try {
                    observeNumber(new BigDecimal(value.text()), value.decimal());
                } catch (NumberFormatException overflow) {
                    observe(Kind.TEXT);
                }
            }
        }
    }

    private void observe(Kind observed) {
        kind = kind == Kind.EMPTY || kind == observed ? observed : Kind.TEXT;
    }

    private void observeNumber(BigDecimal value, boolean fractionalSyntax) {
        observe(Kind.NUMBER);
        if (kind != Kind.NUMBER) return;
        long whole = value.signum() == 0 ? 0 : (long) value.precision() - value.scale();
        scale = Math.max(scale, value.scale());
        if (Math.max(wholeDigits, whole) + scale > Type.MAX_PRECISION) {
            kind = Kind.TEXT;
            return;
        }
        wholeDigits = (int) Math.max(wholeDigits, whole);
        decimal |= fractionalSyntax;
        fitsInt &= value.compareTo(MIN_INT) >= 0 && value.compareTo(MAX_INT) <= 0;
        fitsLong &= value.compareTo(MIN_LONG) >= 0 && value.compareTo(MAX_LONG) <= 0;
    }

    Type type() {
        if (override != null) return override;
        return switch (kind) {
            case BOOLEAN -> Type.BOOLEAN;
            case DATE -> Type.DATE;
            case TIMESTAMP -> Type.TIMESTAMP;
            case NUMBER -> !decimal && fitsInt ? Type.INTEGER : !decimal && fitsLong ? Type.LONG
                    : Type.decimal(Math.max(1, wholeDigits + scale), scale);
            case EMPTY, TEXT -> Type.STRING;
        };
    }

    private static Kind textKind(String text) {
        try {
            if (DATE.matcher(text).matches()) {
                TypeValues.date(text, "Inferred date");
                return Kind.DATE;
            }
            if (TIMESTAMP.matcher(text).matches()) {
                TypeValues.timestamp(text, "Inferred timestamp");
                return Kind.TIMESTAMP;
            }
        } catch (IllegalArgumentException invalidDate) {
            return Kind.TEXT;
        }
        return Kind.TEXT;
    }
}
