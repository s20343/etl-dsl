package com.etldsl.backend;

import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.io.Serializable;
import java.math.BigDecimal;

/** Evaluates only the conversion boundary. Callers keep the original input alongside the result. */
public final class RowConversions {
    public record Spec(String item, Type from, Type to, boolean truncate, TextFormat format, String label)
            implements Serializable {
        private Object convert(String text) {
            if (text == null) return null;
            if (to.isString()) {
                var formatted = TypeValues.format(text, from, format, label);
                return to.length() == 0 ? formatted : TypeValues.boundedString(formatted, to.length(), label);
            }
            if (to.equals(Type.DATE)) {
                return from.equals(Type.TIMESTAMP) ? TypeValues.timestampToDate(text, truncate, label)
                        : TypeValues.date(text, (TextFormat.Temporal) format, label);
            }
            if (to.equals(Type.TIMESTAMP)) {
                return from.equals(Type.DATE) ? text + TypeValues.MIDNIGHT
                        : TypeValues.timestamp(text, (TextFormat.Temporal) format, label);
            }
            if (to.equals(Type.BOOLEAN)) return TypeValues.parseBoolean(text, label);
            var number = from.isString() ? TypeValues.parseNumber(text, to, (TextFormat.Number) format, label)
                    : new BigDecimal(text);
            return to.isDecimal() ? TypeValues.exactDecimal(number, to.precision(), to.scale(), label)
                    : TypeValues.integral(number, to, truncate, label);
        }
    }

    private RowConversions() {}

    public static Spec spec(String item, Type from, Type to, boolean truncate, String format, String label) {
        return new Spec(item, from, to, truncate, format == null ? null : TextFormat.parse(from.isString() ? to : from, format), label);
    }

    /** Values followed by the first failing item, category, and reason. A NULL reason means success. */
    public static Object[] classify(String[] values, Spec[] conversions) {
        Object[] result = new Object[conversions.length + 3];
        for (int i = 0; i < conversions.length; i++) {
            var conversion = conversions[i];
            try {
                result[i] = conversion.convert(values[i]);
            } catch (TypeValues.ConversionFailure failure) {
                result[conversions.length] = conversion.item();
                result[conversions.length + 1] = failure.category().name();
                result[conversions.length + 2] = failure.getMessage();
                break;
            }
        }
        return result;
    }
}
