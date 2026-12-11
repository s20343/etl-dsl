package com.etldsl.types;

import java.io.Serializable;

/** Structural type descriptor retained through schema propagation and backend translation. */
public record Type(Kind kind, int precision, int scale, int length) implements Serializable {
    public enum Kind { STRING, INTEGER, LONG, DECIMAL, BOOLEAN, DATE, TIMESTAMP }

    public static final int MAX_PRECISION = 38;
    public static final int TIMESTAMP_SCALE = 6;
    public static final Type STRING = primitive(Kind.STRING);
    public static final Type INTEGER = primitive(Kind.INTEGER);
    public static final Type LONG = primitive(Kind.LONG);
    public static final Type DECIMAL = decimal(28, 8);
    public static final Type BOOLEAN = primitive(Kind.BOOLEAN);
    public static final Type DATE = primitive(Kind.DATE);
    public static final Type TIMESTAMP = primitive(Kind.TIMESTAMP);

    public Type {
        if (kind == Kind.DECIMAL) {
            if (precision < 1 || precision > MAX_PRECISION || scale < 0 || scale > precision || length != 0) {
                throw new IllegalArgumentException("DECIMAL requires 1 <= precision <= 38 and 0 <= scale <= precision.");
            }
        } else if (precision != 0 || scale != 0 || length < 0 || kind != Kind.STRING && length != 0) {
            throw new IllegalArgumentException("Invalid parameters for " + kind + ".");
        }
    }

    private static Type primitive(Kind kind) {
        return new Type(kind, 0, 0, 0);
    }

    public static Type decimal(int precision, int scale) {
        return new Type(Kind.DECIMAL, precision, scale, 0);
    }

    public static Type string(int length) {
        if (length < 1) throw new IllegalArgumentException("STRING length must be a positive integer.");
        return new Type(Kind.STRING, 0, 0, length);
    }

    public boolean numeric() {
        return kind == Kind.INTEGER || kind == Kind.LONG || kind == Kind.DECIMAL;
    }

    public boolean temporal() {
        return kind == Kind.DATE || kind == Kind.TIMESTAMP;
    }

    public boolean isDecimal() { return kind == Kind.DECIMAL; }
    public boolean isString() { return kind == Kind.STRING; }

    public Type averageType() { return decimal(MAX_PRECISION, Math.max(DECIMAL.scale(), scale)); }

    /** Exact decimal representation of an integral or decimal type. */
    public Type asDecimal() {
        return switch (kind) {
            case INTEGER -> decimal(10, 0);
            case LONG -> decimal(19, 0);
            case DECIMAL -> this;
            default -> throw new IllegalArgumentException("Expected numeric type, got " + this);
        };
    }

    @Override public String toString() {
        return switch (kind) {
            case DECIMAL -> "DECIMAL(" + precision + "," + scale + ")";
            case STRING -> length == 0 ? "STRING" : "STRING(" + length + ")";
            default -> kind.name();
        };
    }
}
