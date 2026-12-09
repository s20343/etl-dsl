package com.etldsl.types;

public enum Type {
    STRING, INTEGER, LONG, DECIMAL, BOOLEAN;

    public static final int DECIMAL_PRECISION = 28;
    public static final int DECIMAL_SCALE = 8;

    public boolean numeric() {
        return this == INTEGER || this == LONG || this == DECIMAL;
    }
}
