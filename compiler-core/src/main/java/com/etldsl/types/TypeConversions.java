package com.etldsl.types;

/** Computes a common type that can represent every value of both input types. */
public final class TypeConversions {
    private TypeConversions() {}

    public static Type common(Type left, Type right) {
        if (left.equals(right)) return left;
        if (left.temporal() && right.temporal()) return Type.TIMESTAMP;
        if (left.isString() && right.isString()) {
            return left.length() == 0 || right.length() == 0
                    ? Type.STRING : Type.string(Math.max(left.length(), right.length()));
        }
        if (!left.numeric() || !right.numeric()) return null;
        if (!left.isDecimal() && !right.isDecimal()) return Type.LONG;
        Type a = left.asDecimal();
        Type b = right.asDecimal();
        int scale = Math.max(a.scale(), b.scale());
        int wholeDigits = Math.max(a.precision() - a.scale(), b.precision() - b.scale());
        return wholeDigits + scale <= Type.MAX_PRECISION ? Type.decimal(wholeDigits + scale, scale) : null;
    }
}
