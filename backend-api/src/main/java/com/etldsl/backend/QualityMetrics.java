package com.etldsl.backend;

import com.etldsl.ir.Plan;
import java.math.BigDecimal;
import java.math.RoundingMode;

/** Shared arithmetic and threshold diagnostics for classified rows. */
public final class QualityMetrics {
    private QualityMetrics() {}

    public static BigDecimal percent(long count, long total) {
        int scale = Plan.PERCENTAGE.scale();
        return total == 0 ? BigDecimal.ZERO.setScale(scale)
                : BigDecimal.valueOf(count).movePointRight(2).divide(BigDecimal.valueOf(total), scale, RoundingMode.HALF_UP);
    }

    public static boolean check(String stage, long invalid, long total, String limitText, boolean percent) {
        var limit = new BigDecimal(limitText);
        var actual = BigDecimal.valueOf(invalid);
        boolean exceeded = percent ? actual.movePointRight(2).compareTo(limit.multiply(BigDecimal.valueOf(total))) > 0
                : actual.compareTo(limit) > 0;
        if (exceeded) {
            throw new IllegalArgumentException("Stage '" + stage + "' exceeded MAX ERRORS " + limitText
                    + (percent ? " PERCENT" : "") + ": " + invalid + " invalid of " + total + " records.");
        }
        return true;
    }
}
