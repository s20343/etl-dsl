package com.etldsl.types;

import java.io.Serializable;
import java.text.DecimalFormatSymbols;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.Arrays;
import java.util.HashSet;
import java.util.IllformedLocaleException;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** A validated text representation at a file source or a CAST boundary. */
public sealed interface TextFormat extends Serializable {
    String spec();

    record Number(String spec, String decimal, String grouping, String regex) implements TextFormat {
        @Override public String toString() { return spec; }
    }

    record Temporal(String spec, String pattern, String regex, int fractionDigits) implements TextFormat {
        DateTimeFormatter formatter() {
            return DateTimeFormatter.ofPattern(pattern, Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);
        }
        @Override public String toString() { return spec; }
    }

    static TextFormat parse(Type type, String spec) {
        if (type.temporal()) return parseTemporal(type, spec);
        if (type.numeric()) {
            Locale locale;
            try {
                locale = new Locale.Builder().setLanguageTag(spec).build();
            } catch (IllformedLocaleException invalid) {
                throw new IllegalArgumentException("Invalid numeric locale '" + spec + "'. Use a tag such as de-DE.");
            }
            if (locale.getLanguage().isEmpty() || !Arrays.asList(Locale.getAvailableLocales()).contains(locale)) {
                throw new IllegalArgumentException("Unknown numeric locale '" + spec + "'. Use a tag such as de-DE.");
            }
            var symbols = DecimalFormatSymbols.getInstance(locale);
            String decimal = String.valueOf(symbols.getDecimalSeparator());
            String grouping = String.valueOf(symbols.getGroupingSeparator());
            String regex = "[+-]?(?:[0-9]+|[0-9]{1,3}(?:" + Pattern.quote(grouping) + "[0-9]{3})+)"
                    + "(?:" + Pattern.quote(decimal) + "[0-9]+)?";
            return new Number(spec, decimal, grouping, regex);
        }
        throw new IllegalArgumentException("FORMAT requires a date, timestamp, or numeric type.");
    }

    private static Temporal parseTemporal(Type type, String spec) {
        var tokens = Pattern.compile("uuuu|yyyy|M{1,2}|d{1,2}|H{1,2}|m{1,2}|s{1,2}|S{1,6}|'[^']+'|[ T/.,_:\\-]")
                .matcher(spec);
        var fields = new HashSet<Character>();
        var pattern = new StringBuilder();
        var regex = new StringBuilder();
        int fractionDigits = 0;
        int previousWidth = 0;
        for (int offset = 0; offset < spec.length();) {
            tokens.region(offset, spec.length());
            if (!tokens.lookingAt()) throw new IllegalArgumentException("Unsupported token in " + type + " format '" + spec + "'.");
            String token = tokens.group();
            offset = tokens.end();
            char field = token.charAt(0) == 'y' ? 'u' : token.charAt(0);
            if ("uMdHmsS".indexOf(field) < 0) {
                String literal = token.startsWith("'") ? token.substring(1, token.length() - 1) : token;
                pattern.append(token.equals("T") ? "'T'" : token);
                regex.append(Pattern.quote(literal));
                previousWidth = 0;
                continue;
            }
            if (!fields.add(field)) throw new IllegalArgumentException("Repeated field in " + type + " format '" + spec + "'.");
            int width = token.length();
            boolean variableWidth = width == 1 && field != 'S';
            if ((previousWidth == 1 || previousWidth > 0 && variableWidth)) {
                throw new IllegalArgumentException("Separate variable-width fields in " + type + " format '" + spec + "'.");
            }
            previousWidth = variableWidth ? 1 : 2;
            if (field == 'S') fractionDigits = width;
            pattern.append(field == 'u' ? "uuuu" : token);
            if (field == 'u') regex.append("(?!0000)");
            regex.append(variableWidth ? "[0-9]{1,2}" : "[0-9]{" + width + "}");
        }
        var required = type.equals(Type.DATE) ? Set.of('u', 'M', 'd') : Set.of('u', 'M', 'd', 'H', 'm', 's');
        fields.remove('S');
        if (!fields.equals(required) || type.equals(Type.DATE) && fractionDigits > 0) {
            throw new IllegalArgumentException(type.equals(Type.DATE)
                    ? "DATE format needs a four-digit year, month, and day."
                    : "TIMESTAMP format needs year, month, day, hour, minute, and second; use at most six fractional digits.");
        }
        var temporal = new Temporal(spec, pattern.toString(), regex.toString(), fractionDigits);
        temporal.formatter();
        return temporal;
    }
}
