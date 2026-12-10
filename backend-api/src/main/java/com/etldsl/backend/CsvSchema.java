package com.etldsl.backend;

import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.io.IOException;
import java.io.PushbackReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.DuplicateHeaderMode;

/** Infers column types with a streaming pass over the CSV, independent of the execution engine. */
final class CsvSchema {
    private static final CSVFormat CSV = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true)
            .setDuplicateHeaderMode(DuplicateHeaderMode.DISALLOW).get();
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z_0-9]*");
    private static final Pattern NUMBER = Pattern.compile("[+-]?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?");
    private static final Pattern DATE = Pattern.compile(TypeValues.DATE_TEXT);
    private static final Pattern TIMESTAMP = Pattern.compile(TypeValues.TIMESTAMP_TEXT);
    private static final BigDecimal MIN_INT = BigDecimal.valueOf(Integer.MIN_VALUE);
    private static final BigDecimal MAX_INT = BigDecimal.valueOf(Integer.MAX_VALUE);
    private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);

    private CsvSchema() {}

    static Schema infer(Path path, Map<String, Type> overrides) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("CSV input does not exist: " + path);
        try (var reader = new PushbackReader(Files.newBufferedReader(path))) {
            int first = reader.read();
            if (first != -1 && first != '\uFEFF') reader.unread(first);
            try (var parser = CSV.parse(reader)) {
                var names = parser.getHeaderNames();
                if (names.isEmpty()) throw new IOException("CSV has no header: " + path);
                var seen = new HashSet<String>();
                for (String name : names) {
                    if (!IDENTIFIER.matcher(name).matches()) {
                        throw new IOException("Invalid CSV column name '" + name + "' in " + path + ".");
                    }
                    if (!seen.add(name.toLowerCase(Locale.ROOT))) {
                        throw new IOException("Duplicate CSV column '" + name + "' in " + path + ".");
                    }
                }
                var columns = names.stream().map(name -> new Column(overrides.get(name))).toList();
                for (var row : parser) {
                    if (row.size() != names.size()) {
                        throw new IOException("CSV record " + row.getRecordNumber() + " in " + path + " has "
                                + row.size() + " columns; expected " + names.size() + ".");
                    }
                    for (int i = 0; i < columns.size(); i++) columns.get(i).observe(row.get(i));
                }
                var fields = new ArrayList<Schema.Field>();
                for (int i = 0; i < names.size(); i++) fields.add(new Schema.Field(names.get(i), columns.get(i).type()));
                return new Schema(fields);
            }
        } catch (IllegalArgumentException | UncheckedIOException failure) {
            throw new IOException("Invalid CSV " + path + ". " + failure.getMessage(), failure);
        }
    }

    private enum Kind { EMPTY, NUMBER, BOOLEAN, DATE, TIMESTAMP, TEXT }

    private static final class Column {
        private final Type override;
        private Kind kind = Kind.EMPTY;
        private boolean decimal;
        private boolean fitsInt = true;
        private boolean fitsLong = true;
        private int wholeDigits;
        private int scale;

        Column(Type override) {
            this.override = override;
        }

        void observe(String text) {
            if (override != null || kind == Kind.TEXT || text.isEmpty()) return;
            var observed = classify(text);
            if (kind != Kind.EMPTY && kind != observed) {
                kind = Kind.TEXT;
                return;
            }
            kind = observed;
            if (kind == Kind.NUMBER) {
                var number = new BigDecimal(text);
                decimal |= number.scale() > 0;
                fitsInt &= number.compareTo(MIN_INT) >= 0 && number.compareTo(MAX_INT) <= 0;
                fitsLong &= number.compareTo(MIN_LONG) >= 0 && number.compareTo(MAX_LONG) <= 0;
                wholeDigits = Math.max(wholeDigits, number.signum() == 0 ? 0 : number.precision() - number.scale());
                scale = Math.max(scale, number.scale());
                if (wholeDigits + scale > Type.MAX_PRECISION) kind = Kind.TEXT;
            }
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

        private Kind classify(String text) {
            if (text.length() <= Type.MAX_PRECISION + 3 && NUMBER.matcher(text).matches()) return Kind.NUMBER;
            if (text.equalsIgnoreCase("true") || text.equalsIgnoreCase("false")) return Kind.BOOLEAN;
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
}
