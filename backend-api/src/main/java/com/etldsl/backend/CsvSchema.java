package com.etldsl.backend;

import com.etldsl.ir.CsvOptions;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Infers column types with a streaming pass over the CSV, independent of the execution engine. */
final class CsvSchema {
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z_0-9]*");

    private CsvSchema() {}

    static Schema infer(Path path, Map<String, Type> overrides, CsvOptions options) throws IOException {
        try (var rows = new CsvRecords(path, null, options)) {
            var names = rows.header();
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
            var columns = names.stream().map(name -> new InferredColumn(overrides.get(name))).toList();
            while (rows.hasNext()) {
                var row = rows.next();
                for (int i = 0; i < columns.size(); i++) columns.get(i).observeCsv(row[i]);
            }
            var fields = new ArrayList<Schema.Field>();
            for (int i = 0; i < names.size(); i++) fields.add(new Schema.Field(names.get(i), columns.get(i).type()));
            return new Schema(fields);
        } catch (IllegalArgumentException | UncheckedIOException failure) {
            throw new IOException("Invalid CSV " + path + ". " + failure.getMessage(), failure);
        }
    }
}
