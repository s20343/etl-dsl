package com.etldsl.backend;

import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

final class JsonSchema {
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z_0-9]*");

    private JsonSchema() {}

    static Schema infer(List<Path> paths, Map<String, Type> overrides) throws IOException {
        var columns = new TreeMap<String, InferredColumn>();
        var labels = new HashMap<String, String>();
        for (var path : paths) {
            try (var records = new JsonRecords(path)) {
                Map<String, JsonRecords.Scalar> row;
                while ((row = records.next()) != null) {
                    for (var entry : row.entrySet()) {
                        var name = entry.getKey();
                        var column = columns.get(name);
                        if (column == null) {
                            if (!IDENTIFIER.matcher(name).matches()) {
                                throw new IOException("Inferred JSON column '" + name + "' in " + path + " is not a DSL identifier.");
                            }
                            var existing = labels.putIfAbsent(name.toLowerCase(Locale.ROOT), name);
                            if (existing != null) {
                                throw new IOException("Ambiguous JSON column '" + name + "' in " + path
                                        + " differs only by case from '" + existing + "'.");
                            }
                            column = new InferredColumn(overrides.get(name));
                            columns.put(name, column);
                        }
                        column.observeJson(entry.getValue());
                    }
                }
            }
        }
        if (columns.isEmpty()) throw new IOException("JSON input " + (paths.size() == 1 ? paths.getFirst() : paths)
                + " has no fields to infer. Declare an explicit SCHEMA.");
        return new Schema(columns.entrySet().stream().map(entry -> new Schema.Field(entry.getKey(), entry.getValue().type())).toList());
    }
}
