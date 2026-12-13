package com.etldsl.backend;

import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

final class JsonSchema {
    private JsonSchema() {}

    static Schema infer(Path path, Map<String, Type> overrides) throws IOException {
        var columns = new TreeMap<String, InferredColumn>();
        try (var records = new JsonRecords(path)) {
            Map<String, JsonRecords.Scalar> row;
            while ((row = records.next()) != null) {
                row.forEach((name, value) -> columns.computeIfAbsent(name, key -> new InferredColumn(overrides.get(key)))
                        .observeJson(value));
            }
        }
        if (columns.isEmpty()) throw new IOException("JSON input " + path + " has no fields to infer. Declare an explicit SCHEMA.");
        return new Schema(columns.entrySet().stream().map(entry -> new Schema.Field(entry.getKey(), entry.getValue().type())).toList());
    }
}
