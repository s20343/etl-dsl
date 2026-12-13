package com.etldsl.backend;

import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonWriter;
import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.IntStream;

/** Streams typed rows into a flat JSON array and publishes it as a single file. */
public final class StagedJson extends DestinationStage {
    private final StagedFile staged;
    private final BufferedWriter writer;
    private final JsonWriter json;
    private final List<Schema.Field> fields;

    /** Entry point for the generated Hop transform. */
    public StagedJson(String path, String[] names, Type[] types) throws IOException {
        this(Path.of(path), new Schema(IntStream.range(0, names.length)
                .mapToObj(index -> new Schema.Field(names[index], types[index])).toList()));
    }

    public StagedJson(Path target, Schema schema) throws IOException {
        fields = schema.fields();
        staged = new StagedFile(target, "JSON", ".etl-json-");
        try {
            writer = Files.newBufferedWriter(staged.temporary());
            try {
                json = new JsonWriter(writer);
                json.setStrictness(Strictness.STRICT);
                json.setSerializeNulls(true);
                json.beginArray();
            } catch (IOException | RuntimeException failure) {
                try { writer.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        } catch (IOException | RuntimeException failure) {
            try { staged.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    @Override public void add(Object[] row) throws IOException {
        if (row.length != fields.size()) throw new IOException("JSON row width does not match the output schema.");
        json.beginObject();
        for (int i = 0; i < row.length; i++) {
            var field = fields.get(i);
            var value = row[i];
            json.name(field.name());
            if (value == null) {
                json.nullValue();
                continue;
            }
            switch (field.type().kind()) {
                case INTEGER -> json.value(Math.toIntExact(integral(value)));
                case LONG -> json.value(integral(value));
                case DECIMAL -> json.value((BigDecimal) value);
                case BOOLEAN -> json.value((Boolean) value);
                case STRING, DATE, TIMESTAMP -> json.value((String) value);
            }
        }
        json.endObject();
    }

    private long integral(Object value) {
        return switch (value) {
            case Integer number -> number;
            case Long number -> number;
            default -> throw new IllegalArgumentException("Expected a typed integer for JSON output.");
        };
    }

    @Override public void publish() throws IOException {
        json.endArray();
        json.close();
        staged.publish();
    }

    @Override public void close() throws IOException {
        try (staged; writer) {
            // An aborted array has no need for JsonWriter's document-completion check.
        }
    }
}
