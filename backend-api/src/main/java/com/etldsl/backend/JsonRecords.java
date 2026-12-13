package com.etldsl.backend;

import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Streams flat JSON objects while retaining the scalar kind and exact number text. */
final class JsonRecords implements AutoCloseable {
    enum Kind { STRING, NUMBER, BOOLEAN }
    record Scalar(Kind kind, String text, boolean decimal) {}

    private final Path path;
    private final JsonReader reader;
    private long recordNumber;
    private boolean finished;

    JsonRecords(Path path) throws IOException {
        this.path = path;
        if (!Files.isRegularFile(path)) throw new IOException("JSON input does not exist: " + path);
        reader = new JsonReader(Files.newBufferedReader(path));
        reader.setStrictness(Strictness.STRICT);
        try {
            if (reader.peek() != JsonToken.BEGIN_ARRAY) throw new IOException("Expected a top-level array of objects.");
            reader.beginArray();
        } catch (IOException failure) {
            try (reader) { throw invalid(failure); }
        }
    }

    long recordNumber() { return recordNumber; }

    Map<String, Scalar> next() throws IOException {
        if (finished) return null;
        try {
            if (reader.peek() == JsonToken.END_ARRAY) {
                reader.endArray();
                if (reader.peek() != JsonToken.END_DOCUMENT) throw new IOException("Unexpected content after the top-level array.");
                finished = true;
                return null;
            }
            recordNumber++;
            if (reader.peek() != JsonToken.BEGIN_OBJECT) throw new IOException("Expected a flat object.");
            reader.beginObject();
            var fields = new LinkedHashMap<String, Scalar>();
            while (reader.hasNext()) {
                var name = unicode(reader.nextName());
                if (fields.containsKey(name)) throw new IOException("Duplicate property '" + name + "'.");
                var value = switch (reader.peek()) {
                    case NULL -> { reader.nextNull(); yield null; }
                    case STRING -> new Scalar(Kind.STRING, unicode(reader.nextString()), false);
                    case BOOLEAN -> new Scalar(Kind.BOOLEAN, Boolean.toString(reader.nextBoolean()), false);
                    case NUMBER -> {
                        var text = reader.nextString();
                        yield new Scalar(Kind.NUMBER, text, text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0);
                    }
                    case BEGIN_ARRAY, BEGIN_OBJECT -> throw new IOException("Nested value for property '" + name + "' is unsupported.");
                    default -> throw new IOException("Expected a scalar value for property '" + name + "'.");
                };
                fields.put(name, value);
            }
            reader.endObject();
            return fields;
        } catch (IOException failure) {
            throw invalid(failure);
        }
    }

    private static String unicode(String value) throws IOException {
        if (value.codePoints().anyMatch(c -> c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE)) {
            throw new IOException("Unpaired Unicode surrogate.");
        }
        return value;
    }

    private IOException invalid(IOException failure) {
        String location = recordNumber == 0 ? "" : " at record " + recordNumber;
        return new IOException("Invalid JSON " + path + location + ". " + failure.getMessage(), failure);
    }

    @Override public void close() throws IOException { reader.close(); }
}
