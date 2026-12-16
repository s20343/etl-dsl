package com.etldsl.backend;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** Provides one raw and classified row per flat JSON object to both execution backends. */
public final class JsonInput implements Iterator<Object[]>, AutoCloseable {
    private final Path path;
    private final JsonRecords records;
    private final RowConversions.Spec[] conversions;
    private final boolean failOnConversion;
    private Object[] pending;

    public JsonInput(Path path, RowConversions.Spec[] conversions, boolean failOnConversion) throws IOException {
        this.path = path;
        this.records = new JsonRecords(path);
        this.conversions = conversions.clone();
        this.failOnConversion = failOnConversion;
    }

    /** Checks the connector's JSON format without inferring a schema or converting values. */
    public static void validateStructure(Path path) throws IOException {
        try (var records = new JsonRecords(path)) {
            while (records.next() != null) {
                // Reading each record checks its structure.
            }
        }
    }

    @Override public boolean hasNext() {
        if (pending != null) return true;
        try {
            var record = records.next();
            if (record == null) return false;
            int width = conversions.length;
            var values = new JsonRecords.Scalar[width];
            var row = new Object[width * 2 + 3];
            for (int i = 0; i < width; i++) {
                var value = record.get(conversions[i].item());
                values[i] = value;
                row[i] = value == null ? null : value.text();
            }
            var result = RowConversions.classifyJson(values, conversions);
            if (result[width + 2] != null) {
                var reason = "JSON " + path + " record " + records.recordNumber() + ". " + result[width + 2];
                if (failOnConversion) throw new IllegalArgumentException(reason);
                result[width + 2] = reason;
            }
            System.arraycopy(result, 0, row, width, result.length);
            pending = row;
            return true;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure.getMessage(), failure);
        }
    }

    @Override public Object[] next() {
        if (!hasNext()) throw new NoSuchElementException();
        var result = pending;
        pending = null;
        return result;
    }

    @Override public void close() throws IOException { records.close(); }
}
