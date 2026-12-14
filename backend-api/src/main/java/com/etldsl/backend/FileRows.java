package com.etldsl.backend;

import com.etldsl.ir.CsvOptions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/** Streams one classified row at a time, keeping at most one file open. */
public final class FileRows implements Iterator<Object[]>, AutoCloseable {
    private interface Reader extends AutoCloseable {
        Object[] read();
        @Override void close() throws IOException;
    }

    private interface OpenFile { Reader open(Path path) throws IOException; }

    private final Iterator<String> paths;
    private final boolean multiple;
    private final OpenFile open;
    private Reader reader;
    private Object[] pending;

    private FileRows(List<String> paths, boolean multiple, OpenFile open) {
        this.paths = paths.iterator();
        this.multiple = multiple;
        this.open = open;
    }

    public static String convertedColumn(int index) { return "$file_value_" + index; }

    public static FileRows json(List<String> paths, boolean multiple, RowConversions.Spec[] specs, boolean failOnConversion) {
        return new FileRows(paths, multiple, path -> {
            var input = new JsonInput(path, specs, failOnConversion);
            return new Reader() {
                @Override public Object[] read() { return input.hasNext() ? input.next() : null; }
                @Override public void close() throws IOException { input.close(); }
            };
        });
    }

    public static FileRows csv(List<String> paths, RowConversions.Spec[] specs, CsvOptions options, boolean failOnConversion) {
        var header = Arrays.stream(specs).map(RowConversions.Spec::item).toList();
        return new FileRows(paths, true, path -> {
            var input = new CsvRecords(path, header, options);
            return new Reader() {
                @Override public Object[] read() {
                    if (!input.hasNext()) return null;
                    var fields = input.nextWithRaw();
                    int width = specs.length;
                    var result = RowConversions.classify(Arrays.copyOfRange(fields, width, fields.length), specs);
                    if (result[width + 2] != null) {
                        var reason = "CSV " + path + " record " + input.recordNumber() + ". " + result[width + 2];
                        if (failOnConversion) throw new IllegalArgumentException(reason);
                        result[width + 2] = reason;
                    }
                    var row = Arrays.copyOf(fields, width + result.length, Object[].class);
                    System.arraycopy(result, 0, row, width, result.length);
                    return row;
                }

                @Override public void close() throws IOException { input.close(); }
            };
        });
    }

    @Override public boolean hasNext() {
        try {
            while (pending == null) {
                if (reader == null) {
                    if (!paths.hasNext()) return false;
                    var path = Path.of(paths.next());
                    if (multiple && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                        throw new IOException("Selected input is no longer a regular file: " + path);
                    }
                    reader = open.open(path);
                }
                pending = reader.read();
                if (pending == null) close();
            }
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

    @Override public void close() throws IOException {
        if (reader != null) {
            var current = reader;
            reader = null;
            current.close();
        }
    }
}
