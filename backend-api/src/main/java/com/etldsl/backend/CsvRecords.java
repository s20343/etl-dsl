package com.etldsl.backend;

import java.io.IOException;
import java.io.PushbackReader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.csv.DuplicateHeaderMode;
import org.apache.commons.csv.QuoteMode;

/** UTF-8 CSV connector. An unquoted empty cell is NULL, while an enclosed empty cell is text. */
public final class CsvRecords implements Iterator<String[]>, AutoCloseable {
    private static final CSVFormat FORMAT = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true)
            .setIgnoreEmptyLines(false).setDuplicateHeaderMode(DuplicateHeaderMode.DISALLOW)
            .setQuoteMode(QuoteMode.ALL_NON_NULL).setNullString("").get();

    private final Path path;
    private final CSVParser parser;
    private final List<String> header;
    private final Iterator<CSVRecord> rows;

    public CsvRecords(Path path, List<String> expectedHeader) throws IOException {
        this(path);
        if (!header().equals(expectedHeader)) {
            try (var invalid = this) {
                throw new IOException("CSV header for " + path + " must be " + expectedHeader + ", got " + header() + ".");
            }
        }
    }

    CsvRecords(Path path) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("CSV input does not exist: " + path);
        this.path = path;
        var reader = new PushbackReader(Files.newBufferedReader(path));
        try {
            int first = reader.read();
            if (first != -1 && first != '\uFEFF') reader.unread(first);
            parser = FORMAT.parse(reader);
            header = parser.getHeaderNames();
            rows = parser.iterator();
        } catch (IOException | RuntimeException failure) {
            try (reader) {
                throw failure;
            }
        }
    }

    List<String> header() {
        return header;
    }

    @Override public boolean hasNext() {
        try {
            return rows.hasNext();
        } catch (UncheckedIOException failure) {
            throw new UncheckedIOException("Invalid CSV " + path + ". " + failure.getMessage(), failure.getCause());
        }
    }

    @Override public String[] next() {
        var row = rows.next();
        if (row.size() != header().size()) {
            throw new UncheckedIOException(new IOException("CSV record " + row.getRecordNumber() + " in " + path
                    + " has " + row.size() + " columns; expected " + header().size() + "."));
        }
        return row.values().clone();
    }

    @Override public void close() throws IOException {
        parser.close();
    }
}
