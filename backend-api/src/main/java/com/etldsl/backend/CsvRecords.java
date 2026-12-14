package com.etldsl.backend;

import com.etldsl.ir.CsvOptions;
import java.io.FilterReader;
import java.io.IOException;
import java.io.PushbackReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.CharacterCodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.csv.DuplicateHeaderMode;
import org.apache.commons.csv.QuoteMode;

/** Streaming CSV input with a separate raw view for source conversion rejections. */
public final class CsvRecords implements Iterator<String[]>, AutoCloseable {
    private final Path path;
    private final CsvOptions options;
    private final CSVFormat format;
    private final CSVParser parser;
    private final List<String> header;
    private final Iterator<CSVRecord> rows;
    private final RecordText text;
    private CSVRecord pending;
    private long recordNumber;

    public CsvRecords(Path path, List<String> expectedHeader) throws IOException {
        this(path, expectedHeader, CsvOptions.DEFAULT);
    }

    public CsvRecords(Path path, List<String> expectedHeader, CsvOptions options) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("CSV input does not exist: " + path);
        this.path = path;
        this.options = options;
        if (!options.header() && expectedHeader == null) throw new IOException("CSV HEADER FALSE requires an explicit SCHEMA.");
        format = CSVFormat.DEFAULT.builder().setDelimiter(options.delimiter()).setIgnoreEmptyLines(false)
                .setDuplicateHeaderMode(DuplicateHeaderMode.DISALLOW)
                .setQuoteMode(QuoteMode.ALL_NON_NULL).setNullString("").get();
        var reader = new PushbackReader(Files.newBufferedReader(path, options.charset()));
        text = options.nullValues().isEmpty() ? null : new RecordText(reader);
        try {
            int first = reader.read();
            if (first != -1 && first != '\uFEFF') reader.unread(first);
            var inputFormat = options.header() ? format.builder().setHeader().setSkipHeaderRecord(true).get() : format;
            parser = inputFormat.parse(text == null ? reader : text);
            header = options.header() ? parser.getHeaderNames() : List.copyOf(expectedHeader);
            if (expectedHeader != null && !header.equals(expectedHeader)) {
                try (parser) {
                    throw new IOException("CSV header for " + path + " must be " + expectedHeader + ", got " + header + ".");
                }
            }
            rows = parser.iterator();
        } catch (CharacterCodingException failure) {
            try (reader) { throw decodingFailure(failure); }
        } catch (IllegalArgumentException failure) {
            try (reader) { throw new IOException("Invalid CSV header for " + path + ". " + failure.getMessage(), failure); }
        } catch (IOException | RuntimeException failure) {
            try (reader) {
                throw failure;
            }
        }
    }

    List<String> header() {
        return header;
    }

    long recordNumber() { return recordNumber; }

    @Override public boolean hasNext() {
        try {
            return pending != null || rows.hasNext();
        } catch (UncheckedIOException failure) {
            throw new UncheckedIOException(readFailure(failure.getCause()));
        }
    }

    @Override public String[] next() {
        return nextFields(false);
    }

    /** Raw fields followed by the normalized fields used by the conversion step. */
    public String[] nextWithRaw() {
        return nextFields(true);
    }

    public static String normalizedColumn(int index) {
        return "$csv_value_" + index;
    }

    private String[] nextFields(boolean includeRaw) {
        try {
            var row = pending == null ? rows.next() : pending;
            pending = null;
            recordNumber = row.getRecordNumber();
            if (row.size() != header.size()) {
                throw new IOException("CSV record " + row.getRecordNumber() + " has " + row.size()
                        + " columns; expected " + header.size() + ".");
            }
            var raw = row.values().clone();
            var normalized = text == null ? raw : normalize(row, raw);
            if (!includeRaw) return normalized;
            var result = java.util.Arrays.copyOf(raw, raw.length * 2);
            System.arraycopy(normalized, 0, result, raw.length, raw.length);
            return result;
        } catch (UncheckedIOException failure) {
            throw new UncheckedIOException(readFailure(failure.getCause()));
        } catch (IOException failure) {
            throw new UncheckedIOException(readFailure(failure));
        }
    }

    private String[] normalize(CSVRecord row, String[] raw) throws IOException {
        long start = row.getCharacterPosition();
        text.discardBefore(start);
        var candidates = java.util.Arrays.stream(raw).filter(value -> value != null && options.nullValues().contains(value))
                .distinct().toList();
        if (candidates.isEmpty()) return raw;
        pending = rows.hasNext() ? rows.next() : null;
        long end = pending == null ? text.end() : pending.getCharacterPosition();
        String record = text.slice(start, end);
        var normalized = raw.clone();
        // Commons CSV tracks quoting internally and exposes one quote-sensitive nullString
        // per parse. Recheck only the markers present in this record using that facility.
        for (String marker : candidates) {
            try (var check = CSVParser.parse(record, format.builder().setNullString(marker).get())) {
                var match = check.iterator().next();
                for (int i = 0; i < raw.length; i++) {
                    if (marker.equals(raw[i]) && match.get(i) == null) normalized[i] = null;
                }
            }
        }
        return normalized;
    }

    private IOException readFailure(IOException failure) {
        return failure instanceof CharacterCodingException coding ? decodingFailure(coding)
                : new IOException("Invalid CSV " + path + ". " + failure.getMessage(), failure);
    }

    private IOException decodingFailure(CharacterCodingException failure) {
        return new IOException("CSV input " + path + " cannot be decoded as " + options.encoding() + ".", failure);
    }

    @Override public void close() throws IOException {
        parser.close();
    }

    /** Retains the current record and the parser's read-ahead only when markers are in use. */
    private static final class RecordText extends FilterReader {
        private final StringBuilder buffer = new StringBuilder();
        private long offset;

        RecordText(Reader reader) { super(reader); }

        @Override public int read() throws IOException {
            int value = super.read();
            if (value >= 0) buffer.append((char) value);
            return value;
        }

        @Override public int read(char[] chars, int start, int count) throws IOException {
            int read = super.read(chars, start, count);
            if (read > 0) buffer.append(chars, start, read);
            return read;
        }

        long end() { return offset + buffer.length(); }

        String slice(long start, long end) {
            return buffer.substring(Math.toIntExact(start - offset), Math.toIntExact(end - offset));
        }

        void discardBefore(long position) {
            if (position - offset >= 8192) {
                buffer.delete(0, Math.toIntExact(position - offset));
                offset = position;
            }
        }
    }
}
