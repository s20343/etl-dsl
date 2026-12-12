package com.etldsl.backend;

import com.etldsl.ir.CsvOptions;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.CharacterCodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import org.apache.commons.csv.CSVFormat;

/** Writes already encoded CSV cells to a sibling file, then publishes by atomic rename. */
public final class StagedCsv extends DestinationStage {
    private final Path target;
    private final Path staged;
    private final BufferedWriter writer;
    private final CsvOptions options;

    /** Compatibility entry point for previously exported Hop pipelines. */
    public StagedCsv(String path, String header) throws IOException {
        this(path, CsvOptions.DEFAULT, List.of(), header);
    }

    public StagedCsv(String path, CsvOptions options, List<String> columns) throws IOException {
        this(path, options, columns, null);
    }

    private StagedCsv(String path, CsvOptions options, List<String> columns, String legacyHeader) throws IOException {
        target = Path.of(path);
        this.options = options;
        Files.createDirectories(target.getParent());
        staged = Files.createTempFile(target.getParent(), ".etl-csv-", ".tmp");
        try {
            writer = Files.newBufferedWriter(staged, options.charset());
            try {
                if (legacyHeader != null) {
                    writer.write(legacyHeader);
                    writer.write('\n');
                } else if (options.header()) {
                    CSVFormat.DEFAULT.builder().setDelimiter(options.delimiter()).setRecordSeparator("\n").get()
                            .printRecord(writer, columns.toArray());
                }
            } catch (IOException failure) {
                try { writer.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        } catch (IOException failure) {
            try { Files.deleteIfExists(staged); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw outputFailure(failure);
        }
    }

    @Override public void add(Object[] row) throws IOException {
        try {
            for (int i = 0; i < row.length; i++) {
                if (i > 0) writer.write(options.delimiter());
                if (row[i] != null) writer.write((String) row[i]);
            }
            writer.write('\n');
        } catch (IOException failure) {
            throw outputFailure(failure);
        }
    }

    public void copyRecords(Reader records) throws IOException {
        try {
            records.transferTo(writer);
        } catch (IOException failure) {
            throw outputFailure(failure);
        }
    }

    @Override public void publish() throws IOException {
        try {
            writer.close();
        } catch (IOException failure) {
            throw outputFailure(failure);
        }
        Files.move(staged, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private IOException outputFailure(IOException failure) {
        return failure instanceof CharacterCodingException
                ? new IOException("CSV output " + target + " cannot be encoded as " + options.encoding() + ".", failure)
                : failure;
    }

    @Override public void close() throws IOException {
        try (writer) {
            // Close before deleting the stage, also on Windows.
        } catch (IOException failure) {
            throw outputFailure(failure);
        } finally {
            Files.deleteIfExists(staged);
        }
    }
}
