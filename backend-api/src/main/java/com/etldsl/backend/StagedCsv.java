package com.etldsl.backend;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Writes already encoded CSV cells to a sibling file, then publishes by atomic rename. */
public final class StagedCsv extends DestinationStage {
    private final Path target;
    private final Path staged;
    private final BufferedWriter writer;

    public StagedCsv(String path, String header) throws IOException {
        target = Path.of(path);
        Files.createDirectories(target.getParent());
        staged = Files.createTempFile(target.getParent(), ".etl-csv-", ".tmp");
        try {
            writer = Files.newBufferedWriter(staged);
            try {
                writer.write(header);
                writer.write('\n');
            } catch (IOException failure) {
                try { writer.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        } catch (IOException failure) {
            try { Files.deleteIfExists(staged); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    @Override public void add(Object[] row) throws IOException {
        for (int i = 0; i < row.length; i++) {
            if (i > 0) writer.write(',');
            if (row[i] != null) writer.write((String) row[i]);
        }
        writer.write('\n');
    }

    @Override public void publish() throws IOException {
        writer.close();
        replace(staged, target);
    }

    public static void replace(Path staged, Path target) throws IOException {
        Files.move(staged, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    @Override public void close() throws IOException {
        try (writer) {
            // Close before deleting the stage, also on Windows.
        } finally {
            Files.deleteIfExists(staged);
        }
    }
}
