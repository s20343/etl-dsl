package com.etldsl.backend;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Owns a sibling temporary file and publishes it with an atomic rename. */
final class StagedFile implements AutoCloseable {
    private final Path target;
    private final Path temporary;
    private final String format;

    StagedFile(Path target, String format, String prefix) throws IOException {
        this.target = target.toAbsolutePath().normalize();
        this.format = format;
        checkTarget(this.target, format);
        Files.createDirectories(this.target.getParent());
        temporary = Files.createTempFile(this.target.getParent(), prefix, ".tmp");
    }

    Path temporary() { return temporary; }

    static void checkTarget(Path target, String format) throws IOException {
        if (Files.isDirectory(target) || Files.isSymbolicLink(target)) {
            throw new IOException(format + " output must be a regular file path: " + target);
        }
    }

    void publish() throws IOException {
        checkTarget(target, format);
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    @Override public void close() throws IOException { Files.deleteIfExists(temporary); }
}
