package com.etldsl.web;

import com.etldsl.backend.JsonInput;
import com.etldsl.backend.SourceFiles;
import com.etldsl.diagnostics.Position;
import com.etldsl.ir.Plan;
import com.etldsl.semantic.EtlCompiler.BoundEndpoint;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
final class Workspace {
    static final int MAX_DATASET_BYTES = 10 * 1024 * 1024;
    static final String DATASET_UPLOAD_PATH = "/workspace/datasets";
    private static final int LIST_LIMIT = 500;
    private static final int LIST_DEPTH = 8;
    private final Path root;

    Workspace(@Value("${etl.web.workspace:output/web-workspace}") String configuredRoot) throws IOException {
        var path = Path.of(configuredRoot).toAbsolutePath().normalize();
        Files.createDirectories(path);
        root = path.toRealPath();
    }

    record FileEntry(String path, String kind) {}
    record Example(String path, String baseDirectory, String source) {}
    record Listing(List<FileEntry> files, boolean truncated) {}

    Path root() { return root; }

    FileEntry uploadDataset(String filename, InputStream input) throws IOException {
        if (filename.isBlank() || filename.length() > 150 || !filename.equals(filename.strip())
                || filename.chars().anyMatch(c -> "/\\:<>|\"?*".indexOf(c) >= 0 || Character.isISOControl(c))) {
            throw new ApiFailure(400, "INVALID_FILENAME", "Use a simple filename of up to 150 characters without path separators.");
        }
        safeName(filename, null);
        var target = root.resolve("datasets").resolve(filename);
        var kind = extension(target);
        if (!(kind.equals("csv") || kind.equals("json"))) {
            throw new ApiFailure(400, "UNSUPPORTED_DATASET", "Choose a .csv or .json file.");
        }

        var directory = resolve(root, "datasets", null);
        check(directory, true, false, null);
        Files.createDirectories(directory);
        check(directory, true, true, null);
        requireNewDataset(target);
        var staged = Files.createTempFile(directory, ".etl-upload-", ".tmp");
        try {
            try (var output = Files.newOutputStream(staged)) {
                var buffer = new byte[8192];
                int size = 0;
                int read;
                while ((read = input.read(buffer)) != -1) {
                    size += read;
                    if (size > MAX_DATASET_BYTES) throw datasetSizeLimit();
                    output.write(buffer, 0, read);
                }
            }
            if (kind.equals("json")) {
                try {
                    JsonInput.validateStructure(staged);
                } catch (IOException invalid) {
                    throw new ApiFailure(422, "INVALID_DATASET", "Use valid JSON with an array of flat objects and unique property names.");
                }
            }
            publishDataset(staged, target);
            return new FileEntry(relative(target), kind);
        } finally {
            Files.deleteIfExists(staged);
        }
    }

    private synchronized void publishDataset(Path staged, Path target) throws IOException {
        check(target.getParent(), true, true, null);
        requireNewDataset(target);
        try {
            Files.move(staged, target);
        } catch (FileAlreadyExistsException conflict) {
            throw datasetConflict();
        }
    }

    private void requireNewDataset(Path target) {
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) throw datasetConflict();
    }

    private static ApiFailure datasetConflict() {
        return new ApiFailure(409, "DATASET_EXISTS", "A dataset with this filename already exists. Rename your file and try again.");
    }

    static ApiFailure datasetSizeLimit() {
        return new ApiFailure(413, "REQUEST_LIMIT", "Dataset files can be up to 10 MiB.");
    }

    Path base(String location) {
        var path = resolve(root, location == null ? "." : location, null);
        check(path, true, true, null);
        return path;
    }

    void preflight(Path base, BoundEndpoint bound) {
        var endpoint = bound.endpoint();
        if (endpoint.format() == Plan.Format.POSTGRESQL) return;
        var position = bound.position();
        if (!endpoint.multipleFiles()) {
            var path = resolve(base, endpoint.location(), position);
            if (!extension(path).equals(endpoint.format().name().toLowerCase(Locale.ROOT))) {
                throw denied("Use a file extension matching the connector.", position);
            }
            check(path, false, false, position);
            return;
        }
        String selectionPath = endpoint.location();
        if (endpoint.fileSelection() == Plan.FileSelection.GLOB) {
            selectionPath = selectionPath.substring(0, selectionPath.lastIndexOf('/') + 1);
        }
        var directory = resolve(base, selectionPath, position);
        check(directory, true, true, position);
        var selection = SourceFiles.resolve(base, endpoint);
        try (var entries = Files.newDirectoryStream(directory, entry -> selection.matches(entry.getFileName()))) {
            for (var entry : entries) check(entry, false, true, position);
        } catch (IOException failure) {
            throw denied("The input directory is unavailable.", position);
        }
    }

    private Path resolve(Path base, String location, Position position) {
        try {
            if (java.io.File.separatorChar != '\\' && location.indexOf('\\') >= 0) {
                throw denied("Use forward slashes in workspace paths.", position);
            }
            String local = location.replace('\\', '/');
            if (local.startsWith("//")) throw denied("Network and device paths are outside the workspace.", position);
            Path original = Path.of(local);
            if (!original.isAbsolute() && original.getRoot() != null) {
                throw denied("Use a workspace-relative path or a fully qualified local path.", position);
            }
            // Check physical components even when normalization would erase them.
            Path current = original.isAbsolute() ? original.getRoot() : base;
            boolean entered = current.startsWith(root);
            for (var component : original) {
                String name = component.toString();
                if (name.equals(".")) continue;
                if (name.equals("..")) {
                    if (!entered || current.equals(root)) throw denied("The path leaves the workspace.", position);
                    current = current.getParent();
                    continue;
                }
                current = current.resolve(component);
                if (current.startsWith(root)) {
                    entered = true;
                    if (!current.equals(root)) {
                        safeName(name, position);
                        inspect(current, position);
                    }
                } else if (entered || !root.startsWith(current)) {
                    throw denied("The path leaves the workspace.", position);
                }
            }
            if (!current.startsWith(root)) throw denied("The path leaves the workspace.", position);
            return current;
        } catch (InvalidPathException failure) {
            throw denied("The path is invalid.", position);
        }
    }

    private void safeName(String name, Position position) {
        if (name.startsWith(".") || name.endsWith(".") || name.endsWith(" ") || name.contains(":")
                || name.codePoints().anyMatch(Character::isISOControl)
                || name.matches("(?i)(CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³]|CONIN\\$|CONOUT\\$)(\\..*)?")) {
            throw denied("Hidden, special and device paths are unavailable.", position);
        }
    }

    private BasicFileAttributes inspect(Path path, Position position) {
        try {
            var attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (attributes.isSymbolicLink() || !path.toRealPath().equals(path)
                    || !(attributes.isRegularFile() || attributes.isDirectory()) || Files.isHidden(path)) {
                throw denied("Aliases and hidden or special files are unavailable.", position);
            }
            return attributes;
        } catch (NoSuchFileException missing) {
            return null;
        } catch (IOException failure) {
            throw denied("The path cannot be safely inspected.", position);
        }
    }

    private void check(Path path, boolean directory, boolean mustExist, Position position) {
        for (var part : root.relativize(path)) safeName(part.toString(), position);
        var attributes = path.equals(root) ? null : inspect(path, position);
        if (path.equals(root) && directory) return;
        if (attributes == null && !mustExist) {
            for (var parent = path.getParent(); !parent.equals(root); parent = parent.getParent()) {
                var existing = inspect(parent, position);
                if (existing != null && !existing.isDirectory()) throw denied("An output parent must be a directory.", position);
            }
            return;
        }
        if (attributes == null || (directory ? !attributes.isDirectory() : !attributes.isRegularFile())) {
            throw denied(directory ? "Expected an available workspace directory." : "Expected a regular workspace file.", position);
        }
    }

    Listing list(boolean examplesOnly) throws IOException {
        var files = new ArrayList<FileEntry>();
        list(root, 0, examplesOnly, files);
        files.sort(Comparator.comparing(FileEntry::path));
        boolean truncated = files.size() > LIST_LIMIT;
        return new Listing(List.copyOf(files.subList(0, Math.min(LIST_LIMIT, files.size()))), truncated);
    }

    private void list(Path directory, int depth, boolean examplesOnly, List<FileEntry> results) throws IOException {
        if (depth >= LIST_DEPTH) return;
        try (var children = Files.newDirectoryStream(directory)) {
            for (var child : children) {
                if (results.size() > LIST_LIMIT) return;
                BasicFileAttributes entry;
                try {
                    safeName(child.getFileName().toString(), null);
                    entry = inspect(child, null);
                } catch (ApiFailure inaccessible) {
                    continue;
                }
                if (entry == null) continue;
                if (entry.isDirectory()) list(child, depth + 1, examplesOnly, results);
                else {
                    var kind = extension(child);
                    if (examplesOnly ? kind.equals("etl") : isWorkspaceFile(kind)) {
                        results.add(new FileEntry(relative(child), kind));
                    }
                }
            }
        }
    }

    Example example(String location) throws IOException {
        Path path = resolve(root, location, null);
        if (!extension(path).equals("etl")) throw denied("Choose a workspace .etl example.", null);
        check(path, false, true, null);
        try (var stream = Files.newInputStream(path)) {
            var bytes = stream.readNBytes(RequestBoundary.MAX_BODY + 1);
            if (bytes.length > RequestBoundary.MAX_BODY) throw new ApiFailure(413, "REQUEST_LIMIT", "The example is too large.");
            return new Example(relative(path), relative(path.getParent()), new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    Path workspaceFile(String location) {
        var path = resolve(root, location, null);
        if (!relative(path).equals(location) || !isWorkspaceFile(extension(path))) {
            throw denied("Choose a workspace CSV, JSON or ETL file.", null);
        }
        var attributes = inspect(path, null);
        if (attributes == null) throw new ApiFailure(404, "FILE_NOT_FOUND", "This workspace file is no longer available.");
        if (!attributes.isRegularFile()) throw denied("Expected a regular workspace file.", null);
        return path;
    }

    private static boolean isWorkspaceFile(String kind) {
        return kind.equals("etl") || kind.equals("csv") || kind.equals("json");
    }

    String relative(Path path) { return root.relativize(path).toString().replace('\\', '/'); }

    private static String extension(Path path) {
        if (path.getFileName() == null) return "";
        var name = path.getFileName().toString();
        return name.lastIndexOf('.') < 0 ? "" : name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
    }

    private static ApiFailure denied(String detail, Position position) {
        return new ApiFailure(403, "WORKSPACE_ACCESS", detail, position);
    }
}
