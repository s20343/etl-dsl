package com.etldsl.backend;

import com.etldsl.ir.Plan;
import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Resolves one local input selection without opening any data records. */
public record SourceFiles(Path directory, String suffix, Pattern pattern, String description) {
    public static SourceFiles resolve(Path base, Plan.Endpoint endpoint) {
        var format = endpoint.format();
        var suffix = "." + format.name().toLowerCase(Locale.ROOT);
        var location = endpoint.location();
        if (endpoint.fileSelection() == Plan.FileSelection.DIRECTORY) {
            return new SourceFiles(base.resolve(location).toAbsolutePath().normalize(), suffix, Pattern.compile(".*", Pattern.DOTALL),
                    format + " DIRECTORY '" + location + "'");
        }
        int fileName = location.lastIndexOf('/') + 1;
        var directory = base.resolve(location.substring(0, fileName)).toAbsolutePath().normalize();
        var pattern = Arrays.stream(location.substring(fileName).split("\\*", -1))
                .map(Pattern::quote).collect(Collectors.joining(".*"));
        return new SourceFiles(directory, suffix, Pattern.compile(pattern, Pattern.DOTALL), format + " pattern '" + location + "'");
    }

    public boolean matches(Path fileName) {
        var name = fileName.toString();
        return name.toLowerCase(Locale.ROOT).endsWith(suffix) && pattern.matcher(name).matches();
    }

    List<Path> discover() throws IOException {
        var candidates = new ArrayList<Path>();
        try {
            if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Expected an accessible directory at " + directory + ".");
            }
            try (var entries = Files.newDirectoryStream(directory, entry -> matches(entry.getFileName()))) {
                entries.forEach(candidates::add);
            }
            candidates.sort(Comparator.comparing(path -> path.getFileName().toString()));
            var files = new ArrayList<Path>();
            var fileKeys = new HashSet<Object>();
            var filesBySize = new HashMap<Long, List<Path>>();
            for (var candidate : candidates) {
                var attributes = Files.readAttributes(candidate, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!attributes.isRegularFile()) continue;
                if (!Files.isReadable(candidate)) throw new IOException("Cannot read " + candidate + ".");
                var key = attributes.fileKey();
                if (key == null) {
                    // Some platforms omit file keys. Only files of the same size can be hard links.
                    var sameSize = filesBySize.computeIfAbsent(attributes.size(), size -> new ArrayList<>());
                    boolean duplicate = false;
                    for (var other : sameSize) {
                        if (Files.isSameFile(candidate, other)) {
                            duplicate = true;
                            break;
                        }
                    }
                    if (duplicate) continue;
                    sameSize.add(candidate);
                } else if (!fileKeys.add(key)) continue;
                files.add(candidate);
            }
            if (files.isEmpty()) throw new IOException("No matching regular files in " + directory + ".");
            return List.copyOf(files);
        } catch (DirectoryIteratorException | IOException failure) {
            throw new IOException(description + ". " + failure.getMessage(), failure);
        }
    }
}
