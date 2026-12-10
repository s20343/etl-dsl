package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

public record ExecutionContext(Path sourceDirectory, Path artifactDirectory, PgSettings postgres) {
    public Schema inferSchema(Plan.Endpoint source, Map<String, Type> overrides) throws IOException {
        return switch (source.format()) {
            case CSV -> CsvSchema.infer(csvPath(source), overrides);
            case POSTGRESQL -> postgres.inferSchema(source.location(), overrides);
        };
    }

    public Path csvPath(Plan.Endpoint endpoint) {
        return sourceDirectory.resolve(endpoint.location()).toAbsolutePath().normalize();
    }

    /** Unused declarations still get type-checked, but only requested outputs are executed. */
    public static List<Plan.Dataset> requiredDatasets(Plan plan) {
        var required = new HashSet<String>();
        plan.outputs().forEach(output -> required.add(output.dataset()));
        var ordered = new ArrayList<Plan.Dataset>();
        for (var dataset : plan.datasets().reversed()) {
            if (required.contains(dataset.name())) {
                ordered.add(dataset);
                required.addAll(dataset.inputs());
            }
        }
        return List.copyOf(ordered.reversed());
    }

    public void checkFiles(Plan plan, boolean execution) throws IOException {
        var inputs = new ArrayList<Path>();
        for (var dataset : requiredDatasets(plan)) {
            if (dataset instanceof Plan.Source source && source.endpoint().format() == Plan.Format.CSV) {
                var path = csvPath(source.endpoint());
                if (execution) checkHeader(path, source.schema().names());
                inputs.add(path);
            }
        }
        var outputs = new ArrayList<Path>();
        for (var output : plan.outputs()) {
            if (output.endpoint().format() != Plan.Format.CSV) continue;
            var path = csvPath(output.endpoint());
            for (var input : inputs) {
                if (sameFile(path, input)) throw new IOException("CSV output would replace an input: " + path);
            }
            for (var other : outputs) {
                if (sameFile(path, other)) throw new IOException("CSV outputs share the same path: " + path);
            }
            if (Files.isDirectory(path) || Files.isSymbolicLink(path)) {
                throw new IOException("CSV output must be a regular file path: " + path);
            }
            outputs.add(path);
        }
    }

    private void checkHeader(Path path, List<String> expected) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("CSV input does not exist: " + path);
        // The grammar only permits identifier characters in column names, so the header
        // can contain neither embedded commas nor embedded newlines.
        try (var reader = Files.newBufferedReader(path)) {
            var header = reader.readLine();
            if (header != null && header.startsWith("\uFEFF")) header = header.substring(1);
            var actual = header == null ? List.of() : java.util.Arrays.stream(header.split(",", -1))
                    .map(name -> name.matches("\"[A-Za-z_][A-Za-z0-9_]*\"") ? name.substring(1, name.length() - 1) : name)
                    .toList();
            if (!expected.equals(actual)) {
                throw new IOException("CSV header for " + path + " must be " + expected + ", got " + actual + ".");
            }
        }
    }

    private boolean sameFile(Path first, Path second) throws IOException {
        if (first.equals(second)) return true;
        if (Files.exists(first) && Files.exists(second)) return Files.isSameFile(first, second);
        if (first.getParent() != null && second.getParent() != null
                && first.getFileName().equals(second.getFileName())
                && Files.exists(first.getParent()) && Files.exists(second.getParent())) {
            return Files.isSameFile(first.getParent(), second.getParent());
        }
        return false;
    }
}
