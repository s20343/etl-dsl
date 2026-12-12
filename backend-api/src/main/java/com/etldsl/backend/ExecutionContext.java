package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

public record ExecutionContext(Path sourceDirectory, Path artifactDirectory, Map<String, String> environment) {
    @Override public String toString() {
        return "ExecutionContext[sourceDirectory=" + sourceDirectory + ", artifactDirectory=" + artifactDirectory + "]";
    }

    public PgSettings postgres(Plan.Endpoint endpoint) {
        return PgSettings.fromEnvironment(environment, endpoint.connection());
    }

    public Plan preparePostgres(Plan plan) throws SQLException {
        return PgSettings.prepare(plan, environment);
    }

    public Schema inferSchema(Plan.Endpoint source, Map<String, Type> overrides) throws IOException {
        return switch (source.format()) {
            case CSV -> CsvSchema.infer(csvPath(source), overrides, source.csv());
            case POSTGRESQL -> postgres(source).inferSchema(source.location(), overrides);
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
                if (execution) {
                    try (var records = new CsvRecords(path, source.schema().names(), source.endpoint().csv())) {
                        // Validate the header before running either backend.
                    }
                }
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
