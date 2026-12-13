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
        return preparePostgres(plan, false);
    }

    public Plan preparePostgres(Plan plan, boolean inspectQueries) throws SQLException {
        return PgSettings.prepare(plan, environment, inspectQueries);
    }

    public Schema inferSchema(Plan.Endpoint source, Map<String, Type> overrides) throws IOException {
        return switch (source.format()) {
            case CSV -> CsvSchema.infer(filePath(source), overrides, source.csv());
            case JSON -> JsonSchema.infer(filePath(source), overrides);
            case POSTGRESQL -> source.query() ? postgres(source).inferQuery(source.location(), overrides)
                    : postgres(source).inferSchema(source.location(), overrides);
        };
    }

    public Path filePath(Plan.Endpoint endpoint) {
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
            if (dataset instanceof Plan.Source source && source.endpoint().format() != Plan.Format.POSTGRESQL) {
                var path = filePath(source.endpoint());
                if (execution && source.endpoint().format() == Plan.Format.CSV) {
                    try (var records = new CsvRecords(path, source.schema().names(), source.endpoint().csv())) {
                        // Validate the header before running either backend.
                    }
                }
                inputs.add(path);
            }
        }
        var outputs = new ArrayList<Path>();
        for (var output : plan.outputs()) {
            if (output.endpoint().format() == Plan.Format.POSTGRESQL) continue;
            String format = output.endpoint().format().name();
            var path = filePath(output.endpoint());
            for (var input : inputs) {
                if (sameFile(path, input)) throw new IOException(format + " output would replace an input: " + path);
            }
            for (var other : outputs) {
                if (sameFile(path, other)) throw new IOException("File outputs share the same path: " + path);
            }
            StagedFile.checkTarget(path, format);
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
