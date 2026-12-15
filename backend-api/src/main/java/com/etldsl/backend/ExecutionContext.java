package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

public final class ExecutionContext {
    private final Path sourceDirectory;
    private final Path artifactDirectory;
    private final Map<String, String> environment;
    private final Map<Plan.Endpoint, List<Path>> selections = new HashMap<>();

    public ExecutionContext(Path sourceDirectory, Path artifactDirectory, Map<String, String> environment) {
        this.sourceDirectory = sourceDirectory;
        this.artifactDirectory = artifactDirectory;
        this.environment = environment;
    }

    public Path sourceDirectory() { return sourceDirectory; }
    public Path artifactDirectory() { return artifactDirectory; }
    public Map<String, String> environment() { return environment; }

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
            case CSV -> CsvSchema.infer(inputFiles(source), overrides, source.csv());
            case JSON -> JsonSchema.infer(inputFiles(source), overrides);
            case POSTGRESQL -> source.query() ? postgres(source).inferQuery(source.location(), overrides)
                    : postgres(source).inferSchema(source.location(), overrides);
        };
    }

    public Path filePath(Plan.Endpoint endpoint) {
        return sourceDirectory.resolve(endpoint.location()).toAbsolutePath().normalize();
    }

    public void publishVisualization(Path program, Plan plan, Path output, String html) throws IOException {
        var target = output.toAbsolutePath().normalize();
        if (sameFile(target, program.toAbsolutePath().normalize())) {
            throw new IOException("Visualization output would replace the DSL program: " + target);
        }
        for (var dataset : plan.datasets()) {
            if (dataset instanceof Plan.Source source && source.endpoint().format() != Plan.Format.POSTGRESQL) {
                var endpoint = source.endpoint();
                boolean matches;
                if (endpoint.multipleFiles()) {
                    var selection = SourceFiles.resolve(sourceDirectory, endpoint);
                    matches = target.getParent() != null && target.getFileName() != null
                            && selection.matches(target.getFileName()) && sameFile(target.getParent(), selection.directory());
                } else {
                    matches = sameFile(target, filePath(endpoint));
                }
                if (matches) throw new IOException("Visualization output would replace a pipeline input: " + target);
            }
        }
        for (var destination : plan.outputs()) {
            var endpoint = destination.endpoint();
            if (endpoint.format() != Plan.Format.POSTGRESQL && sameFile(target, filePath(endpoint))) {
                throw new IOException("Visualization output would replace a pipeline destination: " + target);
            }
        }
        try (var stage = new StagedFile(target, "Visualization", ".etl-graph-")) {
            Files.writeString(stage.temporary(), html);
            stage.publish();
        }
    }

    private List<Path> inputFiles(Plan.Endpoint endpoint) throws IOException {
        if (!endpoint.multipleFiles()) return List.of(filePath(endpoint));
        var files = selections.get(endpoint);
        if (files == null) {
            files = SourceFiles.resolve(sourceDirectory, endpoint).discover();
            selections.put(endpoint, files);
        }
        return files;
    }

    public List<String> inputPaths(Plan.Endpoint endpoint) {
        try {
            return inputFiles(endpoint).stream().map(Path::toString).toList();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure.getMessage(), failure);
        }
    }

    /** A preview plan already contains only the selected branch and carries no destinations. */
    public static List<Plan.Dataset> requiredDatasets(Plan plan) {
        if (plan.outputs().isEmpty()) return plan.datasets();
        var required = new HashSet<String>();
        plan.outputs().forEach(output -> required.add(output.dataset()));
        return upstream(plan, required);
    }

    public static Plan forPreview(Plan plan, Plan.Dataset selected) {
        var required = new HashSet<String>();
        required.add(selected.name());
        return new Plan(plan.name(), upstream(plan, required), List.of());
    }

    private static List<Plan.Dataset> upstream(Plan plan, HashSet<String> required) {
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
        var multi = new ArrayList<SourceFiles>();
        for (var dataset : requiredDatasets(plan)) {
            if (dataset instanceof Plan.Source source && source.endpoint().format() != Plan.Format.POSTGRESQL) {
                var endpoint = source.endpoint();
                if (endpoint.multipleFiles()) multi.add(SourceFiles.resolve(sourceDirectory, endpoint));
                for (var path : inputFiles(endpoint)) {
                    if (execution && endpoint.format() == Plan.Format.CSV) {
                        try (var records = new CsvRecords(path, source.schema().names(), endpoint.csv())) {
                            // Validate each header before running either backend.
                        }
                    }
                    inputs.add(path);
                }
            }
        }
        var outputs = new ArrayList<Path>();
        for (var output : plan.outputs()) {
            if (output.endpoint().format() == Plan.Format.POSTGRESQL) continue;
            String format = output.endpoint().format().name();
            var path = filePath(output.endpoint());
            for (var selection : multi) {
                if (path.getFileName() != null && path.getParent() != null && selection.matches(path.getFileName())
                        && sameFile(path.getParent(), selection.directory())) {
                    throw new IOException(format + " output matches an input selection (" + selection.description() + "): " + path);
                }
            }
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
