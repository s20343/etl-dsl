package com.etldsl.web;

import com.etldsl.ast.Ast;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.ExecutionSummary;
import com.etldsl.backend.PipelineApplication;
import com.etldsl.ir.PipelineGraph;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.stereotype.Service;
import static com.etldsl.web.ApiModels.*;

@Service
final class PipelineService {
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern(TypeValues.TIMESTAMP_FORMAT, Locale.ROOT);
    private final Workspace workspace;
    private final DatabaseEnvironment database;
    private final EngineRuntimes engines;
    private final ApiErrors errors;
    private final ReentrantLock pipelineLock = new ReentrantLock();

    record Result<T>(int status, T body) {}

    PipelineService(Workspace workspace, DatabaseEnvironment database, EngineRuntimes engines, ApiErrors errors) {
        this.workspace = workspace;
        this.database = database;
        this.engines = engines;
        this.errors = errors;
    }

    @FunctionalInterface interface Operation<T> { T run() throws Exception; }

    <T> T exclusive(Operation<T> operation) throws Exception {
        if (!pipelineLock.tryLock()) {
            throw new ApiFailure(409, "PIPELINE_BUSY", "Another pipeline request is active. Retry when it finishes.");
        }
        try {
            return operation.run();
        } finally {
            pipelineLock.unlock();
        }
    }

    Result<Validation> validate(PipelineRequest request) throws Exception {
        return exclusive(() -> {
            String pipeline = null;
            try {
                var program = PipelineApplication.parse(request.source());
                pipeline = text(program.name());
                var plan = compile(request, program, context(request));
                engines.using(request.backend(), backend -> PipelineApplication.checked(plan, backend));
                return new Result<>(200, new Validation(true, pipeline, text(request.backend()),
                        request.backend() == null ? null : true, List.of()));
            } catch (Exception failure) {
                var error = errors.classify(failure, null);
                Boolean compatible = error.diagnostic().category().equals("BACKEND_COMPATIBILITY") ? false : null;
                return new Result<>(error.status(), new Validation(false, pipeline, text(request.backend()), compatible,
                        List.of(error.diagnostic())));
            }
        });
    }

    Schemas schemas(PipelineRequest request) throws Exception {
        return exclusive(() -> {
            var plan = checked(request);
            var datasets = request.dataset() == null ? PipelineApplication.datasets(plan)
                    : List.of(PipelineApplication.dataset(plan, request.dataset()));
            var graph = PipelineGraph.from(plan);
            var nodes = new LinkedHashMap<String, PipelineGraph.Node>();
            graph.nodes().stream().filter(node -> node.kind() != PipelineGraph.Kind.DESTINATION)
                    .forEach(node -> nodes.put(node.label(), node));
            return new Schemas(text(plan.name()), datasets.stream().map(dataset -> {
                var node = nodes.get(dataset.name());
                return new Dataset(text(dataset.name()), node.kind().name(), node.operation(), columns(dataset.schema()));
            }).toList());
        });
    }

    Graph graph(PipelineRequest request) throws Exception {
        return exclusive(() -> {
            var graph = PipelineGraph.from(checked(request));
            var nodes = graph.nodes().stream().map(node -> new Node(node.id(), text(node.label()),
                    node.kind().name(), node.operation(), columns(node.schema()))).toList();
            var edges = graph.nodes().stream().flatMap(node -> node.inputs().stream()
                    .map(input -> new Edge(input, node.id()))).toList();
            return new Graph(text(graph.name()), nodes, edges);
        });
    }

    Preview preview(PipelineRequest request) throws Exception {
        require(request.backend(), "backend");
        require(request.dataset(), "dataset");
        return exclusive(() -> {
            var context = context(request);
            var plan = compile(request, PipelineApplication.parse(request.source()), context);
            var dataset = PipelineApplication.dataset(plan, request.dataset());
            int limit = request.limit() == null ? 10 : request.limit();
            return engines.using(request.backend(), backend -> {
                var rows = PipelineApplication.preview(backend, plan, context, dataset, limit)
                        .stream().map(row -> cells(dataset.schema(), row)).toList();
                return new Preview(text(plan.name()), text(dataset.name()), backend.name(), columns(dataset.schema()),
                        rows, rows.size(), List.of());
            });
        });
    }

    Result<Execution> execute(PipelineRequest request) throws Exception {
        require(request.backend(), "backend");
        return exclusive(() -> {
            var context = context(request);
            var plan = compile(request, PipelineApplication.parse(request.source()), context);
            return engines.using(request.backend(), backend -> {
                PipelineApplication.checked(plan, backend);
                var summary = new ExecutionSummary(plan);
                long started = System.nanoTime();
                try {
                    PipelineApplication.execute(backend, plan, context, summary);
                    return new Result<>(200, execution(plan, backend.name(), summary, started, context, null));
                } catch (Exception failure) {
                    var error = errors.classify(failure, summary);
                    return new Result<>(error.status(), execution(plan, backend.name(), summary, started, context, error.diagnostic()));
                }
            });
        });
    }

    private Execution execution(Plan plan, String backend, ExecutionSummary summary, long started,
                                ExecutionContext context, Diagnostic failure) {
        var quality = new LinkedHashMap<String, Quality>();
        summary.quality().forEach((name, value) -> quality.put(text(name),
                new Quality(count(value.accepted()), count(value.rejected()), count(value.skipped()))));
        var destinations = summary.destinations().stream().map(destination -> {
            var output = destination.output();
            var endpoint = output.endpoint();
            boolean postgres = endpoint.format() == Plan.Format.POSTGRESQL;
            var location = postgres ? endpoint.location() : workspace.relative(context.filePath(endpoint));
            return new Destination(text(output.dataset()), endpoint.format().name(), text(location),
                    postgres ? output.mode().name() : null, destination.publication().name(), count(destination.records()));
        }).toList();
        return new Execution(text(plan.name()), backend, failure == null ? "SUCCESS" : "FAILED",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), counts(summary.sources()), counts(summary.stages()),
                quality, destinations, failure == null ? List.of() : List.of(failure));
    }

    private Map<String, String> counts(Map<String, Long> measured) {
        var result = new LinkedHashMap<String, String>();
        measured.forEach((name, value) -> result.put(text(name), count(value)));
        return result;
    }

    private String count(Long value) { return value == null ? null : value.toString(); }

    private Plan checked(PipelineRequest request) throws Exception {
        var plan = compile(request, PipelineApplication.parse(request.source()), context(request));
        return engines.using(request.backend(), backend -> PipelineApplication.checked(plan, backend));
    }

    private Plan compile(PipelineRequest request, Ast.Program program, ExecutionContext context) {
        database.preflight(program);
        return PipelineApplication.compile(program, context, parameters(request),
                bound -> workspace.preflight(context.sourceDirectory(), bound));
    }

    private ExecutionContext context(PipelineRequest request) {
        Path base = workspace.base(request.baseDirectory());
        return new ExecutionContext(base, workspace.root(), database.values());
    }

    private Map<String, String> parameters(PipelineRequest request) {
        var parsed = new LinkedHashMap<String, String>();
        if (request.parameters() != null) request.parameters().forEach((name, value) -> {
            if (!name.matches("[A-Za-z_][A-Za-z_0-9]*") || value != null && !value.isNull() && !value.isTextual()) {
                throw new ApiFailure(400, "INVALID_PARAMETER", "Parameters use DSL identifiers and JSON strings or null.");
            }
            parsed.put(name, value == null || value.isNull() ? null : value.textValue());
        });
        return parsed;
    }

    private void require(String value, String field) {
        if (value == null || value.isBlank()) throw new ApiFailure(400, "INVALID_REQUEST", "Supply the " + field + " field.");
    }

    private List<Column> columns(Schema schema) {
        return schema.fields().stream().map(field -> {
            var type = field.type();
            Integer scale = switch (type.kind()) {
                case DECIMAL -> type.scale();
                case TIMESTAMP -> Type.TIMESTAMP_SCALE;
                default -> null;
            };
            return new Column(text(field.name()), type.toString(), type.kind().name(),
                    type.isDecimal() ? type.precision() : null, scale,
                    type.length() == 0 ? null : type.length());
        }).toList();
    }

    private List<Object> cells(Schema schema, Object[] row) {
        var cells = new ArrayList<Object>(row.length);
        for (int i = 0; i < row.length; i++) {
            var value = row[i];
            var type = schema.fields().get(i).type();
            cells.add(value == null ? null : switch (type.kind()) {
                case STRING -> text(value.toString());
                case INTEGER -> ((Number) value).intValue();
                case BOOLEAN -> value;
                case LONG, DATE -> value.toString();
                case DECIMAL -> ((BigDecimal) value).toPlainString();
                case TIMESTAMP -> value instanceof LocalDateTime timestamp ? timestamp.format(TIMESTAMP) : value.toString();
            });
        }
        return cells;
    }

    private String text(String value) { return database.redactor().redactValues(value); }
}
