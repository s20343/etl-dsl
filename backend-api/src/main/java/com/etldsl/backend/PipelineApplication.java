package com.etldsl.backend;

import com.etldsl.ast.Ast;
import com.etldsl.ir.Plan;
import com.etldsl.parser.AstParser;
import com.etldsl.semantic.EtlCompiler;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Entry points shared by the CLI and other application adapters. */
public final class PipelineApplication {
    private PipelineApplication() {}

    public static Ast.Program parse(String source) { return new AstParser().parse(source); }

    public static Plan compile(Ast.Program program, ExecutionContext context, Map<String, String> parameters) {
        return new EtlCompiler().compile(program, context::inferSchema, parameters);
    }

    public static Plan compile(Ast.Program program, ExecutionContext context, Map<String, String> parameters,
                               Consumer<EtlCompiler.BoundEndpoint> preflight) {
        return new EtlCompiler().compile(program, context::inferSchema, parameters, preflight);
    }

    public static Plan checked(Plan plan, Backend backend) {
        if (backend != null) backend.validatePlan(plan);
        return plan;
    }

    public static List<Plan.Dataset> datasets(Plan plan) {
        return plan.datasets().stream().filter(dataset -> !dataset.name().startsWith("$")).toList();
    }

    public static Plan.Dataset dataset(Plan plan, String name) {
        var available = datasets(plan);
        return available.stream().filter(dataset -> dataset.name().equals(name)).findFirst()
                .orElseThrow(() -> new UnknownDataset("Unknown dataset '" + name + "'.\nAvailable datasets: "
                        + String.join(", ", available.stream().map(Plan.Dataset::name).toList())));
    }

    public static List<Object[]> preview(Backend backend, Plan plan, ExecutionContext context,
                                         Plan.Dataset dataset, int limit) throws Exception {
        backend.validatePlan(ExecutionContext.forPreview(plan, dataset));
        return backend.preview(plan, context, dataset, limit);
    }

    public static void execute(Backend backend, Plan plan, ExecutionContext context, ExecutionSummary summary)
            throws Exception {
        backend.run(plan, context, summary);
    }

    public static final class UnknownDataset extends IllegalArgumentException {
        private UnknownDataset(String message) { super(message); }
    }
}
