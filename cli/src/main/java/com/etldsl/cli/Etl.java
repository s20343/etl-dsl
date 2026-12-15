package com.etldsl.cli;

import com.etldsl.backend.Backend;
import com.etldsl.backend.CredentialRedactor;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.ExecutionSummary;
import com.etldsl.ir.Plan;
import com.etldsl.ir.PipelineGraph;
import com.etldsl.parser.AstParser;
import com.etldsl.semantic.EtlCompiler;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.Callable;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "etl", mixinStandardHelpOptions = true, version = "etl 0.1.0-SNAPSHOT",
        description = "Compile and run schema-aware ETL pipelines.",
        subcommands = {Etl.Validate.class, Etl.Explain.class, Etl.SchemaCommand.class, Etl.Preview.class, Etl.Visualize.class,
                Etl.Compile.class, Etl.Run.class})
public final class Etl implements Runnable {
    private final CredentialRedactor credentials = new CredentialRedactor();
    @Spec CommandLine.Model.CommandSpec command;
    @Override public void run() { command.commandLine().usage(command.commandLine().getOut()); }

    public static void main(String[] args) {
        var application = new Etl();
        application.credentials.include(System.getenv("ETL_PG_PASSWORD"));
        boolean debug = java.util.Arrays.stream(args).takeWhile(argument -> !argument.equals("--"))
                .anyMatch(argument -> argument.equals("--debug") || argument.equals("--debug=true"));
        var originalOut = System.out;
        var originalErr = System.err;
        var output = new CliOutput(originalOut, application.credentials, debug);
        var errors = new CliOutput(originalErr, application.credentials, debug);
        int status;
        try {
            System.setOut(output.stream());
            System.setErr(errors.stream());
            status = application.execute(args);
        } finally {
            output.finishLine();
            errors.finishLine();
            System.setOut(originalOut);
            System.setErr(originalErr);
        }
        System.exit(status);
    }

    private int execute(String[] args) {
        var cli = new CommandLine(this);
        cli.setExecutionExceptionHandler((failure, command, parsed) ->
                CliDiagnostics.report(failure, command.getErr(), command.getCommand() instanceof SourceCommand source && source.debug));
        cli.setParameterExceptionHandler((failure, arguments) ->
                CliDiagnostics.report(failure, failure.getCommandLine().getErr(), false));
        return cli.execute(args);
    }

    abstract static class SourceCommand implements Callable<Integer> {
        @Parameters(index = "0", paramLabel = "DSL_FILE", description = "Path to the .etl program.")
        Path file;

        @Option(names = "--debug", description = "Include technical details when a command fails.")
        boolean debug;

        @Option(names = "--backend", paramLabel = "NAME", description = "Select or validate a backend (hop or spark).")
        String backendName;

        @Option(names = "--param", paramLabel = "NAME=VALUE", description = "Override a typed pipeline parameter. Repeat for multiple values.")
        List<String> parameterValues = new ArrayList<>();

        @Option(names = "--param-null", paramLabel = "NAME", description = "Set a pipeline parameter to NULL.")
        List<String> nullParameters = new ArrayList<>();

        @Spec CommandLine.Model.CommandSpec command;

        Plan plan(ExecutionContext context) throws IOException {
            var application = (Etl) command.root().userObject();
            var program = new AstParser().parse(Files.readString(file));
            var passwords = new java.util.HashSet<String>();
            passwords.add(context.environment().get("ETL_PG_PASSWORD"));
            for (var connection : program.connections()) {
                connection.properties().stream().filter(property -> property.name().equals("PASSWORD"))
                        .map(property -> context.environment().get(property.environment())).forEach(passwords::add);
            }
            passwords.remove(null);
            passwords.remove("");
            passwords.forEach(application.credentials::include);
            var overrides = parameters();
            if (this instanceof Compile && (overrides.values().stream().anyMatch(passwords::contains)
                    || program.parameters().stream().filter(parameter -> parameter.defaultValue() != null
                            && !overrides.containsKey(parameter.name()))
                            .anyMatch(parameter -> passwords.contains(parameter.defaultValue().value())))) {
                throw parameterError("A pipeline parameter contains a PostgreSQL password. Use a connection environment reference instead.");
            }
            return new EtlCompiler().compile(program, context::inferSchema, overrides);
        }

        private Map<String, String> parameters() {
            var result = new LinkedHashMap<String, String>();
            for (String assignment : parameterValues) {
                int equals = assignment.indexOf('=');
                if (equals < 1) throw parameterError("--param requires NAME=VALUE.");
                addParameter(result, assignment.substring(0, equals), assignment.substring(equals + 1));
            }
            for (String name : nullParameters) addParameter(result, name, null);
            return result;
        }

        private void addParameter(Map<String, String> values, String name, String value) {
            if (!name.matches("[A-Za-z_][A-Za-z_0-9]*")) throw parameterError("Invalid pipeline parameter name.");
            if (values.containsKey(name)) throw parameterError("Duplicate override for parameter '" + name + "'.");
            values.put(name, value);
        }

        CommandLine.ParameterException parameterError(String message) {
            return new CommandLine.ParameterException(command.commandLine(), message);
        }

        ExecutionContext context(Path artifacts) {
            return new ExecutionContext(file.toAbsolutePath().normalize().getParent(), artifacts.toAbsolutePath().normalize(),
                    System.getenv());
        }

        Backend backend(boolean required) {
            if (backendName == null && !required) return null;
            if (backendName == null) throw parameterError("Use --backend hop or --backend spark.");
            String requested = backendName.toLowerCase(Locale.ROOT);
            if (!requested.equals("hop") && !requested.equals("spark")) {
                throw parameterError("Unknown backend '" + backendName + "'. Choose hop or spark.");
            }
            return ServiceLoader.load(Backend.class).stream().map(ServiceLoader.Provider::get)
                    .filter(candidate -> candidate.name().equals(requested)).findFirst()
                    .orElseThrow(() -> parameterError("Backend '" + requested
                            + "' is unavailable. Package with Maven and use the provided launcher."));
        }

        Plan checkedPlan(ExecutionContext context, Backend backend) throws IOException {
            var compiled = plan(context);
            if (backend != null) backend.validatePlan(compiled);
            return compiled;
        }

        List<Plan.Dataset> declaredDatasets(Plan plan) {
            return plan.datasets().stream().filter(dataset -> !dataset.name().startsWith("$")).toList();
        }

        Plan.Dataset dataset(Plan plan, String name) {
            var available = declaredDatasets(plan);
            return available.stream().filter(dataset -> dataset.name().equals(name)).findFirst()
                    .orElseThrow(() -> parameterError("Unknown dataset '" + name + "'.\nAvailable datasets: "
                            + String.join(", ", available.stream().map(Plan.Dataset::name).toList())));
        }
    }

    @Command(name = "validate", mixinStandardHelpOptions = true, description = "Check syntax and schema semantics.")
    static final class Validate extends SourceCommand {
        @Option(names = "--check-destinations", description = "Check PostgreSQL schemas and output mappings without running.")
        boolean checkDestinations;

        @Override public Integer call() throws Exception {
            var context = context(Path.of("output/hop"));
            var plan = checkedPlan(context, backend(false));
            if (checkDestinations) {
                context.checkFiles(plan, false);
                context.preparePostgres(plan, true);
            }
            command.commandLine().getOut().printf("%s is valid (%d datasets, %d outputs).%n",
                    plan.name(), plan.datasets().size(), plan.outputs().size());
            return 0;
        }
    }

    @Command(name = "explain", mixinStandardHelpOptions = true, description = "Print the framework-independent plan.")
    static final class Explain extends SourceCommand {
        @Override public Integer call() throws IOException {
            var plan = checkedPlan(context(Path.of("output/hop")), backend(false));
            var out = command.commandLine().getOut();
            out.println("PIPELINE " + plan.name());
            for (var dataset : plan.datasets()) {
                var operator = switch (dataset) {
                    case Plan.Source source -> "SOURCE " + source.endpoint()
                            + (source.formats().isEmpty() ? "" : " FORMATS " + source.formats());
                    case Plan.Filter filter -> "FILTER " + filter.predicate();
                    case Plan.Validate validation -> "VALIDATE " + validation.rules();
                    case Plan.Projection projection -> "PROJECT " + projection.selections();
                    case Plan.Rejected rejected -> "REJECTED ROWS OF " + rejected.owner();
                    case Plan.Quality quality -> "QUALITY " + quality.breakdown();
                    case Plan.Profile profile -> "PROFILE " + profile.columns();
                    case Plan.Distinct ignored -> "DISTINCT";
                    case Plan.Deduplicate dedup -> "DEDUPLICATE " + dedup.keys() + " ORDER BY " + dedup.order();
                    case Plan.Union union -> union.all() ? "UNION ALL" : "UNION";
                    case Plan.Sort sort -> "SORT BY " + sort.order();
                    case Plan.Limit limit -> "LIMIT " + limit.count();
                    case Plan.Join join -> join.kind() + " JOIN " + join.keys();
                    case Plan.Lookup lookup -> "LOOKUP " + lookup.keys() + " RETURN " + lookup.columns()
                            + " ON UNMATCHED " + lookup.unmatched() + " ON DUPLICATE " + (lookup.order() == null ? "FAIL"
                            : "FIRST BY " + lookup.order().column() + (lookup.order().descending() ? " DESC" : " ASC"));
                    case Plan.Group group -> "GROUP " + group.keys() + " " + group.aggregates();
                };
                if (dataset instanceof Plan.Recoverable stage && stage.errors().recovers()) {
                    operator += " ON ERROR " + stage.errors().action()
                            + (stage.errors().rejected() == null ? "" : " TO " + stage.errors().rejected());
                    var threshold = stage.errors().threshold();
                    if (threshold != null) {
                        operator += " MAX ERRORS " + threshold.limit().toPlainString() + (threshold.percent() ? " PERCENT" : "");
                    }
                }
                out.printf("  %s <- %s %s%n    %s%n", dataset.name(), dataset.inputs(), operator, dataset.schema().fields());
            }
            for (var output : plan.outputs()) {
                out.printf("  OUTPUT %s -> %s%s%s%s%s%n", output.dataset(), output.endpoint(),
                        output.endpoint().format() == Plan.Format.POSTGRESQL ? " MODE " + output.mode() : "",
                        output.keys().isEmpty() ? "" : " KEY (" + String.join(", ", output.keys()) + ")",
                        output.createIfMissing() ? " CREATE IF NOT EXISTS" : "",
                        output.endpoint().format() == Plan.Format.POSTGRESQL ? " BATCH SIZE " + output.batchSize() : "");
            }
            return 0;
        }
    }

    @Command(name = "schema", mixinStandardHelpOptions = true, description = "Show compiled dataset schemas.")
    static final class SchemaCommand extends SourceCommand {
        @Option(names = "--dataset", paramLabel = "NAME", description = "Show only the named dataset.")
        String selection;

        @Override public Integer call() throws IOException {
            var plan = checkedPlan(context(Path.of("output/hop")), backend(false));
            var out = command.commandLine().getOut();
            var datasets = selection == null ? declaredDatasets(plan) : List.of(dataset(plan, selection));
            for (var dataset : datasets) {
                out.println(dataset.name());
                for (var field : dataset.schema().fields()) {
                    out.printf("  %s  %s%n", field.name(), field.type());
                }
            }
            return 0;
        }
    }

    @Command(name = "preview", mixinStandardHelpOptions = true, description = "Display a sample from one dataset.")
    static final class Preview extends SourceCommand {
        @Option(names = "--dataset", required = true, paramLabel = "NAME", description = "Dataset to preview.")
        String selection;

        @Option(names = "--limit", defaultValue = "10", description = "Maximum displayed rows (default 10).")
        int limit;

        @Override public Integer call() throws Exception {
            if (limit < 1) throw parameterError("Preview limit must be a positive integer.");
            var context = context(Path.of("output/hop"));
            var backend = backend(true);
            var plan = plan(context);
            var selected = dataset(plan, selection);
            backend.validatePlan(ExecutionContext.forPreview(plan, selected));
            PreviewTable.print(command.commandLine().getOut(), selected,
                    backend.preview(plan, context, selected, limit), limit);
            return 0;
        }
    }

    @Command(name = "visualize", mixinStandardHelpOptions = true, description = "Write a standalone pipeline graph.")
    static final class Visualize extends SourceCommand {
        @Option(names = "--output", required = true, paramLabel = "HTML_FILE")
        Path output;

        @Override public Integer call() throws IOException {
            var context = context(Path.of("output/hop"));
            var graph = checkedPlan(context, backend(false));
            var credentials = ((Etl) command.root().userObject()).credentials;
            context.publishVisualization(file, graph, output, GraphHtml.render(PipelineGraph.from(graph), credentials::redact));
            command.commandLine().getOut().println(output.toAbsolutePath().normalize());
            return 0;
        }
    }

    abstract static class BackendCommand extends SourceCommand {
        @Option(names = "--artifacts", paramLabel = "DIR", defaultValue = "output/hop",
                description = "Hop artifact directory. Default: ${DEFAULT-VALUE}.")
        Path artifacts;

        ExecutionContext context() {
            return context(artifacts);
        }
    }

    @Command(name = "compile", mixinStandardHelpOptions = true, description = "Generate native Hop pipeline artifacts.")
    static final class Compile extends BackendCommand {
        @Override public Integer call() throws Exception {
            var compiler = backend(true).nativeCompiler();
            var context = context();
            var artifact = compiler.compile(checkedPlan(context, compiler), context);
            command.commandLine().getOut().println(artifact);
            return 0;
        }
    }

    @Command(name = "run", mixinStandardHelpOptions = true, description = "Execute the pipeline using Hop or Spark.")
    static final class Run extends BackendCommand {
        @Override public Integer call() throws Exception {
            var context = context();
            var backend = backend(true);
            var plan = checkedPlan(context, backend);
            var out = command.commandLine().getOut();
            var summary = new ExecutionSummary(plan);
            long started = System.nanoTime();
            boolean success = false;
            try {
                backend.run(plan, context, summary);
                success = true;
            } finally {
                RunSummary.print(out, plan, backend.name(), summary, success, System.nanoTime() - started);
            }
            out.printf("Executed %s with %s (%d outputs).%n", plan.name(), backend.name(), plan.outputs().size());
            return 0;
        }
    }
}
