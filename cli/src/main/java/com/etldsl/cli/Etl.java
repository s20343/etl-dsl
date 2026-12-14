package com.etldsl.cli;

import com.etldsl.backend.Backend;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.ir.Plan;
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
        subcommands = {Etl.Validate.class, Etl.Explain.class, Etl.Compile.class, Etl.Run.class})
public final class Etl implements Runnable {
    @Spec CommandLine.Model.CommandSpec command;
    @Override public void run() { command.commandLine().usage(command.commandLine().getOut()); }

    public static void main(String[] args) {
        var cli = new CommandLine(new Etl());
        cli.setExecutionExceptionHandler((failure, command, parsed) -> {
            String message = failure.getMessage();
            if (failure instanceof CompilationException) {
                command.getErr().println(message);
                return 2;
            }
            if (failure instanceof CommandLine.ParameterException) {
                command.getErr().println(message);
                return 2;
            }
            command.getErr().println("Execution error: " + (message == null ? failure : message));
            return 1;
        });
        System.exit(cli.execute(args));
    }

    abstract static class SourceCommand implements Callable<Integer> {
        @Parameters(index = "0", paramLabel = "DSL_FILE", description = "Path to the .etl program.")
        Path file;

        @Option(names = "--param", paramLabel = "NAME=VALUE", description = "Override a typed pipeline parameter. Repeat for multiple values.")
        List<String> parameterValues = new ArrayList<>();

        @Option(names = "--param-null", paramLabel = "NAME", description = "Set a pipeline parameter to NULL.")
        List<String> nullParameters = new ArrayList<>();

        @Spec CommandLine.Model.CommandSpec command;

        Plan plan(ExecutionContext context) throws IOException {
            return new EtlCompiler().compile(Files.readString(file), context::inferSchema, parameters());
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

        private CommandLine.ParameterException parameterError(String message) {
            return new CommandLine.ParameterException(command.commandLine(), message);
        }

        ExecutionContext context(Path artifacts) {
            return new ExecutionContext(file.toAbsolutePath().normalize().getParent(), artifacts.toAbsolutePath().normalize(),
                    System.getenv());
        }
    }

    @Command(name = "validate", mixinStandardHelpOptions = true, description = "Check syntax and schema semantics.")
    static final class Validate extends SourceCommand {
        @Option(names = "--check-destinations", description = "Check PostgreSQL schemas and output mappings without running.")
        boolean checkDestinations;

        @Override public Integer call() throws Exception {
            var context = context(Path.of("output/hop"));
            var plan = plan(context);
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
            var plan = plan(context(Path.of("output/hop")));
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

    abstract static class BackendCommand extends SourceCommand {
        @Option(names = "--backend", required = true, paramLabel = "NAME", description = "Backend name (hop or spark).")
        String name;

        @Option(names = "--artifacts", paramLabel = "DIR", defaultValue = "output/hop",
                description = "Hop artifact directory. Default: ${DEFAULT-VALUE}.")
        Path artifacts;

        Backend backend() {
            String requested = name.toLowerCase(Locale.ROOT);
            if (!requested.equals("hop") && !requested.equals("spark")) {
                throw new CommandLine.ParameterException(command.commandLine(), "Unknown backend '" + name + "'.");
            }
            return ServiceLoader.load(Backend.class).stream().map(ServiceLoader.Provider::get)
                    .filter(candidate -> candidate.name().equals(requested)).findFirst()
                    .orElseThrow(() -> new CommandLine.ParameterException(command.commandLine(),
                            "Backend '" + name + "' is unavailable. Package with Maven and use the provided launcher."));
        }

        ExecutionContext context() {
            return context(artifacts);
        }
    }

    @Command(name = "compile", mixinStandardHelpOptions = true, description = "Generate native Hop pipeline artifacts.")
    static final class Compile extends BackendCommand {
        @Override public Integer call() throws Exception {
            if (!(backend() instanceof Backend.NativeCompiler compiler)) {
                throw new CommandLine.ParameterException(command.commandLine(),
                        "Spark supports run, but does not emit a native pipeline file. Use --backend hop for compile.");
            }
            var context = context();
            var artifact = compiler.compile(plan(context), context);
            command.commandLine().getOut().println(artifact);
            return 0;
        }
    }

    @Command(name = "run", mixinStandardHelpOptions = true, description = "Execute the pipeline using Hop or Spark.")
    static final class Run extends BackendCommand {
        @Override public Integer call() throws Exception {
            var context = context();
            var plan = plan(context);
            var backend = backend();
            backend.run(plan, context);
            command.commandLine().getOut().printf("Executed %s with %s (%d outputs).%n",
                    plan.name(), backend.name(), plan.outputs().size());
            return 0;
        }
    }
}
