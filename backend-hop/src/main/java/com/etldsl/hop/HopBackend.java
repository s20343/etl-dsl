package com.etldsl.hop;

import com.etldsl.backend.Backend;
import com.etldsl.backend.CsvRecords;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.ExecutionSummary;
import com.etldsl.backend.PgSettings;
import com.etldsl.ir.Plan;
import com.etldsl.types.TypeValues;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.IHopLoggingEventListener;
import org.apache.hop.core.logging.LogMessage;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.core.row.IRowMeta;

public final class HopBackend implements Backend.NativeCompiler {
    static final String CONNECTION = "etl-postgres";
    static final String EXECUTION_SUMMARY = "com.etldsl.execution-summary";
    private static final String RUN_CONFIGURATION = "etl-local";

    @Override public String name() { return "hop"; }

    @Override
    public Path compile(Plan plan, ExecutionContext context) throws Exception {
        context.checkFiles(plan, false);
        initializeHop();
        var variables = variables(Map.of());
        var directory = context.artifactDirectory();
        var metadata = Files.createDirectories(directory.resolve("metadata"));
        try {
            Files.writeString(directory.resolve("project-config.json"), """
                    {
                      "metadataBaseFolder": "${PROJECT_HOME}/metadata",
                      "enforcingExecutionInHome": false
                    }
                    """, StandardOpenOption.CREATE_NEW);
        } catch (FileAlreadyExistsException existingProject) {
            // A user can compile into an existing Hop project.
        }
        var provider = new JsonMetadataProvider(Encr.getEncoder(), metadata.toString(), variables);
        configure(plan, provider);
        var pipeline = new HopPipelineBuilder(plan, context).build();
        var file = directory.resolve(plan.name() + ".hpl");
        Files.writeString(file, pipeline.getXml(variables));
        var libraries = Files.createDirectories(directory.resolve("csv-runtime"));
        var runtimeClasses = new ArrayList<Class<?>>(List.of(CsvRecords.class, TypeValues.class));
        if (usesPostgres(plan)) runtimeClasses.add(Class.forName("org.postgresql.Driver"));
        if (plan.outputs().stream().anyMatch(output -> output.endpoint().format() == Plan.Format.JSON)
                || ExecutionContext.requiredDatasets(plan).stream().anyMatch(dataset -> dataset instanceof Plan.Source source
                && source.endpoint().format() == Plan.Format.JSON)) {
            runtimeClasses.add(Class.forName("com.google.gson.stream.JsonReader"));
        }
        for (var runtime : runtimeClasses) {
            var location = Path.of(runtime.getProtectionDomain().getCodeSource().getLocation().toURI());
            if (Files.isRegularFile(location)) {
                Files.copy(location, libraries.resolve(location.getFileName()), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        return file;
    }

    @Override
    public void run(Plan plan, ExecutionContext context) throws Exception {
        run(plan, context, null);
    }

    @Override public void run(Plan plan, ExecutionContext context, ExecutionSummary summary) throws Exception {
        context.checkFiles(plan, true);
        var prepared = context.preparePostgres(plan);
        initializeHop();
        var builder = new HopPipelineBuilder(prepared, context);
        var engine = engine(prepared, context, builder.build());
        var measurements = summary == null ? List.<Counters>of() : builder.measurements().stream().map(Counters::new).toList();
        if (summary != null) {
            engine.getExtensionDataMap().put(EXECUTION_SUMMARY, summary);
            engine.addExecutionStartedListener(active -> measurements.forEach(counter ->
                    ((Pipeline) active).findRunThread(counter.measurement.transform().getName()).addRowListener(counter)));
        }
        try {
            execute(engine);
            // A stopped Hop branch may have emitted only a prefix. Report these counts after success.
            if (summary != null) measurements.forEach(counter -> counter.reportTo(summary));
        } finally {
            engine.getExtensionDataMap().remove(EXECUTION_SUMMARY);
        }
    }

    private static final class Counters extends RowAdapter {
        private final HopPipelineBuilder.Measurement measurement;
        private int reasonIndex = -1;
        private long total, invalid;

        private Counters(HopPipelineBuilder.Measurement measurement) { this.measurement = measurement; }

        @Override public void rowWrittenEvent(IRowMeta meta, Object[] row) {
            total++;
            if (measurement.reasonColumn() == null) return;
            if (reasonIndex == -1) reasonIndex = meta.indexOfValue(measurement.reasonColumn());
            if (reasonIndex >= 0 && row[reasonIndex] != null) invalid++;
        }

        private void reportTo(ExecutionSummary summary) {
            var dataset = measurement.dataset();
            if (measurement.reasonColumn() == null) summary.counted(dataset, total);
            else summary.classified((Plan.Recoverable) dataset, total, invalid);
        }
    }

    @Override public List<Object[]> preview(Plan plan, ExecutionContext context, Plan.Dataset selected, int limit) throws Exception {
        var branch = ExecutionContext.forPreview(plan, selected);
        context.checkFiles(branch, true);
        var prepared = context.preparePostgres(branch);
        initializeHop();
        var graph = new HopPipelineBuilder(prepared, context).buildPreview(selected);
        var engine = engine(prepared, context, graph.pipeline());
        var rows = new ArrayList<Object[]>();
        engine.addExecutionStartedListener(active -> ((Pipeline) active).findRunThread(graph.sink()).addRowListener(new RowAdapter() {
            @Override public void rowReadEvent(IRowMeta meta, Object[] row) {
                if (rows.size() < limit) rows.add(Arrays.copyOf(row, selected.schema().fields().size()));
            }
        }));
        execute(engine);
        return List.copyOf(rows);
    }

    private IPipelineEngine<PipelineMeta> engine(Plan prepared, ExecutionContext context, PipelineMeta pipeline) throws Exception {
        var variables = variables(connections(prepared).contains(null) ? context.environment() : Map.of());
        var provider = new MemoryMetadataProvider(Encr.getEncoder(), variables);
        configure(prepared, provider);
        var engine = PipelineEngineFactory.createPipelineEngine(variables, RUN_CONFIGURATION, provider, pipeline);
        engine.setLogLevel(LogLevel.BASIC);
        return engine;
    }

    private void execute(IPipelineEngine<?> engine) throws Exception {
        var detail = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        IHopLoggingEventListener listener = event -> {
            if (event.getMessage() instanceof LogMessage message && message.getThrowable() != null) {
                // Hop assigns its execution channel during startup.
                String channel = engine.getLogChannelId();
                if (channel.equals(message.getLogChannelId()) || LoggingRegistry.getInstance()
                        .getLogChannelChildren(channel).contains(message.getLogChannelId())) {
                    detail.compareAndSet(null, message.getThrowable());
                }
            }
        };
        var logging = HopLogStore.getAppender();
        logging.addLoggingEventListener(listener);
        try {
            engine.execute();
            engine.waitUntilFinished();
            if (engine.getErrors() != 0 || !engine.getResult().getResult()) {
                throw new Backend.ExecutionFailure("Hop execution failed with " + engine.getErrors()
                        + " errors. See the transform log above.", detail.get());
            }
        } finally {
            logging.removeLoggingEventListener(listener);
        }
    }

    private void initializeHop() throws Exception {
        System.setProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "Y");
        HopEnvironment.init();
    }

    private void configure(Plan plan, IHopMetadataProvider provider) throws Exception {
        var local = new LocalPipelineRunConfiguration();
        var plugin = LocalPipelineEngine.class.getAnnotation(PipelineEnginePlugin.class);
        local.setEnginePluginId(plugin.id());
        local.setEnginePluginName(plugin.name());
        var configuration = new PipelineRunConfiguration(RUN_CONFIGURATION, "Local ETL DSL execution",
                null, List.of(), local, null, false);
        provider.getSerializer(PipelineRunConfiguration.class).save(configuration);

        for (var reference : connections(plan)) {
            var database = reference == null
                    ? new DatabaseMeta(CONNECTION, "POSTGRESQL", "Native", "${ETL_PG_HOST}", "${ETL_PG_DATABASE}",
                            "${ETL_PG_PORT}", "${ETL_PG_USER}", "${ETL_PG_PASSWORD}")
                    : new DatabaseMeta(connectionName(reference), "POSTGRESQL", "Native", variable(reference.host()),
                            variable(reference.database()), variable(reference.port()), variable(reference.user()),
                            variable(reference.password()));
            database.setQuoteAllFields(true);
            database.setSupportsBooleanDataType(true);
            database.addExtraOption(database.getPluginId(), "stringtype", "unspecified");
            database.addExtraOption(database.getPluginId(), "logServerErrorDetail", "false");
            provider.getSerializer(DatabaseMeta.class).save(database);
        }

    }

    static String connectionName(Plan.PgConnection reference) {
        return reference == null ? CONNECTION : CONNECTION + "-" + reference.name();
    }

    private static String variable(String name) { return "${" + name + "}"; }

    private boolean usesPostgres(Plan plan) { return !connections(plan).isEmpty(); }

    private List<Plan.PgConnection> connections(Plan plan) {
        var sources = ExecutionContext.requiredDatasets(plan).stream().filter(Plan.Source.class::isInstance)
                .map(Plan.Source.class::cast).map(Plan.Source::endpoint);
        return Stream.concat(sources, plan.outputs().stream().map(Plan.Output::endpoint))
                .filter(endpoint -> endpoint.format() == Plan.Format.POSTGRESQL).map(Plan.Endpoint::connection)
                .distinct().toList();
    }

    private Variables variables(Map<String, String> environment) {
        var variables = new Variables();
        variables.initializeFrom(null);
        variables.setVariables(PgSettings.fromEnvironment(environment).variables());
        variables.setVariable("HOP_AGGREGATION_ALL_NULLS_ARE_ZERO", "N");
        variables.setVariable(Const.HOP_AGGREGATION_MIN_NULL_IS_VALUED, "N");
        return variables;
    }

}
