package com.etldsl.hop;

import com.etldsl.backend.Backend;
import com.etldsl.backend.CsvRecords;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.PgSettings;
import com.etldsl.ir.Plan;
import com.etldsl.types.TypeValues;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;

public final class HopBackend implements Backend.NativeCompiler {
    static final String CONNECTION = "etl-postgres";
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
        context.checkFiles(plan, true);
        var prepared = context.preparePostgres(plan);
        initializeHop();
        var variables = variables(connections(prepared).contains(null) ? context.environment() : Map.of());
        var provider = new MemoryMetadataProvider(Encr.getEncoder(), variables);
        configure(prepared, provider);
        var pipeline = new HopPipelineBuilder(prepared, context).build();
        var engine = PipelineEngineFactory.createPipelineEngine(variables, RUN_CONFIGURATION, provider, pipeline);
        engine.setLogLevel(LogLevel.BASIC);
        engine.execute();
        engine.waitUntilFinished();
        if (engine.getErrors() != 0 || !engine.getResult().getResult()) {
            throw new IllegalStateException("Hop execution failed with " + engine.getErrors()
                    + " errors. See the transform log above.");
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
