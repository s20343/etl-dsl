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
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transforms.textfileoutput.TextFileOutputMeta;

public final class HopBackend implements Backend.NativeCompiler {
    static final String CONNECTION = "etl-postgres";
    private static final String RUN_CONFIGURATION = "etl-local";

    @Override public String name() { return "hop"; }

    @Override
    public Path compile(Plan plan, ExecutionContext context) throws Exception {
        context.checkFiles(plan, false);
        var artifact = generate(plan, context, variables(context), Map.of(), true);
        for (var runtime : List.of(CsvRecords.class, TypeValues.class)) {
            var location = Path.of(runtime.getProtectionDomain().getCodeSource().getLocation().toURI());
            if (Files.isRegularFile(location)) {
                var libraries = Files.createDirectories(context.artifactDirectory().resolve("csv-runtime"));
                Files.copy(location, libraries.resolve(location.getFileName()), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        return artifact.file();
    }

    @Override
    public void run(Plan plan, ExecutionContext context) throws Exception {
        context.checkFiles(plan, true);
        var prepared = context.postgres().prepare(plan);
        var variables = variables(context);
        var artifact = generate(prepared.plan(), context, variables, prepared.checks(), false);
        var pipeline = new PipelineMeta(artifact.file().toString(), artifact.provider(), variables);
        var files = new ArrayList<CsvDestination>();
        try {
            for (var transform : pipeline.getTransforms()) {
                if (transform.getTransform() instanceof TextFileOutputMeta csv) {
                    var target = Path.of(csv.getFileSettings().getFileName());
                    Files.createDirectories(target.getParent());
                    var staged = Files.createTempFile(target.getParent(), ".etl-hop-", ".csv");
                    files.add(new CsvDestination(staged, target));
                    csv.getFileSettings().setFileName(staged.toString());
                }
            }
            var engine = PipelineEngineFactory.createPipelineEngine(variables, RUN_CONFIGURATION, artifact.provider(), pipeline);
            engine.setLogLevel(LogLevel.BASIC);
            engine.execute();
            engine.waitUntilFinished();
            if (engine.getErrors() != 0 || !engine.getResult().getResult()) {
                throw new IllegalStateException("Hop execution failed with " + engine.getErrors()
                        + " errors. See the transform log above.");
            }
            for (var file : files) Files.move(file.staged(), file.target(), StandardCopyOption.REPLACE_EXISTING);
        } finally {
            for (var file : files) Files.deleteIfExists(file.staged());
        }
    }

    private Artifact generate(Plan plan, ExecutionContext context, Variables variables,
                              Map<String, Map<String, PgSettings.Checks>> checks, boolean standalone) throws Exception {
        System.setProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "Y");
        HopEnvironment.init();
        var directory = context.artifactDirectory();
        var metadata = directory.resolve("metadata");
        Files.createDirectories(metadata);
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
        var local = new LocalPipelineRunConfiguration();
        var plugin = LocalPipelineEngine.class.getAnnotation(PipelineEnginePlugin.class);
        local.setEnginePluginId(plugin.id());
        local.setEnginePluginName(plugin.name());
        var configuration = new PipelineRunConfiguration(RUN_CONFIGURATION, "Local ETL DSL execution",
                null, List.of(), local, null, false);
        provider.getSerializer(PipelineRunConfiguration.class).save(configuration);

        if (usesPostgres(plan)) {
            var database = new DatabaseMeta(CONNECTION, "POSTGRESQL", "Native", "${ETL_PG_HOST}",
                    "${ETL_PG_DATABASE}", "${ETL_PG_PORT}", "${ETL_PG_USER}", "${ETL_PG_PASSWORD}");
            database.setQuoteAllFields(true);
            database.setSupportsBooleanDataType(true);
            database.addExtraOption(database.getPluginId(), "stringtype", "unspecified");
            provider.getSerializer(DatabaseMeta.class).save(database);
        }

        var pipeline = new HopPipelineBuilder(plan, context, checks, standalone).build();
        var file = directory.resolve(plan.name() + ".hpl");
        Files.writeString(file, pipeline.getXml(variables));
        return new Artifact(file, provider);
    }

    private boolean usesPostgres(Plan plan) {
        return plan.outputs().stream().anyMatch(o -> o.endpoint().format() == Plan.Format.POSTGRESQL)
                || ExecutionContext.requiredDatasets(plan).stream().anyMatch(d -> d instanceof Plan.Source source
                && source.endpoint().format() == Plan.Format.POSTGRESQL);
    }

    private Variables variables(ExecutionContext context) {
        var variables = new Variables();
        variables.initializeFrom(null);
        variables.setVariables(context.postgres().variables());
        variables.setVariable("HOP_AGGREGATION_ALL_NULLS_ARE_ZERO", "N");
        variables.setVariable(Const.HOP_AGGREGATION_MIN_NULL_IS_VALUED, "N");
        return variables;
    }

    private record Artifact(Path file, JsonMetadataProvider provider) {}
    private record CsvDestination(Path staged, Path target) {}
}
