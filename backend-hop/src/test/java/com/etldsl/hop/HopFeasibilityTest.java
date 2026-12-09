package com.etldsl.hop;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.csvinput.CsvInputField;
import org.apache.hop.pipeline.transforms.csvinput.CsvInputMeta;
import org.apache.hop.pipeline.transforms.javafilter.JavaFilterMeta;
import org.apache.hop.pipeline.transforms.textfileoutput.TextFileOutputMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HopFeasibilityTest {
    @TempDir Path temp;

    @Test
    void nativePipelineFiltersCsvAndSerializesToHpl() throws Exception {
        HopEnvironment.init();
        var variables = new Variables();
        var provider = new MemoryMetadataProvider();
        var inputPath = Files.writeString(temp.resolve("in.csv"), "amount\n200\n-50\n");
        var csv = new CsvInputMeta();
        csv.setDefault();
        csv.setFilename(inputPath.toString());
        csv.setDelimiter(",");
        csv.setHeaderPresent(true);
        var amount = new CsvInputField();
        amount.setName("amount");
        amount.setType(IValueMeta.TYPE_INTEGER);
        csv.setFields(new CsvInputField[]{amount});

        var condition = new JavaFilterMeta();
        condition.setDefault();
        condition.setCondition("amount != null && amount >= 0L");
        condition.setTrueTransform("output");

        var text = new TextFileOutputMeta();
        text.setDefault();
        text.getFileSettings().setFileName(temp.resolve("out.csv").toString());
        text.getFileSettings().setExtension("");
        text.setSeparator(",");
        text.setHeaderEnabled(true);

        var pipeline = new PipelineMeta();
        pipeline.setName("CSV feasibility");
        var input = new TransformMeta("input", csv);
        var filter = new TransformMeta("filter", condition);
        var output = new TransformMeta("output", text);
        for (var step : new TransformMeta[]{input, filter, output}) {
            pipeline.addTransform(step);
        }
        pipeline.addPipelineHop(new PipelineHopMeta(input, filter));
        pipeline.addPipelineHop(new PipelineHopMeta(filter, output));
        pipeline.lookupReferencesAfterLoading();

        var artifact = Files.writeString(temp.resolve("smoke.hpl"), pipeline.getXml(variables));
        var reloaded = new PipelineMeta();
        reloaded.loadXml(artifact.toString(), provider, variables);
        var engine = new LocalPipelineEngine(reloaded, variables, null);
        engine.setMetadataProvider(provider);
        engine.execute();
        engine.waitUntilFinished();
        assertEquals(0, engine.getErrors());
        assertEquals(java.util.List.of("amount", "200"), Files.readAllLines(temp.resolve("out.csv")));
    }
}
