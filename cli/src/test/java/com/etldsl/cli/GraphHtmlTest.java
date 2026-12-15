package com.etldsl.cli;

import static org.junit.jupiter.api.Assertions.*;

import com.etldsl.ir.PipelineGraph;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

class GraphHtmlTest {
    @Test
    void escapesTextInHtmlAndSvg() {
        var field = new Schema.Field("<field>", Type.STRING);
        var node = new PipelineGraph.Node("node-0", "\"><img src=x>", "CSV source",
                PipelineGraph.Kind.SOURCE, List.of(), new Schema(List.of(field)));
        var html = GraphHtml.render(new PipelineGraph("<script>alert(1)</script>", List.of(node)), UnaryOperator.identity());
        assertTrue(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assertTrue(html.contains("&quot;&gt;&lt;img src=x&gt;"));
        assertTrue(html.contains("&lt;field&gt;"));
        assertFalse(html.contains("<script>") || html.contains("<img ") || html.contains("<field>"));
    }
}
