package com.etldsl.cli;

import com.etldsl.ir.PipelineGraph;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.function.UnaryOperator;

final class GraphHtml {
    private static final int WIDTH = 224;
    private static final int HEIGHT = 62;
    private static final int COLUMN = 292;
    private static final int ROW = 88;
    private static final int MARGIN = 22;

    private record Point(int x, int y) {}

    private GraphHtml() {}

    static String render(PipelineGraph graph, UnaryOperator<String> redact) {
        var points = positions(graph);
        int width = points.values().stream().mapToInt(Point::x).max().orElse(0) + WIDTH + MARGIN;
        int height = points.values().stream().mapToInt(Point::y).max().orElse(0) + HEIGHT + MARGIN;
        var name = escape(redact.apply(graph.name()));
        var html = new StringBuilder("""
                <!doctype html>
                <html lang="en"><head><meta charset="UTF-8">
                <meta name="viewport" content="width=device-width, initial-scale=1">
                <meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
                <style>
                :root{font:15px system-ui;color:#17233b;background:#f4f6fb}
                body{margin:2rem auto;max-width:92rem;padding:0 1.25rem}
                h1{margin-bottom:1rem}
                .canvas{overflow:auto;background:white;border:1px solid #d5deeb;border-radius:12px}
                svg{display:block}.edge{fill:none;stroke:#506680;stroke-width:1.55}
                rect{stroke-width:1.2}.source rect{fill:#e2f0ff;stroke:#487caf}
                .transform rect{fill:#eff3f9;stroke:#6f7f96}.quality rect{fill:#fff0d9;stroke:#916719}
                .destination rect{fill:#e2f5e9;stroke:#34825b}
                text{fill:#17233b}.label{font-weight:650;font-size:14px}.operation{font-size:12px}
                .details{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:.75rem}
                details{border:1px solid #d5deeb;border-radius:8px;background:white;padding:.75rem;overflow-wrap:anywhere}
                summary{cursor:pointer;font-weight:600}.fields{margin:.5rem 0 0;padding-left:1.15rem}
                </style>
                """);
        html.append("<title>").append(name).append("</title></head><body><main><h1>").append(name)
                .append("</h1><div class=\"canvas\"><svg role=\"img\" aria-labelledby=\"graph-title\" width=\"")
                .append(width).append("\" height=\"").append(height).append("\" viewBox=\"0 0 ")
                .append(width).append(' ').append(height).append("\">\n")
                .append("<title id=\"graph-title\">Directed pipeline dependencies</title>\n")
                .append("<defs><marker id=\"arrow\" viewBox=\"0 0 10 10\" refX=\"9\" refY=\"5\" markerWidth=\"7\" ")
                .append("markerHeight=\"7\" orient=\"auto-start-reverse\"><path d=\"M0 0 L10 5 L0 10z\" fill=\"#506680\"/></marker></defs>\n");
        for (var node : graph.nodes()) {
            var to = points.get(node.id());
            for (int i = 0; i < node.inputs().size(); i++) {
                var input = node.inputs().get(i);
                var from = points.get(input);
                int x = from.x() + WIDTH;
                int y = from.y() + HEIGHT / 2;
                int endY = to.y() + HEIGHT * (i + 1) / (node.inputs().size() + 1);
                int middle = (x + to.x()) / 2;
                html.append("<path class=\"edge\" data-from=\"").append(input).append("\" data-to=\"").append(node.id())
                        .append("\" marker-end=\"url(#arrow)\" d=\"M").append(x).append(' ').append(y)
                        .append(" C").append(middle).append(' ').append(y).append(' ').append(middle).append(' ')
                        .append(endY).append(' ').append(to.x()).append(' ').append(endY).append("\"/>\n");
            }
        }
        for (var node : graph.nodes()) {
            var point = points.get(node.id());
            String label = redact.apply(node.label());
            html.append("<g id=\"").append(node.id()).append("\" class=\"").append(node.kind().name().toLowerCase(java.util.Locale.ROOT))
                    .append("\" transform=\"translate(").append(point.x()).append(' ').append(point.y()).append(")\">")
                    .append("<title>").append(escape(label)).append("</title><rect width=\"").append(WIDTH)
                    .append("\" height=\"").append(HEIGHT).append("\" rx=\"9\"/>")
                    .append("<text class=\"label\" x=\"12\" y=\"25\">").append(escape(abbreviate(label)))
                    .append("</text><text class=\"operation\" x=\"12\" y=\"45\">").append(escape(node.operation()))
                    .append("</text></g>\n");
        }
        html.append("</svg></div><h2>Compiled schemas</h2><div class=\"details\">\n");
        for (var node : graph.nodes()) {
            html.append("<details><summary>").append(escape(redact.apply(node.label()))).append(" · ")
                    .append(escape(node.operation())).append("</summary><ul class=\"fields\">");
            for (var field : node.schema().fields()) {
                html.append("<li><code>").append(escape(redact.apply(field.name()))).append("</code> ")
                        .append(escape(field.type().toString())).append("</li>");
            }
            html.append("</ul></details>\n");
        }
        return html.append("</div></main></body></html>\n").toString();
    }

    private static Map<String, Point> positions(PipelineGraph graph) {
        var layers = new HashMap<String, Integer>();
        var rows = new ArrayList<Integer>();
        var points = new HashMap<String, Point>();
        for (var node : graph.nodes()) {
            int layer = node.inputs().stream().mapToInt(layers::get).max().orElse(-1) + 1;
            if (layer == rows.size()) rows.add(0);
            int row = rows.get(layer);
            rows.set(layer, row + 1);
            layers.put(node.id(), layer);
            points.put(node.id(), new Point(MARGIN + COLUMN * layer, MARGIN + ROW * row));
        }
        return points;
    }

    private static String abbreviate(String label) {
        return label.length() <= 24 ? label : label.substring(0, 23) + "…";
    }

    private static String escape(String text) {
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&#39;");
    }
}
