package com.etldsl.ir;

import com.etldsl.types.Schema;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/** Display metadata derived from the typed plan. Paths, SQL, and connection settings stay on the plan. */
public record PipelineGraph(String name, List<Node> nodes) {
    public PipelineGraph { nodes = List.copyOf(nodes); }

    public enum Kind { SOURCE, TRANSFORM, QUALITY, DESTINATION }

    public record Node(String id, String label, String operation, Kind kind, List<String> inputs, Schema schema) {
        public Node { inputs = List.copyOf(inputs); }
    }

    public static PipelineGraph from(Plan plan) {
        var nodes = new ArrayList<Node>();
        var ids = new LinkedHashMap<String, String>();
        for (var dataset : plan.datasets()) {
            var id = "node-" + nodes.size();
            var inputs = dataset.inputs().stream().map(ids::get).toList();
            var kind = switch (dataset) {
                case Plan.Source ignored -> Kind.SOURCE;
                case Plan.Validate ignored -> Kind.QUALITY;
                case Plan.Rejected ignored -> Kind.QUALITY;
                case Plan.Quality ignored -> Kind.QUALITY;
                case Plan.Profile ignored -> Kind.QUALITY;
                default -> Kind.TRANSFORM;
            };
            nodes.add(new Node(id, dataset.name(), operation(dataset), kind, inputs, dataset.schema()));
            ids.put(dataset.name(), id);
        }
        for (var output : plan.outputs()) {
            var format = output.endpoint().format();
            String operation = format == Plan.Format.POSTGRESQL ? format + " · " + output.mode() : format + " output";
            nodes.add(new Node("node-" + nodes.size(), "Output from " + output.dataset(), operation,
                    Kind.DESTINATION, List.of(ids.get(output.dataset())), output.schema()));
        }
        return new PipelineGraph(plan.name(), nodes);
    }

    private static String operation(Plan.Dataset dataset) {
        return switch (dataset) {
            case Plan.Source source -> source.endpoint().format().name()
                    + (source.endpoint().query() ? " query" : source.endpoint().multipleFiles() ? " files" : " source");
            case Plan.Filter ignored -> "FILTER";
            case Plan.Validate validation -> "VALIDATE · " + validation.errors().action();
            case Plan.Projection ignored -> "PROJECT";
            case Plan.Rejected ignored -> "REJECTED ROWS";
            case Plan.Quality quality -> "QUALITY · " + quality.breakdown();
            case Plan.Profile ignored -> "PROFILE";
            case Plan.Distinct ignored -> "DISTINCT";
            case Plan.Deduplicate ignored -> "DEDUPLICATE";
            case Plan.Union union -> union.all() ? "UNION ALL" : "UNION";
            case Plan.Sort ignored -> "SORT";
            case Plan.Limit limit -> "LIMIT " + limit.count();
            case Plan.Join join -> join.kind() + " JOIN";
            case Plan.Lookup ignored -> "LOOKUP";
            case Plan.Group ignored -> "GROUP";
        };
    }
}
