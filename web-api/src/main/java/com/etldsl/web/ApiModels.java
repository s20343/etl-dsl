package com.etldsl.web;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;

final class ApiModels {
    static final int MAX_SOURCE = 128 * 1024;
    static final int MAX_PREVIEW = 100;

    record PipelineRequest(@NotBlank @Size(max = MAX_SOURCE) String source,
                           @Size(max = 4096) String baseDirectory,
                           @Size(max = 64) Map<String, JsonNode> parameters,
                           @Size(max = 20) String backend, @Size(max = 256) String dataset,
                           @Min(1) @Max(MAX_PREVIEW) Integer limit) {}

    record Diagnostic(String category, String message, String suggestion, Integer line, Integer column, String sqlState) {}
    record Failure(List<Diagnostic> diagnostics) {}
    record Validation(boolean valid, String pipeline, String backend, Boolean compatible, List<Diagnostic> diagnostics) {}
    record Column(String name, String type, String kind, Integer precision, Integer scale, Integer length) {}
    record Dataset(String name, String kind, String operation, List<Column> columns) {}
    record Schemas(String pipeline, List<Dataset> datasets) {}
    record Preview(String pipeline, String dataset, String backend, List<Column> columns,
                   List<List<Object>> rows, int returnedRecords, List<Diagnostic> diagnostics) {}
    record Node(String id, String label, String kind, String operation, List<Column> columns) {}
    record Edge(String source, String target) {}
    record Graph(String pipeline, List<Node> nodes, List<Edge> edges) {}
    record Quality(String accepted, String rejected, String skipped) {}
    record Destination(String dataset, String connector, String location, String mode, String status, String stagedRecords) {}
    record Execution(String pipeline, String backend, String status, long durationMs,
                     Map<String, String> sources, Map<String, String> stages, Map<String, Quality> quality,
                     List<Destination> destinations, List<Diagnostic> diagnostics) {}

    private ApiModels() {}
}
