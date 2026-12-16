package com.etldsl.web;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import static com.etldsl.web.ApiModels.*;

@RestController
@RequestMapping(path = "/api", produces = MediaType.APPLICATION_JSON_VALUE)
final class PipelineController {
    private final PipelineService pipelines;
    private final EngineRuntimes engines;
    private final Workspace workspace;
    private final DatabaseEnvironment database;

    PipelineController(PipelineService pipelines, EngineRuntimes engines, Workspace workspace, DatabaseEnvironment database) {
        this.pipelines = pipelines;
        this.engines = engines;
        this.workspace = workspace;
        this.database = database;
    }

    @GetMapping("/health") Map<String, String> health() { return Map.of("status", "UP"); }
    @GetMapping("/backends") List<EngineRuntimes.Capabilities> backends() { return engines.capabilities(); }
    @GetMapping("/workspace/files") Workspace.Listing files() throws IOException { return listing(false); }
    @GetMapping("/examples") Workspace.Listing examples() throws IOException { return listing(true); }

    @PostMapping(path = Workspace.DATASET_UPLOAD_PATH, consumes = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    Workspace.FileEntry uploadDataset(@RequestParam("filename") String filename, HttpServletRequest request) throws IOException {
        var file = workspace.uploadDataset(filename, request.getInputStream());
        return new Workspace.FileEntry(database.redactor().redactValues(file.path()), file.kind());
    }

    @GetMapping("/examples/source") Workspace.Example example(@RequestParam("path") String path) throws IOException {
        var example = workspace.example(path);
        var redactor = database.redactor();
        return new Workspace.Example(redactor.redactValues(example.path()), redactor.redactValues(example.baseDirectory()),
                redactor.redactValues(example.source()));
    }

    private Workspace.Listing listing(boolean examples) throws IOException {
        var result = workspace.list(examples);
        var redactor = database.redactor();
        return new Workspace.Listing(result.files().stream().map(file -> new Workspace.FileEntry(
                redactor.redactValues(file.path()), file.kind())).toList(), result.truncated());
    }

    @PostMapping("/validate") ResponseEntity<Validation> validate(@Valid @RequestBody PipelineRequest request) throws Exception {
        var result = pipelines.validate(request);
        return ResponseEntity.status(result.status()).body(result.body());
    }

    @PostMapping("/schema") Schemas schema(@Valid @RequestBody PipelineRequest request) throws Exception {
        return pipelines.schemas(request);
    }

    @PostMapping("/visualize") Graph graph(@Valid @RequestBody PipelineRequest request) throws Exception {
        return pipelines.graph(request);
    }

    @PostMapping("/preview") Preview preview(@Valid @RequestBody PipelineRequest request) throws Exception {
        return pipelines.preview(request);
    }

    @PostMapping("/execute") ResponseEntity<Execution> execute(@Valid @RequestBody PipelineRequest request) throws Exception {
        var result = pipelines.execute(request);
        return ResponseEntity.status(result.status()).body(result.body());
    }
}
