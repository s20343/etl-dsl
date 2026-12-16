package com.etldsl.web;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Locale;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/workspace")
final class WorkspaceFileController {
    private final Workspace workspace;
    private final DatabaseEnvironment database;

    WorkspaceFileController(Workspace workspace, DatabaseEnvironment database) {
        this.workspace = workspace;
        this.database = database;
    }

    record FilePath(@NotBlank String path) {}

    @GetMapping("/absolute-path")
    FilePath absolutePath(@RequestParam("path") String location) {
        String path = workspace.workspaceFile(location).toString();
        if (!database.redactor().redactValues(path).equals(path)) {
            throw new ApiFailure(403, "WORKSPACE_ACCESS", "The absolute path for this file is unavailable.");
        }
        return new FilePath(path);
    }

    @GetMapping("/download")
    ResponseEntity<InputStreamResource> download(@RequestParam("path") String location) throws IOException {
        var file = workspace.workspaceFile(location);
        var name = ContentDisposition.attachment()
                .filename(file.getFileName().toString(), StandardCharsets.UTF_8).build();
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header(HttpHeaders.CONTENT_DISPOSITION, name.toString())
                .body(new InputStreamResource(() -> Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)));
    }

    @PostMapping("/show-in-explorer")
    ResponseEntity<Void> showInExplorer(@Valid @RequestBody FilePath request) {
        var folder = workspace.workspaceFile(request.path()).getParent();
        var systemRoot = System.getenv("SystemRoot");
        if (!System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows") || systemRoot == null) {
            throw new ApiFailure(503, "FILE_EXPLORER_UNAVAILABLE", "File Explorer requires the API to run on a Windows desktop.");
        }
        try {
            var explorer = Path.of(systemRoot, "explorer.exe");
            new ProcessBuilder(explorer.toString(), folder.toString())
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            return ResponseEntity.noContent().build();
        } catch (IOException failure) {
            throw new ApiFailure(503, "FILE_EXPLORER_UNAVAILABLE", "The API could not open the containing folder in File Explorer.");
        }
    }
}
