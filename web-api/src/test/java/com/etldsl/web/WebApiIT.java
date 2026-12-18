package com.etldsl.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.http.ContentDisposition;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

final class WebApiIT {
    @TempDir static Path temp;
    private static Path root;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static ServletWebServerApplicationContext server;
    private static URI api;

    @BeforeAll static void start() throws Exception {
        root = Files.createDirectory(temp.resolve("workspace 100%"));
        Files.createDirectory(root.resolve("examples"));
        Files.writeString(root.resolve("examples/sample.etl"), "PIPELINE Example");
        Files.writeString(root.resolve(".env"), "DO_NOT_SERVE=outside");
        Files.writeString(root.resolve("values.csv"), """
                id,wide,amount,day,stamp,flag,label,note
                1,9007199254740993,123456789012345678.123456,2024-02-29,2026-04-30T12:15:00.999999,true,"Été","   "
                2,-9007199254740993,0.000001,2024-03-01,2026-04-30T12:15:00.000001,false,"",
                """);
        server = (ServletWebServerApplicationContext) new SpringApplicationBuilder(WebApplication.class)
                .run("--server.port=0", "--etl.web.workspace=" + root, "--spring.main.banner-mode=off",
                        "--etl.web.database-variables=PASSWORD=ETL_WEB_TEST_UNSET_PASSWORD");
        api = URI.create("http://127.0.0.1:" + server.getWebServer().getPort() + "/api/");
    }

    @AfterAll static void stop() { if (server != null) server.close(); }

    @Test void exposesHealthSchemasAndGraphWithTypedParameters() throws Exception {
        assertEquals("UP", body(get("health"), 200).path("status").asText());
        var backends = body(get("backends"), 200);
        assertEquals("hop", backends.get(0).path("id").asText());
        assertTrue(backends.get(0).path("available").asBoolean());
        assertTrue(backends.get(0).path("nativeExport").asBoolean());
        assertEquals("spark", backends.get(1).path("id").asText());
        assertTrue(backends.get(1).path("available").asBoolean());
        assertFalse(backends.get(1).path("nativeExport").asBoolean());
        var request = request(program().replace("result.", "inspection."));
        ((ObjectNode) request.get("parameters")).putNull("replacement");
        assertTrue(body(post("validate", request), 200).path("valid").asBoolean());
        var schema = body(post("schema", request), 200).path("datasets");
        assertEquals("source_data", schema.get(0).path("name").asText());
        assertEquals("chosen", schema.get(2).path("name").asText());
        assertEquals(24, schema.get(2).path("columns").get(2).path("precision").asInt());
        assertEquals(6, schema.get(2).path("columns").get(2).path("scale").asInt());
        assertEquals("TIMESTAMP", schema.get(2).path("columns").get(4).path("kind").asText());
        assertEquals(12, schema.get(2).path("columns").get(6).path("length").asInt());
        var graph = body(post("visualize", request), 200);
        assertEquals("ApiValues", graph.path("pipeline").asText());
        assertEquals(5, graph.path("nodes").size());
        assertEquals("node-0", graph.path("edges").get(0).path("source").asText());
        assertEquals("node-1", graph.path("edges").get(0).path("target").asText());
        assertFalse(graph.toString().contains("values.csv"));
        assertFalse(Files.exists(root.resolve("inspection.json")));
        assertTrue(body(get("examples"), 200).toString().contains("examples/sample.etl"));
        assertEquals("examples", body(get("examples/source?path=examples/sample.etl"), 200).path("baseDirectory").asText());
        assertFalse(body(get("workspace/files"), 200).toString().contains(".env"));
        assertEquals("WORKSPACE_ACCESS", category(body(get("examples/source?path=.env"), 403)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"hop", "spark"})
    void reportsDslRuntimeFailuresInPreviewAndRun(String backend) throws Exception {
        var repository = Path.of(System.getProperty("etl.web.repository"));
        var datasets = Files.createDirectories(root.resolve("datasets"));
        for (String file : List.of("lookup-orders.csv", "lookup-accounts.csv", "transactions.csv")) {
            Files.copy(repository.resolve("datasets").resolve(file), datasets.resolve(file),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        record Scenario(String example, String dataset, String output, String category, String reason) {}
        var scenarios = List.of(
                new Scenario("lookup-fail-duplicate.etl", "enriched", "lookup-fail-duplicate.csv", "LOOKUP_FAILURE",
                        "LOOKUP 'enriched': multiple matching reference rows in 'accounts' for source keys [account_id, region]."),
                new Scenario("lookup-fail-unmatched.etl", "enriched", "lookup-fail-unmatched.csv", "LOOKUP_FAILURE",
                        "LOOKUP 'enriched': no match in 'accounts' for source keys [account_id, region]."),
                new Scenario("validation-failure.etl", "verified", "invalid-transactions.csv", "DATA_VALIDATION",
                        "VALIDATE 'verified' on dataset 'transactions', rule 'customer_required': "
                                + "Required field 'customer' is NULL. Enter the customer name."));
        var outputs = Files.createDirectories(root.resolve("output"));
        assertAll(scenarios.stream().map(scenario -> (org.junit.jupiter.api.function.Executable) () -> {
            var source = Files.readString(repository.resolve("examples").resolve(scenario.example()));
            var input = request(source).put("baseDirectory", "examples").put("backend", backend);
            var output = outputs.resolve(scenario.output());
            Files.writeString(output, "previous output\n");
            assertAll(scenario.example(),
                    () -> assertRuntimeDiagnostic(post("preview", input.deepCopy().put("dataset", scenario.dataset())),
                            scenario.category(), scenario.reason()),
                    () -> {
                        var run = assertRuntimeDiagnostic(post("execute", input), scenario.category(), scenario.reason());
                        assertEquals("FAILED", run.path("status").asText());
                    },
                    () -> assertEquals("previous output\n", Files.readString(output)));
        }));
    }

    private static JsonNode assertRuntimeDiagnostic(HttpResponse<String> response, String category, String reason) throws Exception {
        var result = body(response, 422);
        var issue = result.at("/diagnostics/0");
        assertEquals(category, issue.path("category").asText(), response.body());
        assertEquals(reason, issue.path("message").asText());
        assertTrue(issue.path("sqlState").isNull());
        return result;
    }

    @Test void resolvesAndDownloadsWorkspaceInputAndOutputFiles() throws Exception {
        var output = Files.createDirectories(root.resolve("output")).resolve("Résumé & results.json");
        Files.writeString(output, "[{\"label\":\"Été\"}]\n");
        for (String location : List.of("values.csv", "output/Résumé & results.json", "examples/sample.etl")) {
            var path = root.resolve(location);
            var encoded = URLEncoder.encode(location, StandardCharsets.UTF_8);
            assertEquals(path.toRealPath().toString(), body(get("workspace/absolute-path?path=" + encoded), 200).path("path").asText());
            var download = HTTP.send(HttpRequest.newBuilder(api.resolve("workspace/download?path=" + encoded)).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, download.statusCode());
            assertArrayEquals(Files.readAllBytes(path), download.body());
            var disposition = ContentDisposition.parse(download.headers().firstValue("Content-Disposition").orElseThrow());
            assertTrue(disposition.isAttachment());
            assertEquals(path.getFileName().toString(), disposition.getFilename());
        }
    }

    @Test void rejectsUnsafePathsForEveryWorkspaceFileAction() throws Exception {
        Files.writeString(temp.resolve("outside.csv"), "id\n1\n");
        var folder = Files.createDirectory(root.resolve("directory.csv"));
        var alias = root.resolve("file-action-alias");
        boolean linked = linkDirectory(alias, temp);
        try {
            var blocked = new java.util.ArrayList<>(List.of("../outside.csv", "examples/../values.csv",
                    temp.resolve("outside.csv").toString(), ".env", folder.getFileName().toString()));
            if (linked) blocked.add("file-action-alias/outside.csv");
            for (String path : blocked) {
                var encoded = URLEncoder.encode(path, StandardCharsets.UTF_8);
                assertEquals(403, get("workspace/absolute-path?path=" + encoded).statusCode());
                assertEquals(403, get("workspace/download?path=" + encoded).statusCode());
                assertEquals(403, post("workspace/show-in-explorer", JSON.createObjectNode().put("path", path)).statusCode());
            }
        } finally {
            if (linked) Files.delete(alias);
        }
        assertEquals(404, get("workspace/download?path=missing.csv").statusCode());
        assertEquals("UNTRUSTED_ORIGIN", category(body(send("workspace/show-in-explorer", "{\"path\":\"values.csv\"}",
                "application/json", "http://host.invalid"), 403)));
    }

    @Test void uploadsDatasetsAndMakesThemAvailableToPipelines() throws Exception {
        String csv = "id;name\r\n1;Jean\r\n";
        String json = "[{\"id\":2,\"name\":\"Été\"}]";
        assertEquals("datasets/April & May.CSV", body(upload("April & May.CSV", csv), 201).path("path").asText());
        assertEquals("json", body(upload("records.json", json), 201).path("kind").asText());
        assertEquals(csv, Files.readString(root.resolve("datasets/April & May.CSV")));
        assertEquals(json, Files.readString(root.resolve("datasets/records.json")));

        var files = body(get("workspace/files"), 200).path("files");
        assertTrue(files.toString().contains("datasets/April & May.CSV"));
        assertTrue(files.toString().contains("datasets/records.json"));
        var program = request("""
                PIPELINE Upload
                SOURCE imported FROM CSV "datasets/April & May.CSV" DELIMITER ";" SCHEMA INFER
                SOURCE documents FROM JSON "datasets/records.json" SCHEMA INFER
                OUTPUT imported TO CSV "imported.csv"
                OUTPUT documents TO JSON "documents.json"
                """);
        assertTrue(body(post("validate", program), 200).path("valid").asBoolean());
        assertEquals("DATASET_EXISTS", category(body(upload("records.json", "[]"), 409)));
        assertEquals(json, Files.readString(root.resolve("datasets/records.json")));
    }

    @Test void rejectsInvalidDatasetUploadsWithoutPublishingFiles() throws Exception {
        assertEquals("INVALID_FILENAME", category(body(upload("../escape.csv", "id\n"), 400)));
        assertEquals("INVALID_FILENAME", category(body(upload("folder\\escape.csv", "id\n"), 400)));
        assertEquals("INVALID_FILENAME", category(body(upload("C:escape.csv", "id\n"), 400)));
        assertEquals("WORKSPACE_ACCESS", category(body(upload("NUL.csv", "id\n"), 403)));
        assertEquals("UNSUPPORTED_DATASET", category(body(upload("pipeline.etl", "PIPELINE Example"), 400)));
        assertEquals("INVALID_DATASET", category(body(upload("invalid.json", "[{\"id\":1,\"id\":2}]"), 422)));
        assertEquals("INVALID_DATASET", category(body(upload("nested.json", "[{\"id\":[1]}]"), 422)));
        assertEquals("INVALID_DATASET", category(body(upload("malformed.json", "[{\"id\":"), 422)));
        assertEquals(415, send("workspace/datasets?filename=wrong-type.csv", "id\n", "text/plain", null).statusCode());
        assertEquals("UNTRUSTED_ORIGIN", category(body(send("workspace/datasets?filename=blocked.csv", "id\n",
                "application/octet-stream", "http://host.invalid"), 403)));
        assertFalse(Files.exists(root.resolve("escape.csv")));
        assertFalse(Files.exists(root.resolve("datasets/invalid.json")));
        assertFalse(Files.exists(root.resolve("datasets/nested.json")));
        assertFalse(Files.exists(root.resolve("datasets/malformed.json")));
        assertNoStagingFiles();
    }

    @Test void appliesASeparateSizeLimitToDatasetUploads() throws Exception {
        String csv = "id\n" + "1\n".repeat(RequestBoundary.MAX_BODY / 2);
        assertEquals(201, upload("larger.csv", csv).statusCode());
        assertEquals(csv.length(), Files.size(root.resolve("datasets/larger.csv")));

        var oversized = new byte[Workspace.MAX_DATASET_BYTES + 1];
        var target = HttpRequest.newBuilder(api.resolve("workspace/datasets?filename=oversized.csv"))
                .header("Content-Type", "application/octet-stream");
        var chunked = target.POST(HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(oversized))).build();
        assertEquals("REQUEST_LIMIT", category(body(HTTP.send(chunked, HttpResponse.BodyHandlers.ofString()), 413)));
        assertFalse(Files.exists(root.resolve("datasets/oversized.csv")));
        assertNoStagingFiles();
    }

    @Test void returnsStructuredValidationErrorsAndRejectsBrowserAndBodyAbuse() throws Exception {
        var invalid = body(post("validate", request("PIPELINE broken SOURCE")), 422);
        assertFalse(invalid.path("valid").asBoolean());
        assertEquals("DSL_SYNTAX", category(invalid));
        assertEquals(1, invalid.at("/diagnostics/0/line").asInt());
        var request = request(program());
        request.put("dataset", "missing");
        assertEquals("UNKNOWN_DATASET", category(body(post("schema", request), 404)));
        request.put("dataset", "chosen").put("limit", 101);
        assertEquals("INVALID_REQUEST", category(body(post("preview", request), 400)));
        ((ObjectNode) request.get("parameters")).put("location", 2);
        assertEquals("INVALID_PARAMETER", category(body(post("validate", request.remove(List.of("limit"))), 400)));
        assertEquals(400, send("validate", "{\"source\":", "application/json", null).statusCode());
        assertEquals(400, send("validate", "{\"source\":\"a\",\"source\":\"b\"}", "application/json", null).statusCode());
        assertEquals(415, send("execute", "x", "text/plain", null).statusCode());
        assertEquals(413, send("validate", " ".repeat(RequestBoundary.MAX_BODY + 1), "application/json", null).statusCode());
        var chunked = HttpRequest.newBuilder(api.resolve("validate")).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(new byte[RequestBoundary.MAX_BODY + 1]))).build();
        assertEquals(413, HTTP.send(chunked, HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals("UNTRUSTED_ORIGIN", category(body(send("execute", "{}", "application/json", "http://host.invalid"), 403)));
        assertEquals("UNTRUSTED_ORIGIN", category(body(send("/%61pi/execute", "{}", "application/json", "http://host.invalid"), 403)));
        var allowed = HTTP.send(HttpRequest.newBuilder(api.resolve("execute")).method("OPTIONS", HttpRequest.BodyPublishers.noBody())
                .header("Origin", "http://localhost:4200").header("Access-Control-Request-Method", "POST")
                .header("Access-Control-Request-Headers", "content-type").build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(204, allowed.statusCode());
        assertEquals("http://localhost:4200", allowed.headers().firstValue("Access-Control-Allow-Origin").orElseThrow());
        try (var socket = new Socket("127.0.0.1", server.getWebServer().getPort())) {
            socket.setSoTimeout(5000);
            socket.getOutputStream().write("GET /api/health HTTP/1.1\r\nHost: attacker.invalid\r\nConnection: close\r\n\r\n"
                    .getBytes(StandardCharsets.US_ASCII));
            assertTrue(new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8).startsWith("HTTP/1.1 403"));
        }
    }

    @Test void validatesAllBoundPathsAndConnectionReferencesBeforeInference() throws Exception {
        var outside = Files.createDirectory(temp.resolve("outside"));
        Files.writeString(outside.resolve("found.csv"), "id\n1\n");
        var defaultProgram = """
                PIPELINE Restricted
                PARAM source_file STRING DEFAULT "missing.csv"
                SOURCE input FROM CSV $source_file SCHEMA INFER
                OUTPUT input TO CSV "workspace-output.csv"
                """;
        for (String location : List.of("../outside/found.csv", outside.resolve("found.csv").toString(),
                "../outside/*.csv")) {
            var input = request(defaultProgram);
            input.putObject("parameters").put("source_file", location);
            assertEquals("WORKSPACE_ACCESS", category(body(post("validate", input), 403)));
        }
        assertEquals("WORKSPACE_ACCESS", category(body(post("schema", request(defaultProgram
                .replace("workspace-output.csv", "../outside/guard.csv"))), 403)));
        assertEquals("WORKSPACE_ACCESS", category(body(post("schema", request(defaultProgram
                .replace("CSV $source_file", "CSV DIRECTORY \"../outside\""))), 403)));
        assertFalse(Files.exists(outside.resolve("guard.csv")));
        var named = """
                PIPELINE Restricted
                CONNECTION local POSTGRESQL HOST ENV "PATH" PORT ENV "ETL_PG_PORT"
                    DATABASE ENV "ETL_PG_DATABASE" USER ENV "ETL_PG_USER" PASSWORD ENV "ETL_PG_PASSWORD"
                SOURCE input FROM POSTGRESQL "no_table" CONNECTION local SCHEMA INFER
                OUTPUT input TO CSV "data.csv"
                """;
        assertEquals("DATABASE_CONFIGURATION", category(body(post("validate", request(named)), 403)));
        assertEquals("DATABASE_CONFIGURATION", category(body(post("validate", request(named.replace("\"PATH\"", "\"ETL_PG_PASSWORD\""))), 403)));
        var collision = request(defaultProgram.replace("missing.csv", "values.csv")
                .replace("workspace-output.csv", "values.csv")).put("backend", "hop");
        byte[] source = Files.readAllBytes(root.resolve("values.csv"));
        assertEquals("DESTINATION_FAILURE", category(body(post("execute", collision), 422)));
        assertArrayEquals(source, Files.readAllBytes(root.resolve("values.csv")));
        var alias = root.resolve("link");
        if (linkDirectory(alias, outside)) {
            try {
                for (String location : List.of("link/found.csv", "link/*.csv")) {
                    var input = request(defaultProgram);
                    input.putObject("parameters").put("source_file", location);
                    assertEquals("WORKSPACE_ACCESS", category(body(post("validate", input), 403)));
                }
                assertEquals("WORKSPACE_ACCESS", category(body(post("validate", request(defaultProgram
                        .replace("workspace-output.csv", "link/guard.csv"))), 403)));
                assertFalse(body(get("workspace/files"), 200).toString().contains("link/found.csv"));
                System.out.println("Workspace alias rejection was verified against an external directory.");
            } finally {
                Files.delete(alias);
            }
        } else {
            System.out.println("Workspace alias creation was unavailable on this host.");
        }
    }

    @Test void previewsAndExecutesExactRowsOnBothBackendsWithoutInspectionWrites() throws Exception {
        Files.writeString(root.resolve("result.json"), "prior");
        Files.writeString(root.resolve("result.csv"), "prior");
        var request = request(program()).put("dataset", "chosen").put("limit", 2);
        ((ObjectNode) request.get("parameters")).putNull("replacement");
        JsonNode expected = JSON.readTree("""
                [[1,"9007199254740993","123456789012345678.123456","2024-02-29","2026-04-30T12:15:00.999999",true,"Été","   ",null],
                 [2,"-9007199254740993","0.000001","2024-03-01","2026-04-30T12:15:00.000001",false,"",null,null]]
                """);
        for (String backend : List.of("hop", "spark")) {
            request.put("backend", backend);
            var previewOnly = request.deepCopy().put("source", program().replace("SOURCE source_data", """
                    CONNECTION unused_connection POSTGRESQL HOST ENV "ETL_PG_HOST" PORT ENV "ETL_PG_PORT"
                        DATABASE ENV "ETL_PG_DATABASE" USER ENV "ETL_PG_USER" PASSWORD ENV "ETL_WEB_TEST_UNSET_PASSWORD"
                    SOURCE unused FROM CSV "unavailable.csv" SCHEMA (id INTEGER)
                    SOURCE source_data""") + """
                    OUTPUT unused TO POSTGRESQL "unavailable" CONNECTION unused_connection
                    """);
            assertEquals("prior", Files.readString(root.resolve("result.json")));
            var preview = body(post("preview", previewOnly), 200);
            assertEquals(expected, preview.path("rows"));
            assertEquals(2, preview.path("returnedRecords").asInt());
            assertEquals("prior", Files.readString(root.resolve("result.csv")));
            assertEquals("prior", Files.readString(root.resolve("result.json")));
            assertTrue(body(post("validate", request), 200).path("compatible").asBoolean());
            var execution = body(post("execute", request), 200);
            assertEquals("SUCCESS", execution.path("status").asText());
            assertEquals("2", execution.at("/sources/source_data").asText());
            assertEquals("PUBLISHED", execution.at("/destinations/0/status").asText());
            assertEquals("2", execution.at("/destinations/1/stagedRecords").asText());
            var exact = Files.readString(root.resolve("result.json"));
            assertTrue(exact.contains("123456789012345678.123456"));
            assertTrue(exact.contains("9007199254740993"));
            assertTrue(exact.contains("2026-04-30T12:15:00.999999"));
            assertTrue(Files.readString(root.resolve("result.csv")).contains("2026-04-30T12:15:00.999999"));
            Files.writeString(root.resolve("result.json"), "prior");
            Files.writeString(root.resolve("result.csv"), "prior");
        }
        byte[] before = Files.readAllBytes(root.resolve("result.json"));
        var failed = request(program().replace("SCHEMA (id INTEGER", "SCHEMA (id BOOLEAN")).put("backend", "hop");
        var outcome = body(post("execute", failed), 422);
        assertEquals("FAILED", outcome.path("status").asText());
        assertEquals("DATA_CONVERSION", category(outcome));
        assertArrayEquals(before, Files.readAllBytes(root.resolve("result.json")));
        assertNoStagingFiles();
    }

    @Test void rejectsConflictingOperationsAndReleasesTheGate() throws Exception {
        var entered = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var failure = new java.util.concurrent.atomic.AtomicReference<Exception>();
        var active = Thread.ofVirtual().start(() -> {
            try {
                server.getBean(PipelineService.class).exclusive(() -> {
                    entered.countDown();
                    return released.await(10, TimeUnit.SECONDS);
                });
            } catch (Exception problem) {
                failure.set(problem);
            }
        });
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var input = request(program()).put("backend", "hop");
            assertEquals("PIPELINE_BUSY", category(body(post("execute", input), 409)));
        } finally {
            released.countDown();
            active.join();
        }
        assertNull(failure.get());
        assertEquals(200, post("validate", request(program())).statusCode());
    }

    @Test void usesNamedPostgresQualityAndIndependentPublicationWithRollback() throws Exception {
        assumeTrue("1".equals(System.getenv("ETL_VERIFY_PG")), "Enable the disposable PostgreSQL integration database.");
        var environment = System.getenv();
        var properties = new Properties();
        properties.setProperty("user", environment.get("ETL_PG_USER"));
        properties.setProperty("password", environment.get("ETL_PG_PASSWORD"));
        var url = "jdbc:postgresql://" + environment.get("ETL_PG_HOST") + ":" + environment.get("ETL_PG_PORT")
                + "/" + environment.get("ETL_PG_DATABASE");
        var schema = "web_api_" + UUID.randomUUID().toString().replace("-", "");
        var table = schema + ".guard";
        try (var connection = DriverManager.getConnection(url, properties); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + table + " (id integer PRIMARY KEY CHECK (id > 0))");
                sql.execute("INSERT INTO " + table + " VALUES (99)");
                sql.execute("CREATE TABLE " + schema + ".secret (value text)");
                try (var insert = connection.prepareStatement("INSERT INTO " + schema + ".secret VALUES (?)")) {
                    insert.setString(1, properties.getProperty("password"));
                    insert.executeUpdate();
                }
                var cell = request("""
                        PIPELINE ProtectedValue
                        SOURCE items FROM POSTGRESQL "%s.secret" SCHEMA (value STRING)
                        OUTPUT items TO CSV "redaction-guard.csv"
                        """.formatted(schema)).put("backend", "hop").put("dataset", "items");
                assertEquals("[redacted]", body(post("preview", cell), 200).at("/rows/0/0").asText());
                assertFalse(Files.exists(root.resolve("redaction-guard.csv")));
                var failing = """
                        PIPELINE DatabaseApi
                        CONNECTION allowed POSTGRESQL HOST ENV "ETL_PG_HOST" PORT ENV "ETL_PG_PORT"
                            DATABASE ENV "ETL_PG_DATABASE" USER ENV "ETL_PG_USER" PASSWORD ENV "ETL_PG_PASSWORD"
                        SOURCE items FROM POSTGRESQL QUERY "SELECT v AS id FROM (VALUES (7),(-1)) AS values_list(v)"
                            CONNECTION allowed SCHEMA INFER
                        TRANSFORM checked AS VALIDATE items RULE acceptable CHECK id >= -1 ON ERROR REJECT TO rejected MAX ERRORS 0
                        TRANSFORM quality AS QUALITY checked
                        OUTPUT quality TO JSON "quality.json"
                        OUTPUT checked TO POSTGRESQL "%s" CONNECTION allowed MODE OVERWRITE
                        OUTPUT checked TO CSV "later.csv"
                        """.formatted(table);
                for (String backend : List.of("hop", "spark")) {
                    Files.writeString(root.resolve("quality.json"), "prior-quality");
                    Files.writeString(root.resolve("later.csv"), "prior-later");
                    var input = request(failing).put("backend", backend).put("dataset", "checked");
                    assertTrue(body(post("validate", input), 200).path("valid").asBoolean());
                    assertEquals(2, body(post("preview", input), 200).path("returnedRecords").asInt());
                    assertEquals("prior-quality", Files.readString(root.resolve("quality.json")));
                    var execution = body(post("execute", input), 422);
                    assertEquals("FAILED", execution.path("status").asText());
                    assertMatchesPublication(execution.at("/destinations/0/status").asText(),
                            !Files.readString(root.resolve("quality.json")).equals("prior-quality"));
                    assertEquals("FAILED", execution.at("/destinations/1/status").asText());
                    assertMatchesPublication(execution.at("/destinations/2/status").asText(),
                            !Files.readString(root.resolve("later.csv")).equals("prior-later"));
                    if (backend.equals("spark")) {
                        assertEquals("PUBLISHED", execution.at("/destinations/0/status").asText());
                        assertEquals("NOT_RUN", execution.at("/destinations/2/status").asText());
                    }
                    assertEquals("DESTINATION_FAILURE", category(execution));
                    assertFalse(execution.toString().contains(properties.getProperty("password")));
                    try (var rows = sql.executeQuery("SELECT id FROM " + table)) {
                        assertTrue(rows.next());
                        assertEquals(99, rows.getInt(1));
                        assertFalse(rows.next());
                    }
                    var savedQuality = Files.readString(root.resolve("quality.json"));
                    var threshold = request(failing.replace("id >= -1", "id > 0")).put("backend", backend);
                    assertEquals("QUALITY_THRESHOLD", category(body(post("execute", threshold), 422)));
                    assertEquals(savedQuality, Files.readString(root.resolve("quality.json")));
                    var success = request(failing.replace("(7),(-1)", "(7),(8)")).put("backend", backend);
                    var committed = body(post("execute", success), 200);
                    assertEquals("COMMITTED", committed.at("/destinations/1/status").asText());
                    assertEquals("2", committed.at("/destinations/1/stagedRecords").asText());
                    assertEquals("2", committed.at("/quality/checked/accepted").asText());
                    try (var rows = sql.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
                        assertTrue(rows.next());
                        assertEquals(7, rows.getInt(1));
                        assertTrue(rows.next());
                        assertEquals(8, rows.getInt(1));
                        assertFalse(rows.next());
                    }
                    sql.execute("TRUNCATE " + table);
                    sql.execute("INSERT INTO " + table + " VALUES (99)");
                }
                assertNoStagingFiles();
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private static String program() {
        return """
                PIPELINE ApiValues
                PARAM location STRING DEFAULT "values.csv"
                PARAM replacement STRING DEFAULT "fallback"
                SOURCE source_data FROM CSV $location
                    SCHEMA (id INTEGER, wide LONG, amount DECIMAL(24,6), day DATE, stamp TIMESTAMP, flag BOOLEAN, label STRING(12), note STRING)
                TRANSFORM projected AS SELECT source_data COLUMNS id, wide, amount, day, stamp, flag, label, note, $replacement AS fallback
                TRANSFORM chosen AS SORT projected BY id
                OUTPUT chosen TO JSON "result.json"
                OUTPUT chosen TO CSV "result.csv"
                """;
    }

    private static ObjectNode request(String program) { return JSON.createObjectNode().put("source", program).set("parameters", JSON.createObjectNode()); }
    private static HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(api.resolve(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }
    private static HttpResponse<String> post(String path, JsonNode body) throws Exception {
        return send(path, JSON.writeValueAsString(body), "application/json", null);
    }
    private static HttpResponse<String> upload(String filename, String contents) throws Exception {
        return send("workspace/datasets?filename=" + URLEncoder.encode(filename, StandardCharsets.UTF_8), contents,
                "application/octet-stream", "http://localhost:4200");
    }
    private static HttpResponse<String> send(String path, String json, String type, String origin) throws Exception {
        var builder = HttpRequest.newBuilder(api.resolve(path)).timeout(Duration.ofSeconds(150)).header("Content-Type", type);
        if (origin != null) builder.header("Origin", origin);
        return HTTP.send(builder.POST(HttpRequest.BodyPublishers.ofString(json)).build(), HttpResponse.BodyHandlers.ofString());
    }
    private static JsonNode body(HttpResponse<String> result, int status) throws Exception {
        assertEquals(status, result.statusCode(), result.body());
        return JSON.readTree(result.body());
    }
    private static String category(JsonNode response) { return response.at("/diagnostics/0/category").asText(); }

    private static boolean linkDirectory(Path link, Path outside) throws Exception {
        try {
            Files.createSymbolicLink(link, outside);
            return true;
        } catch (UnsupportedOperationException | java.io.IOException unavailable) {
            if (!System.getProperty("os.name").startsWith("Windows")) return false;
            var process = new ProcessBuilder("cmd.exe", "/d", "/c", "mklink", "/J", link.toString(), outside.toString())
                    .redirectErrorStream(true).start();
            process.getInputStream().readAllBytes();
            return process.waitFor() == 0;
        }
    }

    private static void assertNoStagingFiles() throws Exception {
        try (var paths = Files.walk(root)) {
            assertFalse(paths.anyMatch(path -> path.getFileName().toString().startsWith(".etl-")));
        }
    }

    private static void assertMatchesPublication(String status, boolean published) {
        if (published) assertEquals("PUBLISHED", status);
        else assertTrue(status.equals("NOT_PUBLISHED") || status.equals("NOT_RUN"), status);
    }
}
