package com.etldsl.integration;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.etldsl.backend.CredentialRedactor;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.StagedJson;
import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.google.gson.JsonParser;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.QuoteMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PipelineIT {
    private static final List<String> BACKENDS = List.of("hop", "spark");
    private static final Path ROOT = Path.of(System.getProperty("etl.root"));
    private static final String VERSION = System.getProperty("etl.version");
    private static final List<String> REVENUE_HEADER = List.of("country", "total_revenue", "total_orders");
    private static final List<List<String>> REVENUE_ROWS = List.of(List.of("Germany", "300", "1"), List.of("Poland", "450", "3"));

    @TempDir Path temp;

    @Test
    void visualizesCompiledBranchesWithoutExecutionOrCredentialDisclosure() throws Exception {
        String secret = "VisualizationSecret" + UUID.randomUUID().toString().replace("-", "");
        var file = Files.writeString(temp.resolve("graph.etl"), """
                PIPELINE GraphExample
                PARAM marker STRING
                CONNECTION absent POSTGRESQL HOST ENV "NO_GRAPH_HOST" PORT ENV "NO_GRAPH_PORT"
                    DATABASE ENV "NO_GRAPH_DB" USER ENV "NO_GRAPH_USER" PASSWORD ENV "GRAPH_AUTH"
                SOURCE items FROM CSV "missing.csv" SCHEMA (id INTEGER, code INTEGER, amount DECIMAL(12,2))
                    ON ERROR REJECT TO rejected
                SOURCE catalog FROM JSON "missing.json" SCHEMA (ref_code INTEGER, label STRING)
                TRANSFORM same AS UNION ALL items WITH items
                TRANSFORM chosen AS LOOKUP same WITH catalog ON (code TO ref_code) RETURN label AS description
                TRANSFORM joined AS LEFT JOIN chosen WITH catalog ON chosen.code = catalog.ref_code
                TRANSFORM clean AS VALIDATE joined RULE allowed CHECK id > 0 MESSAGE "Invalid <record>"
                TRANSFORM metrics AS QUALITY items
                TRANSFORM profile_data AS PROFILE chosen COLUMNS description
                TRANSFORM projected AS SELECT clean COLUMNS id, amount, $marker AS note
                OUTPUT projected TO CSV "destination.csv"
                OUTPUT rejected TO JSON "rejected.json"
                OUTPUT metrics TO POSTGRESQL "unavailable" CONNECTION absent MODE OVERWRITE
                """);
        var prior = Files.writeString(temp.resolve("destination.csv"), "untouched\n");
        var first = temp.resolve("graph.html");
        var second = temp.resolve("graph-copy.html");
        var environment = Map.of("GRAPH_AUTH", secret);
        var parameter = "marker=<script>alert(1)</script>" + secret;
        assertSuccess(cli(environment, "visualize", file, null, "--output", first.toString(), "--param", parameter));
        assertSuccess(cli(environment, "visualize", file, null, "--output", second.toString(), "--param", parameter));
        assertArrayEquals(Files.readAllBytes(first), Files.readAllBytes(second));
        var html = Files.readString(first);
        for (String token : List.of("<svg", "CSV source", "JSON source", "UNION ALL", "LOOKUP", "LEFT JOIN",
                "VALIDATE", "REJECTED ROWS", "QUALITY", "PROFILE", "POSTGRESQL · OVERWRITE", "DECIMAL(12,2)",
                "data-from=\"node-0\" data-to=\"node-3\"", "data-from=\"node-2\" data-to=\"node-4\"")) {
            assertTrue(html.contains(token), token);
        }
        assertFalse(html.contains("<script") || html.contains("GRAPH_AUTH") || html.contains(secret) || html.contains("missing.csv"));
        assertEquals("untouched\n", Files.readString(prior));
        assertFalse(Files.exists(temp.resolve("rejected.json")));
        var collision = cli(environment, "visualize", file, null, "--output", prior.toString(), "--param", parameter);
        assertEquals(1, collision.code(), collision.log());
        assertTrue(collision.log().contains("would replace a pipeline destination"), collision.log());
        var invalid = Files.writeString(temp.resolve("invalid-graph.etl"), "PIPELINE Broken\nSOURCE");
        var failure = cli("visualize", invalid, null, "--output", first.toString());
        assertEquals(2, failure.code(), failure.log());
        assertTrue(failure.log().contains("Syntax error"), failure.log());
        assertArrayEquals(Files.readAllBytes(first), Files.readAllBytes(second));
    }

    @Test
    void reportsMeasuredRowsAndCommittedDestinationsOnBothBackends() throws Exception {
        String schema = "etl_summary_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".appended (id integer)");
                sql.execute("CREATE TABLE " + schema + ".replaced (id integer)");
                sql.execute("CREATE TABLE " + schema + ".upserted (id integer PRIMARY KEY)");
                sql.execute("INSERT INTO " + schema + ".replaced VALUES (99)");
                sql.execute("INSERT INTO " + schema + ".upserted VALUES (1), (99)");
                Files.writeString(temp.resolve("summary-input.csv"), "id\n1\n2\nbad\n");
                Files.writeString(temp.resolve("summary-ref.json"), "[{\"key_id\":1},{\"key_id\":1},{\"key_id\":2}]");
                var file = Files.writeString(temp.resolve("summary.etl"), """
                        PIPELINE SummaryMetrics
                        SOURCE items FROM CSV "summary-input.csv" SCHEMA (id INTEGER) ON ERROR REJECT TO rejected
                        SOURCE reference FROM JSON "summary-ref.json" SCHEMA (key_id INTEGER)
                        TRANSFORM chosen AS VALIDATE items RULE more CHECK id > 1 ON ERROR SKIP
                        TRANSFORM joined AS JOIN items WITH reference ON items.id = reference.key_id
                        TRANSFORM no_rows AS LIMIT chosen 0
                        OUTPUT joined TO CSV "published.csv"
                        OUTPUT no_rows TO JSON "published.json"
                        OUTPUT items TO POSTGRESQL "%s.appended" MODE APPEND
                        OUTPUT chosen TO POSTGRESQL "%s.replaced" MODE OVERWRITE
                        OUTPUT items TO POSTGRESQL "%s.upserted" MODE UPSERT KEY (id)
                        """.formatted(schema, schema, schema));
                for (String backend : BACKENDS) {
                    sql.execute("TRUNCATE " + schema + ".appended");
                    var run = cli("run", file, backend);
                    assertSuccess(run);
                    var log = executionSummary(run.log());
                    assertTrue(log.contains("Status: SUCCESS") && log.contains("Backend: " + backend), log);
                    assertTrue(log.contains("  items: 3 records") && log.contains("  reference: 3 records"), log);
                    assertTrue(log.contains("  items: 2 accepted, 1 rejected, 0 skipped"), log);
                    assertTrue(log.contains("  chosen: 1 accepted, 0 rejected, 1 skipped"), log);
                    assertTrue(log.contains("CSV 'published.csv': PUBLISHED (3 records staged)"), log);
                    assertTrue(log.contains("JSON 'published.json': PUBLISHED (0 records staged)"), log);
                    assertTrue(log.contains(".appended' (APPEND): COMMITTED (2 records staged)"), log);
                    assertTrue(log.contains(".replaced' (OVERWRITE): COMMITTED (1 records staged)"), log);
                    assertTrue(log.contains(".upserted' (UPSERT): COMMITTED (2 records staged)"), log);
                    assertCsv(temp.resolve("published.csv"), List.of("id", "key_id"), List.of(),
                            List.of(row("1", "1"), row("1", "1"), row("2", "2")));
                    assertEquals("[]", Files.readString(temp.resolve("published.json")));
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".appended ORDER BY id", 1, 2);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".replaced", 2);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".upserted ORDER BY id", 1, 2, 99);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void reportsFailedAndIndependentPublicationOutcomesAccurately() throws Exception {
        String schema = "etl_summary_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".guard (id integer CHECK (id < 0))");
                sql.execute("INSERT INTO " + schema + ".guard VALUES (-99)");
                var input = Files.writeString(temp.resolve("failure-input.csv"), "id\n1\n");
                var program = """
                        PIPELINE SummaryFailure
                        SOURCE items FROM CSV "failure-input.csv" SCHEMA (id INTEGER) %s
                        OUTPUT items TO CSV "prior.csv"
                        OUTPUT items TO POSTGRESQL "%s.guard" MODE OVERWRITE
                        OUTPUT items TO JSON "prior.json"
                        """;
                var file = temp.resolve("summary-failure.etl");
                var csv = temp.resolve("prior.csv");
                var json = temp.resolve("prior.json");
                for (String backend : BACKENDS) {
                    Files.writeString(input, "id\n1\n");
                    Files.writeString(csv, "old\n");
                    Files.writeString(json, "[{\"id\":99}]");
                    Files.writeString(file, program.formatted("", schema));
                    var error = cli("run", file, backend);
                    assertEquals(1, error.code(), error.log());
                    assertTrue(error.log().contains("SQLSTATE 23514"), error.log());
                    var log = executionSummary(error.log());
                    assertTrue(log.contains("Status: FAILED") && log.contains(".guard' (OVERWRITE): FAILED (1 records staged)"), log);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".guard", -99);
                    assertPublicationMatches(log, "CSV 'prior.csv'", !Files.readString(csv).equals("old\n"));
                    assertPublicationMatches(log, "JSON 'prior.json'", !Files.readString(json).equals("[{\"id\":99}]"));
                    if (backend.equals("spark")) {
                        assertTrue(log.contains("CSV 'prior.csv': PUBLISHED") && log.contains("JSON 'prior.json': NOT_RUN"), log);
                    }

                    Files.writeString(input, "id\n1\nbad\n");
                    for (String policy : List.of("", "ON ERROR SKIP MAX ERRORS 0")) {
                        Files.writeString(file, program.formatted(policy, schema));
                        var priorCsv = Files.readString(csv);
                        var priorJson = Files.readString(json);
                        var failure = cli("run", file, backend);
                        assertEquals(1, failure.code(), failure.log());
                        assertTrue(failure.log().contains(policy.isEmpty() ? "Invalid text for INTEGER" : "exceeded MAX ERRORS"), failure.log());
                        var cancelled = executionSummary(failure.log());
                        assertTrue(cancelled.contains("Status: FAILED") && !cancelled.contains(": PUBLISHED")
                                && !cancelled.contains(": COMMITTED"), cancelled);
                        assertEquals(priorCsv, Files.readString(csv));
                        assertEquals(priorJson, Files.readString(json));
                        assertDatabaseInts(sql, "SELECT id FROM " + schema + ".guard", -99);
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private String executionSummary(String output) {
        int start = output.indexOf("Execution summary");
        assertTrue(start >= 0, output);
        return output.substring(start);
    }

    private void assertPublicationMatches(String summary, String label, boolean published) {
        if (published) assertTrue(summary.contains(label + ": PUBLISHED (1 records staged)"), summary);
        else assertTrue(summary.contains(label + ": NOT_RUN") || summary.contains(label + ": NOT_PUBLISHED"), summary);
    }

    @Test
    void previewsTypedBranchesAndQualityWithoutPublishing() throws Exception {
        var parts = Files.createDirectory(temp.resolve("parts"));
        var header = "id,code,note,amount,stamp,active\n";
        Files.writeString(parts.resolve("a.csv"), header
                + "1,1,Żaneta,123456789012345.123456,2026-04-30T12:15:00.123456,true\n"
                + "2,1,\"\",1.000001,,false\n");
        Files.writeString(parts.resolve("b.csv"), header
                + "3,2,\"   \",2.50,,true\n4,8,,3.00,,true\n5,2,bad,invalid,,true\n");
        Files.writeString(temp.resolve("ref.json"), """
                [{"ref_code":1,"description":"low","priority":1},{"ref_code":1,"description":"high","priority":2},
                 {"ref_code":2,"description":"other","priority":1}]
                """);
        var dsl = """
                PIPELINE PreviewBranches
                PARAM path STRING DEFAULT "missing/*.csv"
                CONNECTION absent POSTGRESQL HOST ENV "NO_PREVIEW_HOST" PORT ENV "NO_PREVIEW_PORT"
                    DATABASE ENV "NO_PREVIEW_DB" USER ENV "NO_PREVIEW_USER" PASSWORD ENV "NO_PREVIEW_PASSWORD"
                SOURCE items FROM CSV $path SCHEMA (id INTEGER, code INTEGER, note STRING, amount DECIMAL(24,6),
                    stamp TIMESTAMP, active BOOLEAN) ON ERROR REJECT TO rejected MAX ERRORS 1
                SOURCE reference FROM JSON "ref.json" SCHEMA (ref_code INTEGER, description STRING, priority INTEGER)
                TRANSFORM ordered AS SORT items BY id
                TRANSFORM kept AS FILTER items WHERE active IS NOT NULL
                TRANSFORM chosen AS LOOKUP kept WITH reference ON (code TO ref_code)
                    RETURN description AS selected_label ON DUPLICATE FIRST BY priority DESC
                TRANSFORM joined AS JOIN chosen WITH reference ON chosen.code = reference.ref_code
                TRANSFORM grouped AS GROUP joined BY selected_label AGGREGATE COUNT(id) AS hits, SUM(amount) AS total
                TRANSFORM ranked AS SORT grouped BY hits DESC
                TRANSFORM top AS LIMIT ranked 1
                TRANSFORM empty_rows AS FILTER items WHERE id < 0
                TRANSFORM counts AS QUALITY items
                TRANSFORM detail AS PROFILE items COLUMNS note
                TRANSFORM unrelated AS VALIDATE items RULE fail CHECK FALSE
                OUTPUT unrelated TO CSV "destination.csv"
                OUTPUT unrelated TO JSON "destination.json"
                OUTPUT unrelated TO POSTGRESQL "unused" CONNECTION absent CREATE IF NOT EXISTS
                """;
        var program = Files.writeString(temp.resolve("preview.etl"), dsl);
        var bad = Files.writeString(temp.resolve("threshold-preview.etl"), dsl.replace("MAX ERRORS 1", "MAX ERRORS 0"));
        var csv = Files.writeString(temp.resolve("destination.csv"), "existing\n");
        var json = Files.writeString(temp.resolve("destination.json"), "[]");
        for (String backend : BACKENDS) {
            var sample = cli("preview", program, backend, "--param", "path=parts/*.csv", "--dataset", "ordered", "--limit", "4");
            assertSuccess(sample);
            assertTrue(sample.log().contains("\"Żaneta\"") && sample.log().contains("123456789012345.123456"), sample.log());
            assertTrue(sample.log().contains("2026-04-30T12:15:00.123456") && sample.log().contains("\"   \""), sample.log());
            assertTrue(sample.log().contains("\"\"") && sample.log().contains("NULL") && sample.log().contains("false"), sample.log());
            var ranked = cli("preview", program, backend, "--param", "path=parts/*.csv", "--dataset", "top", "--limit", "1");
            assertSuccess(ranked);
            assertTrue(ranked.log().contains("\"high\"") && ranked.log().contains("246913578024692.246914"), ranked.log());
            assertTrue(ranked.log().contains("Displayed 1 row(s), limit 1"), ranked.log());
            for (var check : List.of(row("rejected", "\"invalid\""), row("reference", "\"low\""), row("counts", "80.000000"),
                    row("detail", "non_null_count"), row("empty_rows", "No rows."))) {
                var result = cli("preview", program, backend, "--param", "path=parts/*.csv", "--dataset", check.getFirst());
                assertSuccess(result);
                assertTrue(result.log().contains(check.get(1)), result.log());
            }
            var failure = cli("preview", bad, backend, "--param", "path=parts/*.csv", "--dataset", "top", "--limit", "1");
            assertEquals(1, failure.code(), failure.log());
            assertTrue(failure.log().contains("exceeded MAX ERRORS 0") && !failure.log().contains("Preview of"), failure.log());
        }
        var invalid = cli("preview", program, "hop", "--param", "path=parts/*.csv", "--dataset", "items", "--limit", "0");
        assertEquals(2, invalid.code(), invalid.log());
        assertTrue(invalid.log().contains("positive integer"), invalid.log());
        var unknown = cli("preview", program, "spark", "--param", "path=parts/*.csv", "--dataset", "missing");
        assertEquals(2, unknown.code(), unknown.log());
        assertTrue(unknown.log().contains("Unknown dataset 'missing'"), unknown.log());
        assertEquals("existing\n", Files.readString(csv));
        assertEquals("[]", Files.readString(json));
        assertFalse(Files.exists(temp.resolve("artifacts")));
        assertNoJsonStages();
    }

    @Test
    void previewsPostgresQueriesAndSchemasWithoutCreatingOrChangingTables() throws Exception {
        String schema = "etl_preview_" + UUID.randomUUID().toString().replace("-", "");
        var environment = queryEnvironment(System.getenv().getOrDefault("ETL_PG_USER", "etl"),
                System.getenv().getOrDefault("ETL_PG_PASSWORD", ""));
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".existing (id integer)");
                sql.execute("INSERT INTO " + schema + ".existing VALUES (99)");
                var program = Files.writeString(temp.resolve("postgres-preview.etl"), """
                        PIPELINE PreviewPostgres
                        """ + queryConnection() + """
                        SOURCE input FROM POSTGRESQL QUERY "SELECT id, current_setting('transaction_read_only')::varchar(3) AS mode FROM %s.existing"
                            CONNECTION reader SCHEMA INFER
                        TRANSFORM keys_only AS SELECT input COLUMNS id
                        OUTPUT keys_only TO POSTGRESQL "%s.existing" MODE OVERWRITE
                        OUTPUT keys_only TO POSTGRESQL "%s.proposed" CREATE IF NOT EXISTS
                        """.formatted(schema, schema, schema));
                var inspect = cli(environment, "schema", program, null, "--dataset", "input");
                assertSuccess(inspect);
                assertTrue(inspect.log().contains("mode  STRING(3)"), inspect.log());
                for (String backend : BACKENDS) {
                    var result = cli(environment, "preview", program, backend, "--dataset", "input");
                    assertSuccess(result);
                    assertTrue(result.log().contains("99") && result.log().contains("\"on\""), result.log());
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".existing", 99);
                    assertNull(sqlString(sql, "SELECT to_regclass('" + schema + ".proposed')::text"));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void inspectsCompiledSchemasWithoutAccessingDestinations() throws Exception {
        Files.writeString(temp.resolve("items.csv"), "id,label,amount,posted\n2147483648,hello,123.456,2026-04-30\n");
        var program = Files.writeString(temp.resolve("schemas.etl"), """
                PIPELINE InspectSchemas
                PARAM path STRING DEFAULT "missing.csv"
                CONNECTION absent POSTGRESQL HOST ENV "NO_SCHEMA_HOST" PORT ENV "NO_SCHEMA_PORT"
                    DATABASE ENV "NO_SCHEMA_DB" USER ENV "NO_SCHEMA_USER" PASSWORD ENV "NO_SCHEMA_PASSWORD"
                SOURCE items FROM CSV $path SCHEMA INFER OVERRIDE (label STRING(12)) ON ERROR REJECT TO rejected
                SOURCE explicit_rows FROM POSTGRESQL "not_needed" CONNECTION absent
                    SCHEMA (id INTEGER, active BOOLEAN, moment TIMESTAMP)
                TRANSFORM selected AS SELECT items COLUMNS posted, label, amount, id
                TRANSFORM counts AS QUALITY items
                OUTPUT selected TO CSV "destination.csv"
                OUTPUT counts TO JSON "destination.json"
                OUTPUT explicit_rows TO POSTGRESQL "unused" CONNECTION absent CREATE IF NOT EXISTS
                """);
        var csv = Files.writeString(temp.resolve("destination.csv"), "existing\n");
        var all = cli("schema", program, null, "--param", "path=items.csv");
        assertSuccess(all);
        var schemas = all.log().replace("\r\n", "\n");
        assertTrue(schemas.contains("items\n  id  LONG\n  label  STRING(12)\n  amount  DECIMAL(6,3)\n  posted  DATE"),
                all.log());
        assertTrue(schemas.contains("selected\n  posted  DATE\n  label  STRING(12)\n  amount  DECIMAL(6,3)\n  id  LONG"), all.log());
        assertTrue(schemas.contains("explicit_rows\n  id  INTEGER\n  active  BOOLEAN\n  moment  TIMESTAMP"), all.log());
        assertTrue(all.log().contains("  _etl_reason  STRING") && all.log().contains("  rejected_records  LONG"), all.log());
        var one = cli("schema", program, "spark", "--param", "path=items.csv", "--dataset", "selected");
        assertSuccess(one);
        assertFalse(one.log().contains("explicit_rows"), one.log());
        assertTrue(one.log().replace("\r\n", "\n").contains("selected\n  posted  DATE"), one.log());
        var missing = cli("schema", program, null, "--param", "path=items.csv", "--dataset", "missing");
        assertEquals(2, missing.code(), missing.log());
        assertTrue(missing.log().contains("Unknown dataset 'missing'") && missing.log().contains("Available datasets:"), missing.log());
        assertEquals("existing\n", Files.readString(csv));
        assertFalse(Files.exists(temp.resolve("destination.json")));
    }

    @Test
    void masksAuthenticationFieldsInDiagnosticText() {
        var credentials = new CredentialRedactor();
        credentials.include("known + secret");
        var actual = credentials.redact("jdbc:postgresql://user:other@localhost/data?sslpassword=private&port=1"
                + " passwd='also private' value=known+%2B+secret");
        assertEquals("jdbc:postgresql://[redacted]@localhost/data?sslpassword=[redacted]&port=1"
                + " passwd=[redacted] value=[redacted]", actual);
    }

    @Test
    void protectsPostgresCredentialsDuringValidationExecutionAndExport() throws Exception {
        String schema = "etl_ux_" + UUID.randomUUID().toString().replace("-", "");
        String reader = schema + "_read";
        String readSecret = "Read probe +" + UUID.randomUUID();
        String wrong = "Wrong probe +" + UUID.randomUUID();
        String writeSecret = System.getenv().getOrDefault("ETL_PG_PASSWORD", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE ROLE " + reader + " LOGIN PASSWORD '" + readSecret + "'");
                sql.execute("CREATE TABLE " + schema + ".source (id integer)");
                sql.execute("CREATE TABLE " + schema + ".target (id integer)");
                sql.execute("INSERT INTO " + schema + ".source VALUES (7)");
                sql.execute("INSERT INTO " + schema + ".target VALUES (99)");
                sql.execute("GRANT USAGE ON SCHEMA " + schema + " TO " + reader);
                sql.execute("GRANT SELECT ON " + schema + ".source TO " + reader);
                var environment = new HashMap<>(queryEnvironment(reader, readSecret));
                environment.put("AUTH_READ_PIN", readSecret);
                environment.put("AUTH_WRITE_PIN", writeSecret);
                environment.put("WRITE_USER", System.getenv().getOrDefault("ETL_PG_USER", "etl"));
                var program = """
                        PIPELINE CredentialSafety
                        PARAM marker STRING DEFAULT "test-display"
                        CONNECTION reader POSTGRESQL HOST ENV "QUERY_HOST" PORT ENV "QUERY_PORT"
                            DATABASE ENV "QUERY_DB" USER ENV "QUERY_USER" PASSWORD ENV "AUTH_READ_PIN"
                        CONNECTION writer POSTGRESQL HOST ENV "QUERY_HOST" PORT ENV "QUERY_PORT"
                            DATABASE ENV "QUERY_DB" USER ENV "WRITE_USER" PASSWORD ENV "AUTH_WRITE_PIN"
                        SOURCE input FROM POSTGRESQL "%s.source" CONNECTION reader SCHEMA (id INTEGER)
                        TRANSFORM visible AS SELECT input COLUMNS id, $marker AS label
                        OUTPUT input TO POSTGRESQL "%s.target" CONNECTION writer MODE OVERWRITE
                        """.formatted(schema, schema);
                var named = Files.writeString(temp.resolve("credentials.etl"), program);
                var fallback = Files.writeString(temp.resolve("default-credentials.etl"), program.replace(" CONNECTION reader", ""));
                var explain = cli(environment, "explain", named, null, "--param", "marker=" + readSecret);
                assertSuccess(explain);
                assertTrue(explain.log().contains("[redacted]"), explain.log());
                assertNoPassword(explain.log(), readSecret);
                var rejectedExport = cli(environment, "compile", named, "hop", "--param", "marker=" + writeSecret);
                assertEquals(2, rejectedExport.code(), rejectedExport.log());
                assertTrue(rejectedExport.log().contains("Use a connection environment reference"), rejectedExport.log());
                assertNoPassword(rejectedExport.log(), writeSecret);
                assertSuccess(cli(environment, "compile", named, "hop"));
                var metadata = temp.resolve("artifacts/metadata");
                try (var artifacts = Files.walk(metadata)) {
                    var entries = artifacts.filter(Files::isRegularFile).toList();
                    var text = new StringBuilder(Files.readString(temp.resolve("artifacts/CredentialSafety.hpl")));
                    for (var entry : entries) text.append(Files.readString(entry));
                    assertTrue(text.toString().contains("${AUTH_READ_PIN}"));
                    assertTrue(text.toString().contains("${AUTH_WRITE_PIN}"));
                    assertNoPassword(text.toString(), readSecret);
                    assertNoPassword(text.toString(), writeSecret);
                }
                for (String backend : BACKENDS) {
                    var success = cli(environment, "run", named, backend);
                    assertSuccess(success);
                    assertNoPassword(success.log(), readSecret);
                    assertNoPassword(success.log(), writeSecret);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".target", 7);
                    var invalid = new HashMap<>(environment);
                    invalid.put("AUTH_READ_PIN", wrong);
                    var failed = cli(invalid, "run", named, backend, "--debug");
                    assertEquals(1, failed.code(), failed.log());
                    assertTrue(failed.log().contains("SQLSTATE 28P01") && failed.log().contains("Technical details"), failed.log());
                    assertNoPassword(failed.log(), wrong);
                    assertNoPassword(failed.log(), writeSecret);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".target", 7);
                }
                var invalidDefault = new HashMap<>(environment);
                invalidDefault.put("ETL_PG_PASSWORD", wrong);
                var defaultFailure = cli(invalidDefault, "run", fallback, "hop");
                assertEquals(1, defaultFailure.code(), defaultFailure.log());
                assertTrue(defaultFailure.log().contains("SQLSTATE 28P01"), defaultFailure.log());
                assertFalse(defaultFailure.log().contains("Technical details"), defaultFailure.log());
                assertNoPassword(defaultFailure.log(), wrong);
                var unset = new HashMap<>(environment);
                unset.put("AUTH_READ_PIN", "");
                var missing = cli(unset, "validate", named, null, "--check-destinations");
                assertEquals(1, missing.code(), missing.log());
                assertTrue(missing.log().contains("Configuration error") && missing.log().contains("AUTH_READ_PIN"), missing.log());
                assertDatabaseInts(sql, "SELECT id FROM " + schema + ".target", 7);
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
                sql.execute("DROP ROLE IF EXISTS " + reader);
            }
        }
    }

    @Test
    void checksBackendCapabilitiesWithoutStartingExecutionOrChangingDestinations() throws Exception {
        var file = Files.writeString(temp.resolve("capabilities.etl"), """
                PIPELINE CapabilityCheck
                SOURCE input FROM CSV "input.csv" SCHEMA (id INTEGER)
                OUTPUT input TO CSV "destination.csv"
                """);
        var destination = Files.writeString(temp.resolve("destination.csv"), "id\n99\n");
        for (String backend : BACKENDS) {
            assertSuccess(cli("validate", file, backend));
            var explanation = cli("explain", file, backend);
            assertSuccess(explanation);
            assertTrue(explanation.log().contains("PIPELINE CapabilityCheck"), explanation.log());
        }
        var unsupported = cli("compile", file, "spark");
        assertEquals(2, unsupported.code(), unsupported.log());
        assertTrue(unsupported.log().contains("Backend compatibility error"), unsupported.log());
        assertTrue(unsupported.log().contains("Backend 'spark' does not support native pipeline export"), unsupported.log());
        assertTrue(unsupported.log().contains("Use --backend hop"), unsupported.log());
        assertFalse(Files.exists(temp.resolve("artifacts/CapabilityCheck.hpl")));
        var unavailable = cli("validate", file, null, "--backend", "hop");
        assertEquals(2, unavailable.code(), unavailable.log());
        assertTrue(unavailable.log().contains("is unavailable"), unavailable.log());
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/CapabilityCheck.hpl")));
        assertEquals("id\n99\n", Files.readString(destination));
    }

    @Test
    void presentsConsistentCliDiagnosticsWithAnOptionalTrace() throws Exception {
        var file = temp.resolve("diagnostics.etl");
        var program = """
                PIPELINE Diagnostics
                SOURCE customers FROM CSV "customers.csv" SCHEMA (id INTEGER, name STRING, amount DECIMAL(8,2))
                TRANSFORM selected AS FILTER customers WHERE salary > 1000
                OUTPUT selected TO CSV "selected.csv"
                """;
        Files.writeString(file, program);
        for (String command : List.of("validate", "explain", "compile", "run")) {
            var result = cli(command, file, command.equals("compile") || command.equals("run") ? "hop" : null);
            assertEquals(2, result.code(), result.log());
            assertTrue(result.log().contains("Semantic error at line 3, column 46"), result.log());
            assertTrue(result.log().contains("Unknown column 'salary' in 'customers'."), result.log());
            assertTrue(result.log().contains("Available columns: id, name, amount"), result.log());
            assertTrue(result.log().contains("Suggestion: Check the column name"), result.log());
            assertFalse(result.log().contains("Technical details"), result.log());
        }
        var debug = cli("validate", file, null, "--debug");
        assertEquals(2, debug.code(), debug.log());
        assertTrue(debug.log().contains("Technical details") && debug.log().contains("CompilationException"), debug.log());
        Files.writeString(file, program.replace("FILTER customers", "FILTER missing"));
        assertTrue(cli("validate", file, null).log().contains("Available datasets: customers"));
        Files.writeString(file, program.replace("FILTER customers WHERE salary > 1000", "FILTER customers WHERE"));
        var syntax = cli("validate", file, null);
        assertEquals(2, syntax.code(), syntax.log());
        assertTrue(syntax.log().contains("Syntax error at line "), syntax.log());
        var options = cli("validate", file, null, "--bad-option");
        assertEquals(2, options.code(), options.log());
        assertTrue(options.log().contains("Configuration error"), options.log());
        assertFalse(Files.exists(temp.resolve("selected.csv")));
    }

    @Test
    void revenueCsvMatchesExpectedOnBothRuntimes() throws Exception {
        var file = example("revenue.etl");
        assertEquals(0, cli("validate", file, null).code());
        assertTrue(cli("explain", file, null).log().contains("INNER JOIN"));
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.readString(temp.resolve("artifacts/RevenueReport.hpl")).contains("MergeJoin"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/project-config.json")));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/revenue.csv"), REVENUE_HEADER, List.of(1, 2), REVENUE_ROWS);
        }
        var invalid = cli("validate", ROOT.resolve("examples/invalid-type.etl"), null);
        assertEquals(2, invalid.code(), invalid.log());
        assertTrue(invalid.log().contains("Incompatible operand types"), invalid.log());
    }

    @Test
    void projectionsDistinctAverageAndEmptyGroupsMatchExpected() throws Exception {
        var file = temp.resolve("operations.etl");
        Files.writeString(temp.resolve("values.csv"), """
                id,region,amount,enabled
                1,N,1.00000001,true
                2,N,1.00000002,TRUE
                2,N,1.00000002,TRUE
                3,N,,false
                4,,4,true
                5,n,2,true
                6,"a,b",1,true
                """);
        Files.writeString(temp.resolve("precision.csv"), "amount\n"
                + "0.00000001\n".repeat(10_000) + "0\n".repeat(10_001));
        Files.writeString(file, """
                PIPELINE Operators
                SOURCE rows FROM CSV "values.csv" SCHEMA (id INTEGER, region STRING, amount DECIMAL, enabled BOOLEAN)
                TRANSFORM keep AS FILTER rows WHERE enabled OR (NOT enabled AND amount IS NULL)
                TRANSFORM calculated AS MAP keep ADD (amount * 2 + 1) / 2 AS adjusted, CAST(id AS STRING) AS number_text
                TRANSFORM picked AS SELECT calculated COLUMNS region, id, CAST(number_text AS LONG) AS number_value, adjusted
                TRANSFORM renamed AS RENAME picked COLUMNS region TO area
                TRANSFORM deduped AS DISTINCT renamed
                TRANSFORM stats AS GROUP deduped BY area AGGREGATE AVG(adjusted) AS average_amount, COUNT(adjusted) AS non_null, COUNT(*) AS all_rows
                TRANSFORM no_rows AS FILTER rows WHERE id < 0
                TRANSFORM global_stats AS GROUP no_rows AGGREGATE SUM(amount) AS total, AVG(amount) AS average_amount, COUNT(*) AS count_rows
                TRANSFORM none AS GROUP no_rows BY region AGGREGATE SUM(amount) AS total
                SOURCE samples FROM CSV "precision.csv" SCHEMA (amount DECIMAL)
                TRANSFORM mean AS GROUP samples AGGREGATE AVG(amount) AS rounded_average
                TRANSFORM precision_check AS SELECT mean COLUMNS rounded_average,
                    99999999999999999999.99999999 / 1 AS wide_quotient,
                    CAST(2147483647.9 AS INTEGER TRUNCATE) AS truncated_max
                OUTPUT stats TO CSV "stats.csv"
                OUTPUT global_stats TO CSV "global.csv"
                OUTPUT none TO CSV "none.csv"
                OUTPUT precision_check TO CSV "precise.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("stats.csv"), List.of("area", "average_amount", "non_null", "all_rows"),
                    List.of(1, 2, 3), List.of(List.of("N", "1.50000002", "2", "3"), row(null, "4.5", "1", "1"),
                            List.of("n", "2.5", "1", "1"), List.of("a,b", "1.5", "1", "1")));
            assertCsv(temp.resolve("global.csv"), List.of("total", "average_amount", "count_rows"),
                    List.of(0, 1, 2), List.of(row(null, null, "0")));
            assertCsv(temp.resolve("none.csv"), List.of("region", "total"), List.of(1), List.of());
            assertCsv(temp.resolve("precise.csv"), List.of("rounded_average", "wide_quotient", "truncated_max"),
                    List.of(0, 1, 2), List.of(List.of("0", "99999999999999999999.99999999", "2147483647")));
        }
    }

    @Test
    void runtimeConversionErrorsPreserveExistingOutput() throws Exception {
        Files.writeString(temp.resolve("bad.csv"), "amount\n1\ninvalid\n");
        var target = Files.writeString(temp.resolve("existing.csv"), "amount\n50\n");
        var file = Files.writeString(temp.resolve("invalid-data.etl"), """
                PIPELINE BrokenData
                SOURCE rows FROM CSV "bad.csv" SCHEMA (amount DECIMAL)
                OUTPUT rows TO CSV "existing.csv"
                """);
        assertEquals(0, cli("validate", file, null).code());
        for (String backend : BACKENDS) {
            var result = cli("run", file, backend);
            assertEquals(1, result.code(), result.log());
            assertTrue(result.log().contains("Invalid text for DECIMAL"), result.log());
            assertEquals("amount\n50\n", Files.readString(target));
        }
    }

    @Test
    void compositeJoinPreservesDuplicatesAndRejectsNullKeys() throws Exception {
        Files.writeString(temp.resolve("left.csv"), "id,region,label\n1,N,left\n1,N,left\n1,n,case\n,N,missing\n");
        Files.writeString(temp.resolve("right.csv"), "id,region,label\n1,N,right\n1,N,right\n1,N,second\n,N,missing\n");
        var file = Files.writeString(temp.resolve("join.etl"), """
                PIPELINE JoinExample
                SOURCE a FROM CSV "left.csv" SCHEMA (id INTEGER, region STRING, label STRING)
                SOURCE b FROM CSV "right.csv" SCHEMA (id INTEGER, region STRING, label STRING)
                TRANSFORM j AS JOIN a WITH b ON a.id = b.id AND b.region = a.region
                TRANSFORM p AS SELECT j COLUMNS label, b_label
                OUTPUT p TO CSV "joined.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("joined.csv"), List.of("label", "b_label"), List.of(),
                    List.of(List.of("left", "right"), List.of("left", "right"), List.of("left", "right"),
                            List.of("left", "right"), List.of("left", "second"), List.of("left", "second")));
        }
    }

    @Test
    void validationPreservesRowsAndAcceptsEmptyDatasets() throws Exception {
        var file = example("validation.etl");
        Files.copy(ROOT.resolve("datasets/transactions.csv"), temp.resolve("datasets/transactions.csv"));
        Files.writeString(temp.resolve("datasets/quality-keys.csv"), "id,code\n1,\n1,\"\"\n2,\n3,   \n");
        Files.writeString(file, Files.readString(file) + """

                SOURCE keys FROM CSV "../datasets/quality-keys.csv" SCHEMA (id INTEGER, code STRING)
                TRANSFORM composite AS VALIDATE keys RULE combined UNIQUE (id, code)
                TRANSFORM none AS FILTER composite WHERE FALSE
                TRANSFORM empty_checked AS VALIDATE none
                    RULE never CHECK FALSE, RULE code_required REQUIRED code, RULE code_key UNIQUE (code)
                OUTPUT composite TO CSV "../output/quality-keys.csv"
                OUTPUT empty_checked TO CSV "../output/quality-empty.csv"
                """);
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/ValidateTransactions.hpl")));
        var out = temp.resolve("output");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(out.resolve("validated-transactions.csv"),
                    List.of("transaction_id", "customer", "business_date", "booked_at", "amount"), List.of(),
                    List.of(row("101", "Café😊", "2024-02-29", "2024-02-29T14:15:16.123456", "1234.5600"),
                            row("102", "Acme", "2024-02-29", "2024-02-29T17:05:00.000000", "0.0105"),
                            row("103", "Acme", "2024-03-31", "2024-03-31T02:30:00.000001", "9999999999999999.9999"),
                            row("104", "Acme", "2024-01-01", "2024-01-01T12:00:00.000000", "3.2500")));
            assertCsv(out.resolve("quality-keys.csv"), List.of("id", "code"), List.of(),
                    List.of(row("1", null), row("1", ""), row("2", null), row("3", "   ")));
            assertCsv(out.resolve("quality-empty.csv"), List.of("id", "code"), List.of(), List.of());
        }
    }

    @Test
    void validationReportsDistinctFailuresBeforeDownstreamDiscard() throws Exception {
        record Invalid(String data, String rule, String reason) {}
        var cases = List.of(
                new Invalid("1,ok\n2,wrong\n", "CHECK code = \"ok\" OR code = \"valid\"", "CHECK evaluated to FALSE."),
                new Invalid("1,ok\n2,\n", "CHECK code = \"ok\"", "CHECK evaluated to NULL."),
                new Invalid("1,ok\n2,\n", "REQUIRED code", "Required field 'code' is NULL."),
                new Invalid("1,ok\n2,\"\"\n", "REQUIRED code", "Required field 'code' is empty."),
                new Invalid("1,ok\n2,\" \u00A0\u3000\"\n", "REQUIRED code", "Required field 'code' is whitespace-only."),
                new Invalid("1,\"\"\n2,ok\n3,\"\"\n", "UNIQUE (code)", "Duplicate key for columns [code]."),
                new Invalid("1,\n1,\"\"\n1,\n", "UNIQUE (id, code)", "Duplicate key for columns [id, code]."));
        for (var invalid : cases) {
            Files.writeString(temp.resolve("quality.csv"), "id,code\n" + invalid.data());
            var file = Files.writeString(temp.resolve("quality.etl"), """
                    PIPELINE FailQuality
                    SOURCE records FROM CSV "quality.csv" SCHEMA (id INTEGER, code STRING)
                    TRANSFORM checked AS VALIDATE records
                        RULE ready CHECK id > 0,
                        RULE problem %s MESSAGE "Review the input."
                    TRANSFORM dropped AS FILTER checked WHERE FALSE
                    TRANSFORM empty AS LIMIT dropped 0
                    OUTPUT empty TO CSV "should-not-write.csv"
                    """.formatted(invalid.rule()));
            for (String backend : BACKENDS) {
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains("VALIDATE 'checked' on dataset 'records', rule 'problem': "
                        + invalid.reason() + " Review the input."), result.log());
                assertFalse(Files.exists(temp.resolve("should-not-write.csv")));
            }
        }
    }

    @Test
    void rejectsConversionsAndValidationWithExactlyOneOriginalRecordPerFailure() throws Exception {
        var file = example("quality-reject.etl");
        Files.copy(ROOT.resolve("datasets/quality-records.csv"), temp.resolve("datasets/quality-records.csv"));
        var output = temp.resolve("output");
        var columns = List.of("id", "code", "quantity", "amount", "label");
        var rejectedColumns = new ArrayList<>(columns);
        rejectedColumns.addAll(List.of("_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason"));
        assertSuccess(cli("compile", file, "hop"));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(output.resolve("quality-valid.csv"), columns, List.of(),
                    List.of(row("1", "ok", "3", "1.25", "GOOD"), row("12", "ok", "4", "1.25", "")));
            assertCsv(output.resolve("quality-conversion-errors.csv"), rejectedColumns, List.of(), List.of(
                    row("5", "ok", "oops", "1.25", "OK", "orders", "orders", "quantity", "INVALID_CONVERSION",
                            "orders.quantity: Invalid text for INTEGER"),
                    row("6", "ok", "2147483648", "1.25", "OK", "orders", "orders", "quantity", "NUMERIC_OVERFLOW",
                            "orders.quantity: numeric overflow for INTEGER"),
                    row("7", "ok", "3", "1.234", "OK", "orders", "orders", "amount", "PRECISION_LOSS",
                            "orders.amount: precision loss for DECIMAL(5,2)"),
                    row("8", "ok", "0", "1.25", "TooLong", "orders", "orders", "label", "STRING_TRUNCATION",
                            "orders.label: string truncation would exceed STRING(4)")));
            assertCsv(output.resolve("quality-validation-errors.csv"), rejectedColumns, List.of(), List.of(
                    row("2", null, "3", "2.50", "OK", "orders", "clean", "code_required", "REQUIRED",
                            "Required field 'code' is NULL. Enter an order code."),
                    row("3", "", "1", "2.50", "OK", "orders", "clean", "code_required", "REQUIRED",
                            "Required field 'code' is empty. Enter an order code."),
                    row("4", "   ", "1", "3.00", "OK", "orders", "clean", "code_required", "REQUIRED",
                            "Required field 'code' is whitespace-only. Enter an order code."),
                    row("9", "dup", "2", "1.25", "OK", "orders", "clean", "order_key", "DUPLICATE_KEY",
                            "Duplicate key for columns [code, quantity]."),
                    row("10", "dup", "2", "1.25", "OK", "orders", "clean", "order_key", "DUPLICATE_KEY",
                            "Duplicate key for columns [code, quantity]."),
                    row("11", "other", "-5", "1.25", "OK", "orders", "clean", "positive_quantity", "CHECK_FALSE",
                            "CHECK evaluated to FALSE.")));
        }
    }

    private static final List<String> QUALITY_HEADER = List.of("stage", "total_records", "accepted_records",
            "invalid_records", "skipped_records", "rejected_records", "acceptance_percent", "error_percent");

    @Test
    void reportsStageQualityBeforeLimitsAndCountsEachInvalidRowOnce() throws Exception {
        var file = example("quality-monitor.etl");
        Files.copy(ROOT.resolve("datasets/quality-records.csv"), temp.resolve("datasets/quality-records.csv"));
        var output = temp.resolve("output");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(output.resolve("quality-monitor-preview.csv"),
                    List.of("id", "code", "quantity", "amount", "label"), List.of(), List.of());
            assertCsv(output.resolve("quality-monitor-source.csv"), QUALITY_HEADER, List.of(),
                    List.of(row("orders", "12", "8", "4", "4", "0", "66.666667", "33.333333")));
            assertCsv(output.resolve("quality-monitor-validation.csv"), QUALITY_HEADER, List.of(),
                    List.of(row("clean", "8", "2", "6", "0", "6", "25.000000", "75.000000")));
            assertCsv(output.resolve("quality-monitor-categories.csv"), List.of("stage", "category", "invalid_records"),
                    List.of(), List.of(row("orders", "INVALID_CONVERSION", "1"), row("orders", "NUMERIC_OVERFLOW", "1"),
                            row("orders", "PRECISION_LOSS", "1"), row("orders", "STRING_TRUNCATION", "1")));
            assertCsv(output.resolve("quality-monitor-rules.csv"), List.of("stage", "rule", "invalid_records"),
                    List.of(), List.of(row("clean", "code_required", "3"), row("clean", "positive_quantity", "1"),
                            row("clean", "order_key", "2")));
        }
    }

    @Test
    void enforcesQualityLimitsBeforeAnyDependentOutput() throws Exception {
        Files.writeString(temp.resolve("quality.csv"), "id\n1\n2\n0\n");
        var prefix = """
                PIPELINE LimitErrors
                SOURCE items FROM CSV "quality.csv" SCHEMA (id INTEGER)
                TRANSFORM checked AS VALIDATE items RULE positive CHECK id > 0
                    ON ERROR REJECT TO bad MAX ERRORS %s
                TRANSFORM no_valid AS LIMIT checked 0
                TRANSFORM report AS QUALITY checked
                OUTPUT no_valid TO CSV "valid-limit.csv"
                OUTPUT bad TO CSV "bad-limit.csv"
                OUTPUT report TO CSV "report-limit.csv"
                """;
        for (String limit : List.of("0", "33.333333 PERCENT")) {
            var file = Files.writeString(temp.resolve("threshold.etl"), prefix.formatted(limit));
            for (String backend : BACKENDS) {
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains("exceeded MAX ERRORS " + limit + ": 1 invalid of 3"), result.log());
                for (String name : List.of("valid-limit.csv", "bad-limit.csv", "report-limit.csv")) {
                    assertFalse(Files.exists(temp.resolve(name)), name);
                }
            }
        }
        for (String limit : List.of("2", "34 PERCENT")) {
            var file = Files.writeString(temp.resolve("threshold.etl"), prefix.formatted(limit));
            for (String backend : BACKENDS) assertSuccess(cli("run", file, backend));
        }
    }

    @Test
    void reportsEmptyAndAllInvalidQualityStages() throws Exception {
        Files.writeString(temp.resolve("empty.csv"), "id\n");
        Files.writeString(temp.resolve("invalid.csv"), "id\n0\n");
        var file = Files.writeString(temp.resolve("quality-edges.etl"), """
                PIPELINE QualityEdges
                SOURCE empty FROM CSV "empty.csv" SCHEMA (id INTEGER) ON ERROR SKIP MAX ERRORS 0 PERCENT
                SOURCE invalid FROM CSV "invalid.csv" SCHEMA (id INTEGER)
                TRANSFORM checked AS VALIDATE invalid
                    RULE bad CHECK id > 0, RULE also_bad CHECK FALSE ON ERROR SKIP MAX ERRORS 100 PERCENT
                TRANSFORM empty_stats AS QUALITY empty
                TRANSFORM stats AS QUALITY checked
                TRANSFORM reasons AS QUALITY checked BY CATEGORY
                OUTPUT empty_stats TO CSV "empty-report.csv"
                OUTPUT stats TO CSV "invalid-report.csv"
                OUTPUT reasons TO CSV "invalid-reasons.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("empty-report.csv"), QUALITY_HEADER, List.of(),
                    List.of(row("empty", "0", "0", "0", "0", "0", "0.000000", "0.000000")));
            assertCsv(temp.resolve("invalid-report.csv"), QUALITY_HEADER, List.of(),
                    List.of(row("checked", "1", "0", "1", "1", "0", "0.000000", "100.000000")));
            assertCsv(temp.resolve("invalid-reasons.csv"), List.of("stage", "category", "invalid_records"), List.of(),
                    List.of(row("checked", "CHECK_FALSE", "1")));
        }
    }

    @Test
    void profilesExactCountsAndValuesAcrossTypesIncludingEmptyAndNullColumns() throws Exception {
        var high = "12345678901234567890123456.";
        Files.writeString(temp.resolve("profile.csv"), """
                code,qty,amount,active,day,stamp,missing
                ,1,%s123456789012,true,2024-01-02,2024-01-02T00:00:00.000001,
                "",2,%s123456789014,false,2024-01-01,2024-01-01T00:00:00,
                " \u00A0\u3000",2,,true,2024-01-02,2024-01-02T00:00:00.000001,
                x,,,,,,
                x,-1,,false,,,
                """.formatted(high, high));
        var file = Files.writeString(temp.resolve("profile.etl"), """
                PIPELINE ProfileTest
                SOURCE items FROM CSV "profile.csv"
                    SCHEMA (code STRING, qty INTEGER, amount DECIMAL(38,12), active BOOLEAN,
                        day DATE, stamp TIMESTAMP, missing STRING)
                TRANSFORM stats AS PROFILE items
                TRANSFORM no_rows AS LIMIT items 0
                TRANSFORM zero AS PROFILE no_rows COLUMNS code, qty, stamp
                OUTPUT stats TO CSV "stats.csv"
                OUTPUT zero TO CSV "zero.csv"
                """);
        var header = List.of("column_name", "data_type", "total_rows", "non_null_count", "null_count", "null_percent",
                "distinct_non_null_count", "empty_string_count", "whitespace_only_count", "min_value", "max_value",
                "average_value");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("stats.csv"), header, List.of(), List.of(
                    row("code", "STRING", "5", "4", "1", "20.000000", "3", "1", "1", null, null, null),
                    row("qty", "INTEGER", "5", "4", "1", "20.000000", "3", null, null, "-1", "2", "1.00000000"),
                    row("amount", "DECIMAL(38,12)", "5", "2", "3", "60.000000", "2", null, null,
                            high + "123456789012", high + "123456789014", high + "123456789013"),
                    row("active", "BOOLEAN", "5", "4", "1", "20.000000", "2", null, null, null, null, null),
                    row("day", "DATE", "5", "3", "2", "40.000000", "2", null, null, "2024-01-01", "2024-01-02", null),
                    row("stamp", "TIMESTAMP", "5", "3", "2", "40.000000", "2", null, null,
                            "2024-01-01T00:00:00.000000", "2024-01-02T00:00:00.000001", null),
                    row("missing", "STRING", "5", "0", "5", "100.000000", "0", "0", "0", null, null, null)));
            assertCsv(temp.resolve("zero.csv"), header, List.of(), List.of(
                    row("code", "STRING", "0", "0", "0", "0.000000", "0", "0", "0", null, null, null),
                    row("qty", "INTEGER", "0", "0", "0", "0.000000", "0", null, null, null, null, null),
                    row("stamp", "TIMESTAMP", "0", "0", "0", "0.000000", "0", null, null, null, null, null)));
        }
    }

    @Test
    void writesQualityAndProfilesToPostgresAndProtectsDestinationsOnThresholdFailure() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".quality (stage text, total_records bigint, accepted_records bigint, "
                        + "invalid_records bigint, skipped_records bigint, rejected_records bigint, "
                        + "acceptance_percent numeric(9,6), error_percent numeric(9,6))");
                sql.execute("CREATE TABLE " + schema + ".profile (column_name text, data_type text, total_rows bigint, "
                        + "non_null_count bigint, null_count bigint, null_percent numeric(9,6), distinct_non_null_count bigint, "
                        + "empty_string_count bigint, whitespace_only_count bigint, min_value text, max_value text, average_value text)");
                sql.execute("CREATE TABLE " + schema + ".combined (id integer)");
                Files.writeString(temp.resolve("pg-monitor.csv"), "id\n5\ninvalid\n");
                Files.writeString(temp.resolve("pg-fallback.csv"), "id\n9\n");
                var program = """
                        PIPELINE PgMonitor
                        SOURCE items FROM CSV "pg-monitor.csv" SCHEMA (id INTEGER) ON ERROR SKIP MAX ERRORS %d
                        TRANSFORM stats AS QUALITY items
                        TRANSFORM profile_data AS PROFILE items
                        SOURCE fallback FROM CSV "pg-fallback.csv" SCHEMA (id INTEGER)
                        TRANSFORM combined AS UNION ALL fallback WITH items
                        OUTPUT stats TO POSTGRESQL "%s.quality"
                        OUTPUT profile_data TO POSTGRESQL "%s.profile"
                        OUTPUT combined TO POSTGRESQL "%s.combined"
                        """;
                var file = temp.resolve("pg-monitor.etl");
                for (String backend : BACKENDS) {
                    Files.writeString(file, program.formatted(1, schema, schema, schema));
                    assertSuccess(cli("run", file, backend));
                    Files.writeString(file, program.formatted(0, schema, schema, schema));
                    var failed = cli("run", file, backend);
                    assertEquals(1, failed.code(), failed.log());
                    assertTrue(failed.log().contains("exceeded MAX ERRORS 0"), failed.log());
                    try (var rows = sql.executeQuery("SELECT total_records, skipped_records, error_percent FROM " + schema + ".quality")) {
                        assertTrue(rows.next());
                        assertEquals(2, rows.getLong(1));
                        assertEquals(1, rows.getLong(2));
                        assertEquals(new BigDecimal("50.000000"), rows.getBigDecimal(3));
                        assertFalse(rows.next());
                    }
                    try (var rows = sql.executeQuery("SELECT distinct_non_null_count, average_value FROM " + schema + ".profile")) {
                        assertTrue(rows.next());
                        assertEquals(1, rows.getLong(1));
                        assertEquals("5.00000000", rows.getString(2));
                        assertFalse(rows.next());
                    }
                    try (var rows = sql.executeQuery("SELECT id FROM " + schema + ".combined ORDER BY id")) {
                        assertTrue(rows.next());
                        assertEquals(5, rows.getInt(1));
                        assertTrue(rows.next());
                        assertEquals(9, rows.getInt(1));
                        assertFalse(rows.next());
                    }
                    sql.execute("TRUNCATE " + schema + ".quality, " + schema + ".profile, " + schema + ".combined");
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void handlesAllValidAllRejectedAndEmptyStagesBeforeDownstreamLimits() throws Exception {
        Files.writeString(temp.resolve("quality.csv"), "id,code\n1,ok\n2,\n3,dup\n4,dup\n");
        var file = Files.writeString(temp.resolve("edges.etl"), """
                PIPELINE Edges
                SOURCE input FROM CSV "quality.csv" SCHEMA (id INTEGER, code STRING)
                TRANSFORM compact AS VALIDATE input
                    RULE high CHECK id > 3, RULE unique_code UNIQUE (code) ON ERROR REJECT TO rejected
                TRANSFORM discarded AS LIMIT compact 0
                TRANSFORM report AS SELECT rejected COLUMNS id, _etl_item, _etl_category
                OUTPUT discarded TO CSV "discarded.csv"
                OUTPUT report TO CSV "rejected.csv"
                TRANSFORM all_valid AS VALIDATE input RULE pass CHECK TRUE ON ERROR REJECT TO unexpected
                TRANSFORM empty_input AS SELECT unexpected COLUMNS id, code
                TRANSFORM none AS VALIDATE empty_input RULE fail CHECK FALSE ON ERROR REJECT TO impossible
                TRANSFORM all_bad AS VALIDATE input RULE null_check CHECK NULL ON ERROR REJECT TO bad
                OUTPUT all_valid TO CSV "all-valid.csv"
                OUTPUT none TO CSV "none.csv"
                OUTPUT impossible TO CSV "impossible.csv"
                OUTPUT all_bad TO CSV "all-bad.csv"
                OUTPUT bad TO CSV "all-rejected.csv"
                """);
        var columns = List.of("id", "code");
        var errorColumns = List.of("id", "code", "_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("discarded.csv"), columns, List.of(), List.of());
            assertCsv(temp.resolve("rejected.csv"), List.of("id", "_etl_item", "_etl_category"), List.of(),
                    List.of(row("1", "high", "CHECK_FALSE"), row("2", "high", "CHECK_FALSE"),
                            row("3", "high", "CHECK_FALSE"), row("4", "unique_code", "DUPLICATE_KEY")));
            assertCsv(temp.resolve("all-valid.csv"), columns, List.of(),
                    List.of(row("1", "ok"), row("2", null), row("3", "dup"), row("4", "dup")));
            assertCsv(temp.resolve("none.csv"), columns, List.of(), List.of());
            assertCsv(temp.resolve("impossible.csv"), errorColumns, List.of(), List.of());
            assertCsv(temp.resolve("all-bad.csv"), columns, List.of(), List.of());
            assertCsv(temp.resolve("all-rejected.csv"), errorColumns, List.of(),
                    List.of(row("1", "ok", "input", "all_bad", "null_check", "CHECK_NULL", "CHECK evaluated to NULL."),
                            row("2", null, "input", "all_bad", "null_check", "CHECK_NULL", "CHECK evaluated to NULL."),
                            row("3", "dup", "input", "all_bad", "null_check", "CHECK_NULL", "CHECK evaluated to NULL."),
                            row("4", "dup", "input", "all_bad", "null_check", "CHECK_NULL", "CHECK evaluated to NULL.")));
        }
    }

    @Test
    void appliesPoliciesToSelectedCastsAndKeepsDecisionsWhenBranchesRejoin() throws Exception {
        Files.writeString(temp.resolve("cast.csv"), """
                id,value,code
                1,"1,24",ok
                2,oops,toolong
                3,"1,234",ok
                4,,ok
                5,"2,00",toolong
                6,"9.999,00",ok
                """);
        var file = Files.writeString(temp.resolve("cast.etl"), """
                PIPELINE CastRecovery
                SOURCE input FROM CSV "cast.csv" SCHEMA (id INTEGER, value STRING, code STRING)
                TRANSFORM converted AS MAP input ADD
                    CAST(value AS DECIMAL(5,2) FORMAT "de-DE") AS amount,
                    CAST(code AS STRING(4)) AS short_code
                    ON ERROR REJECT TO errors
                TRANSFORM second_pass AS SELECT converted COLUMNS id, CAST(amount AS INTEGER TRUNCATE) AS whole
                    ON ERROR SKIP
                TRANSFORM invalid_ids AS SELECT errors COLUMNS id
                TRANSFORM impossible AS JOIN second_pass WITH invalid_ids ON second_pass.id = invalid_ids.id
                OUTPUT second_pass TO CSV "converted.csv"
                OUTPUT errors TO CSV "cast-errors.csv"
                OUTPUT impossible TO CSV "impossible.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("converted.csv"), List.of("id", "whole"), List.of(), List.of(row("1", "1"), row("4", null)));
            assertCsv(temp.resolve("impossible.csv"), List.of("id", "whole", "invalid_ids_id"), List.of(), List.of());
            try (var reader = Files.newBufferedReader(temp.resolve("cast-errors.csv"));
                 var csv = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                var failures = new HashMap<String, List<String>>();
                for (var record : csv) {
                    assertNull(failures.put(record.get("id"), row(record.get("value"), record.get("code"),
                            record.get("_etl_item"), record.get("_etl_category"))));
                }
                assertEquals(Map.of(
                        "2", row("oops", "toolong", "amount", "INVALID_CONVERSION"),
                        "3", row("1,234", "ok", "amount", "PRECISION_LOSS"),
                        "5", row("2,00", "toolong", "short_code", "STRING_TRUNCATION"),
                        "6", row("9.999,00", "ok", "amount", "NUMERIC_OVERFLOW")), failures);
            }
        }
    }

    @Test
    void enforcesFailAndSkipAndDoesNotRecoverMalformedCsv() throws Exception {
        var examples = Files.createDirectories(temp.resolve("examples"));
        var fixtures = Files.createDirectories(temp.resolve("datasets"));
        Files.copy(ROOT.resolve("datasets/quality-records.csv"), fixtures.resolve("quality-records.csv"));
        var skip = Files.copy(ROOT.resolve("examples/quality-skip.etl"), examples.resolve("quality-skip.etl"));
        var fail = Files.writeString(examples.resolve("quality-fail.etl"), Files.readString(ROOT.resolve("examples/quality-fail.etl"))
                .replace("OUTPUT orders", "TRANSFORM empty AS LIMIT orders 0\nOUTPUT empty"));
        Files.writeString(temp.resolve("malformed.csv"), "id,code\n1,ok\n2,too,many\n");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", skip, backend));
            assertCsv(temp.resolve("output/quality-skipped.csv"), List.of("id", "code", "quantity", "amount", "label"),
                    List.of(), List.of(row("1", "ok", "3", "1.25", "GOOD"), row("12", "ok", "4", "1.25", "")));
            var stopped = cli("run", fail, backend);
            assertEquals(1, stopped.code(), stopped.log());
            assertTrue(stopped.log().contains("orders.quantity: Invalid text for INTEGER"), stopped.log());
            for (String policy : List.of("SKIP", "REJECT TO bad")) {
                var file = Files.writeString(temp.resolve("malformed.etl"), """
                        PIPELINE MalformedInput
                        SOURCE items FROM CSV "malformed.csv" SCHEMA (id INTEGER, code STRING) ON ERROR %s
                        TRANSFORM picked AS LIMIT items 0
                        OUTPUT picked TO CSV "ignored.csv"
                        """.formatted(policy));
                var failed = cli("run", file, backend);
                assertEquals(1, failed.code(), failed.log());
                assertTrue(failed.log().contains("malformed.csv") && failed.log().contains("3 columns; expected 2"), failed.log());
                assertFalse(Files.exists(temp.resolve("ignored.csv")));
            }
        }
    }

    @Test
    void loadsRejectedRowsIntoPostgresWithRawValuesAndDiagnostics() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".audit (id text, quantity text, note text, "
                        + "_etl_source text, _etl_stage text, _etl_item text, _etl_category text, _etl_reason text)");
                Files.writeString(temp.resolve("audit.csv"), "id,quantity,note\n001,broken,\"  \"\n2,3,\n3,\"\",\"\"\n");
                var file = Files.writeString(temp.resolve("audit.etl"), """
                        PIPELINE Audit
                        SOURCE incoming FROM CSV "audit.csv" SCHEMA (id INTEGER, quantity INTEGER, note STRING)
                            ON ERROR REJECT TO errors
                        OUTPUT errors TO POSTGRESQL "%s.audit"
                        """.formatted(schema));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", file, backend));
                    try (var rows = sql.executeQuery("SELECT * FROM " + schema + ".audit ORDER BY id")) {
                        assertTrue(rows.next());
                        assertEquals("001", rows.getString("id"));
                        assertEquals("broken", rows.getString("quantity"));
                        assertEquals("  ", rows.getString("note"));
                        assertEquals("incoming", rows.getString("_etl_source"));
                        assertEquals("incoming", rows.getString("_etl_stage"));
                        assertEquals("quantity", rows.getString("_etl_item"));
                        assertEquals("INVALID_CONVERSION", rows.getString("_etl_category"));
                        assertEquals("incoming.quantity: Invalid text for INTEGER", rows.getString("_etl_reason"));
                        assertTrue(rows.next());
                        assertEquals("3", rows.getString("id"));
                        assertEquals("", rows.getString("quantity"));
                        assertEquals("", rows.getString("note"));
                        assertFalse(rows.next());
                    }
                    sql.execute("TRUNCATE " + schema + ".audit");
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void leftJoinPreservesUnmatchedNullKeysAndDuplicateMatches() throws Exception {
        var file = lookupExample("left-join.etl");
        Files.writeString(file, Files.readString(file) + """

                TRANSFORM no_accounts AS FILTER accounts WHERE FALSE
                TRANSFORM all_left AS LEFT JOIN orders WITH no_accounts
                    ON orders.account_id = no_accounts.account_id
                TRANSFORM outer_only AS SELECT all_left COLUMNS order_id, label
                OUTPUT outer_only TO CSV "../output/left-join-empty.csv"
                """);
        var explanation = cli("explain", file, null);
        assertSuccess(explanation);
        assertTrue(explanation.log().contains("LEFT JOIN [JoinKey[left=account_id, right=account_id, type=LONG]"));
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.readString(temp.resolve("artifacts/LeftJoinAccounts.hpl")).contains("LEFT OUTER"));
        var header = List.of("order_id", "label");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/left-join.csv"), header, List.of(),
                    List.of(row("101", "Basic"), row("101", "Preferred"), row("101", "Unranked"),
                            row("102", "Single"), row("103", null), row("104", null),
                            row("105", "Basic"), row("105", "Preferred"), row("105", "Unranked"),
                            row("106", "EmptyRegion"), row("107", null), row("108", null)));
            assertCsv(temp.resolve("output/left-join-empty.csv"), header, List.of(),
                    java.util.stream.IntStream.rangeClosed(101, 108)
                            .mapToObj(id -> row(Integer.toString(id), null)).toList());
        }
    }

    @Test
    void lookupKeepsOrDropsUnmatchedRowsAndChoosesATypedRank() throws Exception {
        var keep = lookupExample("lookup.etl");
        var drop = lookupExample("lookup-drop.etl");
        Files.writeString(keep, Files.readString(keep) + """

                TRANSFORM eligible AS FILTER orders WHERE order_id = 102 OR order_id = 104 OR order_id = 108
                TRANSFORM defaults AS LOOKUP eligible WITH accounts ON (account_id TO account_id)
                    RETURN label AS account_label
                TRANSFORM default_rows AS SELECT defaults COLUMNS order_id, account_label
                OUTPUT default_rows TO CSV "../output/lookup-defaults.csv"
                """);
        var plan = cli("explain", keep, null);
        assertSuccess(plan);
        assertTrue(plan.log().contains("ON UNMATCHED KEEP ON DUPLICATE FAIL"), plan.log());
        assertTrue(plan.log().contains("FIRST BY priority DESC"), plan.log());
        assertSuccess(cli("compile", keep, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/LookupAccounts.hpl")));

        var header = List.of("order_id", "account_label", "chosen_priority");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", keep, backend));
            assertCsv(temp.resolve("output/lookup.csv"), header, List.of(),
                    List.of(row("101", "Preferred", "20"), row("102", "Single", "30"), row("103", null, null),
                            row("104", null, null), row("105", "Preferred", "20"), row("106", "EmptyRegion", "1"),
                            row("107", null, null), row("108", null, null)));
            assertCsv(temp.resolve("output/lookup-defaults.csv"), List.of("order_id", "account_label"), List.of(),
                    List.of(row("102", "Single"), row("104", null), row("108", null)));
            assertSuccess(cli("run", drop, backend));
            assertCsv(temp.resolve("output/lookup-drop.csv"), header, List.of(),
                    List.of(row("101", "Basic", "10"), row("102", "Single", "30"), row("105", "Basic", "10"),
                            row("106", "EmptyRegion", "1"), row("108", null, null)));
        }
    }

    @Test
    void lookupFailsForUnmatchedRowsDuplicatesAndWinningTies() throws Exception {
        var missing = lookupExample("lookup-fail-unmatched.etl");
        var duplicate = lookupExample("lookup-fail-duplicate.etl");
        var tied = lookupExample("lookup.etl");
        // A later filter must not prevent a policy error at the LOOKUP stage.
        Files.writeString(duplicate, Files.readString(duplicate).replace("    ON DUPLICATE FAIL", "")
                .replace("OUTPUT enriched TO", "TRANSFORM kept AS FILTER enriched WHERE order_id = 102\nOUTPUT kept TO"));
        var backup = Files.readString(temp.resolve("datasets/lookup-accounts.csv"));
        for (String backend : BACKENDS) {
            assertLookupFailure(missing, backend, "no match in 'accounts' for source keys [account_id, region]");
            assertLookupFailure(duplicate, backend, "multiple matching reference rows");
            Files.writeString(temp.resolve("datasets/lookup-accounts.csv"), backup.stripTrailing() + "\n1,North,EqualWinner,20\n");
            assertLookupFailure(tied, backend, "multiple reference rows tied for FIRST BY 'priority'");
            Files.writeString(temp.resolve("datasets/lookup-accounts.csv"), backup);
        }
    }

    private void assertLookupFailure(Path file, String backend, String message) throws Exception {
        var run = cli("run", file, backend);
        assertEquals(1, run.code(), run.log());
        assertTrue(run.log().contains("LOOKUP 'enriched':") && run.log().contains(message), run.log());
    }

    private Path lookupExample(String name) throws Exception {
        var examples = Files.createDirectories(temp.resolve("examples"));
        var data = Files.createDirectories(temp.resolve("datasets"));
        for (String fixture : List.of("lookup-orders.csv", "lookup-accounts.csv")) {
            if (!Files.exists(data.resolve(fixture))) {
                Files.copy(ROOT.resolve("datasets").resolve(fixture), data.resolve(fixture));
            }
        }
        return Files.copy(ROOT.resolve("examples").resolve(name), examples.resolve(name));
    }

    @Test
    void combinesDatasetsAndRemovesDuplicatesByOrderedKeys() throws Exception {
        var file = lookupExample("dataset-operations.etl");
        Files.writeString(temp.resolve("datasets/union-left.csv"), "id,day,amount\n1,2024-02-29,3.10\n1,2024-02-29,3.10\n2,,\n");
        Files.writeString(temp.resolve("datasets/union-right.csv"),
                "amount,day,id\n3.1000,2024-02-29T00:00:00,1\n0.0001,2024-03-01T10:00:00.123456,2147483648\n");
        Files.writeString(temp.resolve("datasets/text-order.csv"), "id,key,rank\n1,,z\n2,,😀\n2,,😀\n3,,\uE000\n4,\"\",\n");
        Files.writeString(file, Files.readString(file) + """

                SOURCE first_rows FROM CSV "../datasets/union-left.csv" SCHEMA (id INTEGER, day DATE, amount DECIMAL(8,2))
                SOURCE more_rows FROM CSV "../datasets/union-right.csv" SCHEMA (amount DECIMAL(10,4), day TIMESTAMP, id LONG)
                SOURCE text_rows FROM CSV "../datasets/text-order.csv" SCHEMA (id INTEGER, key STRING, rank STRING)
                TRANSFORM texts AS DEDUPLICATE text_rows BY key ORDER BY rank DESC, id ASC
                TRANSFORM exact_rows AS UNION first_rows WITH more_rows
                TRANSFORM all_rows AS UNION ALL first_rows WITH more_rows
                TRANSFORM none AS FILTER first_rows WHERE FALSE
                TRANSFORM from_empty AS UNION ALL none WITH more_rows
                OUTPUT texts TO CSV "../output/texts.csv"
                OUTPUT exact_rows TO CSV "../output/exact.csv"
                OUTPUT all_rows TO CSV "../output/all.csv"
                OUTPUT from_empty TO CSV "../output/from-empty.csv"
                """);
        var pairHeader = List.of("account_id", "region");
        var pairs = List.of(row("1", "North"), row("2", "North"), row("3", "North"), row(null, "North"),
                row("4", ""), row("4", null), row("5", "North"), row("3", "South"));
        var allPairs = new ArrayList<>(pairs);
        allPairs.addAll(List.of(row("1", "North"), row("1", "North"), row("2", "North"), row(null, "North"),
                row("4", ""), row("4", null), row("5", "North")));
        var exactHeader = List.of("id", "day", "amount");
        var common = row("1", "2024-02-29T00:00:00.000000", "3.1000");
        var precise = row("2147483648", "2024-03-01T10:00:00.123456", "0.0001");
        var missing = row("2", null, null);
        assertSuccess(cli("compile", file, "hop"));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/union.csv"), pairHeader, List.of(), pairs);
            assertCsv(temp.resolve("output/union-all.csv"), pairHeader, List.of(), allPairs);
            assertCsv(temp.resolve("output/texts.csv"), List.of("id", "key", "rank"), List.of(),
                    List.of(row("3", null, "\uE000"), row("4", "", null)));
            assertCsv(temp.resolve("output/exact.csv"), exactHeader, List.of(), List.of(common, precise, missing));
            assertCsv(temp.resolve("output/all.csv"), exactHeader, List.of(), List.of(common, common, common, precise, missing));
            assertCsv(temp.resolve("output/from-empty.csv"), exactHeader, List.of(), List.of(common, precise));
        }
    }

    @Test
    void evaluatesAdvancedFunctionsAndSelectsTopRowsInOrder() throws Exception {
        var file = example("advanced-transformations.etl");
        Files.copy(ROOT.resolve("datasets/transactions.csv"), temp.resolve("datasets/transactions.csv"));
        Files.writeString(temp.resolve("datasets/advanced-boundaries.csv"),
                "id,rank,amount,label\n1,2,-1.235,z\n2,,2.675,x\n3,2,0.005,A\n4,3,,n\n");
        Files.writeString(file, Files.readString(file) + """

                SOURCE boundaries FROM CSV "../datasets/advanced-boundaries.csv"
                    SCHEMA (id INTEGER, rank INTEGER, amount DECIMAL(6,3), label STRING)
                TRANSFORM sorted AS SORT boundaries BY rank DESC, label ASC
                TRANSFORM top_rows AS LIMIT sorted 3
                TRANSFORM zero AS LIMIT top_rows 0
                TRANSFORM empty_stats AS GROUP zero AGGREGATE MIN(amount) AS smallest, MAX(amount) AS largest
                TRANSFORM boundary_results AS SELECT boundaries COLUMNS id,
                    ABS(amount) AS magnitude, ROUND(amount, 2) AS rounded, FLOOR(amount) AS below, CEIL(amount) AS above,
                    DATE_ADD(DATE "2024-03-01", -1) AS leap,
                    DATE_SUB(DATE "2024-02-28", -1) AS reverse_leap,
                    TIMESTAMP_ADD(TIMESTAMP "2024-03-01T00:00:00", -1, "MICROSECOND") AS reverse_instant,
                    TIMESTAMP_DIFF(TIMESTAMP "2024-03-01T00:00:00.001456", DATE "2024-03-01", "MILLISECOND") AS negative_delta,
                    DATE_ADD(NULL, NULL) AS unknown
                OUTPUT sorted TO CSV "../output/advanced-sorted.csv"
                OUTPUT top_rows TO CSV "../output/advanced-top.csv"
                OUTPUT zero TO CSV "../output/advanced-zero.csv"
                OUTPUT empty_stats TO CSV "../output/advanced-empty.csv"
                OUTPUT boundary_results TO CSV "../output/advanced-boundaries.csv"
                """);
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/AdvancedTransformations.hpl")));
        var out = temp.resolve("output");
        var rankHeader = List.of("id", "rank", "amount", "label");
        var leap = "2024-02-29";
        var lastMicros = "2024-02-29T23:59:59.999999";
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertEquals(List.of("103", "105"), orderedCsvColumn(out.resolve("advanced-recent.csv"), "transaction_id"));
            assertEquals(List.of("4", "3", "1", "2"), orderedCsvColumn(out.resolve("advanced-sorted.csv"), "id"));
            assertEquals(List.of("4", "3", "1"), orderedCsvColumn(out.resolve("advanced-top.csv"), "id"));
            assertCsv(out.resolve("advanced-zero.csv"), rankHeader, List.of(), List.of());
            assertCsv(out.resolve("advanced-summary.csv"), List.of("smallest", "largest"), List.of(),
                    List.of(row("0.0105", "9999999999999999.9999")));
            assertCsv(out.resolve("advanced-empty.csv"), List.of("smallest", "largest"), List.of(), List.of(row(null, null)));
            assertCsv(out.resolve("advanced-boundaries.csv"), List.of("id", "magnitude", "rounded", "below", "above",
                            "leap", "reverse_leap", "reverse_instant", "negative_delta", "unknown"), List.of(),
                    List.of(row("1", "1.235", "-1.24", "-2", "-1", leap, leap, lastMicros, "-1", null),
                            row("2", "2.675", "2.68", "2", "3", leap, leap, lastMicros, "-1", null),
                            row("3", "0.005", "0.01", "0", "1", leap, leap, lastMicros, "-1", null),
                            row("4", null, null, null, null, leap, leap, lastMicros, "-1", null)));
            assertEquals("16.123456", csvField(out.resolve("advanced-metrics.csv"), "transaction_id", "101", "booking_second"));
            assertEquals("2024-02-29T14:15:16.123457",
                    csvField(out.resolve("advanced-metrics.csv"), "transaction_id", "101", "next_instant"));
        }
    }

    @Test
    void reportsNumericAndTemporalOverflowFromAdvancedFunctions() throws Exception {
        Files.writeString(temp.resolve("input.csv"), "id\n1\n");
        record Invalid(String expression, String diagnostic) {}
        var cases = List.of(new Invalid("ABS(-2147483648)", "numeric overflow for INTEGER"),
                new Invalid("ABS(-9223372036854775808)", "numeric overflow for LONG"),
                new Invalid("ROUND(1.0, 38)", "numeric overflow for DECIMAL(38,38)"),
                new Invalid("DATE_ADD(DATE \"9999-12-31\", 1)", "temporal overflow"),
                new Invalid("TIMESTAMP_SUB(TIMESTAMP \"0001-01-01T00:00:00\", 1, \"MICROSECOND\")", "temporal overflow"));
        for (var invalid : cases) {
            var file = Files.writeString(temp.resolve("overflow.etl"), """
                    PIPELINE AdvancedOverflow
                    SOURCE inputs FROM CSV "input.csv" SCHEMA (id INTEGER)
                    TRANSFORM computed AS SELECT inputs COLUMNS %s AS result
                    OUTPUT computed TO CSV "overflow.csv"
                    """.formatted(invalid.expression()));
            for (String backend : BACKENDS) {
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains(invalid.diagnostic()), result.log());
            }
        }
    }

    private List<String> orderedCsvColumn(Path file, String column) throws Exception {
        try (var reader = Files.newBufferedReader(file);
             var parser = CSVFormat.DEFAULT.builder().setHeader().get().parse(reader)) {
            return parser.stream().map(row -> row.get(column)).toList();
        }
    }

    private String csvField(Path file, String key, String value, String column) throws Exception {
        try (var reader = Files.newBufferedReader(file);
             var parser = CSVFormat.DEFAULT.builder().setHeader().get().parse(reader)) {
            return parser.stream().filter(row -> row.get(key).equals(value)).findFirst().orElseThrow().get(column);
        }
    }

    @Test
    void rejectsDistinctRowsTiedForTheBestDeduplicationRank() throws Exception {
        var file = lookupExample("dataset-operations.etl");
        Files.writeString(file, Files.readString(file).replace("DEDUPLICATE eligible", "DEDUPLICATE accounts"));
        for (String backend : BACKENDS) {
            var result = cli("run", file, backend);
            assertEquals(1, result.code(), result.log());
            assertTrue(result.log().contains("distinct rows share the winning order"), result.log());
        }
    }

    @Test
    void businessTypesAndWideDecimalAggregationAgree() throws Exception {
        var datasets = Files.createDirectories(temp.resolve("datasets"));
        Files.copy(ROOT.resolve("datasets/transactions.csv"), datasets.resolve("transactions.csv"));
        var examples = Files.createDirectories(temp.resolve("examples"));
        var file = Files.copy(ROOT.resolve("examples/business-types.etl"), examples.resolve("business-types.etl"));
        var max = "9".repeat(38);
        Files.writeString(datasets.resolve("wide.csv"),
                "amount\n" + max + "\n" + max + "\n-" + max + "\n-" + max + "\n7\n");
        Files.writeString(file, Files.readString(file) + """

                SOURCE wide FROM CSV "../datasets/wide.csv" SCHEMA (amount DECIMAL(38,0))
                TRANSFORM cancellation AS GROUP wide AGGREGATE SUM(amount) AS total, AVG(amount) AS mean
                TRANSFORM compared AS FILTER wide WHERE amount > 0.00000000000000000000000000000000000001
                TRANSFORM matches AS GROUP compared AGGREGATE COUNT(*) AS above_small
                TRANSFORM dates AS SELECT lines COLUMNS business_date, booked_at
                TRANSFORM joined AS JOIN lines WITH dates ON lines.business_date = dates.business_date
                    AND lines.booked_at = dates.booked_at
                TRANSFORM matched_dates AS SELECT joined COLUMNS transaction_id, CAST(dates_booked_at AS STRING(26)) AS normalized
                OUTPUT cancellation TO CSV "../output/wide.csv"
                OUTPUT matches TO CSV "../output/compare.csv"
                OUTPUT matched_dates TO CSV "../output/temporal-join.csv"
                """);
        var output = temp.resolve("output");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(output.resolve("business-types.csv"),
                    List.of("transaction_id", "customer", "business_date", "booked_at", "amount", "fee"), List.of(),
                    List.of(List.of("101", "Café😊", "2024-02-29", "2024-02-29T14:15:16.123456", "1234.5600", "12.345600"),
                            List.of("102", "Acme", "2024-02-29", "2024-02-29T17:05:00.000000", "0.0105", "0.000105"),
                            List.of("103", "Acme", "2024-03-31", "2024-03-31T02:30:00.000001",
                                    "9999999999999999.9999", "99999999999999.999999")));
            assertCsv(output.resolve("business-totals.csv"), List.of("business_date", "total_amount", "transactions_count"),
                    List.of(), List.of(List.of("2024-02-29", "1234.5705", "2"), List.of("2024-03-31", "9999999999999999.9999", "1")));
            assertCsv(output.resolve("wide.csv"), List.of("total", "mean"), List.of(), List.of(List.of("7", "1.40000000")));
            assertCsv(output.resolve("compare.csv"), List.of("above_small"), List.of(), List.of(List.of("3")));
            assertCsv(output.resolve("temporal-join.csv"), List.of("transaction_id", "normalized"), List.of(),
                    List.of(List.of("101", "2024-02-29T14:15:16.123456"), List.of("102", "2024-02-29T17:05:00.000000"),
                            List.of("103", "2024-03-31T02:30:00.000001")));
        }
    }

    @Test
    void rejectsValueLossAcrossCsvStagesOnBothRuntimes() throws Exception {
        record Invalid(String name, String type, String value, String transforms, String diagnostic) {}
        var cases = List.of(
                new Invalid("empty_number", "INTEGER", "\"\"", "", "invalid text for INTEGER"),
                new Invalid("wide_decimal", "DECIMAL(5,2)", "1000.00", "", "overflow"),
                new Invalid("decimal_overflow", "DECIMAL(38,0)", "9".repeat(38), """
                        TRANSFORM result AS SELECT input COLUMNS value + 1 AS value
                        """, "overflow"),
                new Invalid("narrow_string", "STRING(2)", "A😊x", "", "string truncation"),
                new Invalid("too_precise", "DECIMAL(8,4)", "1.2345", """
                        TRANSFORM narrowed AS MAP input ADD CAST(value AS DECIMAL(8,2)) AS checked
                        TRANSFORM result AS SELECT narrowed COLUMNS value
                        """, "precision loss"),
                new Invalid("bad_timestamp", "TIMESTAMP", "2024-03-01T10:00:00.1234567", "", "invalid TIMESTAMP"),
                new Invalid("long_overflow", "LONG", "9223372036854775807", """
                        TRANSFORM result AS SELECT input COLUMNS value + 1 AS value
                        """, "overflow"));
        var target = Files.writeString(temp.resolve("existing.csv"), "value\noriginal\n");
        for (var test : cases) {
            Files.writeString(temp.resolve("input.csv"), "value\n" + test.value() + "\n");
            String result = test.transforms().isEmpty() ? "input" : "result";
            var file = Files.writeString(temp.resolve("invalid.etl"), """
                    PIPELINE %s
                    SOURCE input FROM CSV "input.csv" SCHEMA (value %s)
                    %s
                    OUTPUT %s TO CSV "existing.csv"
                    """.formatted(test.name(), test.type(), test.transforms(), result));
            for (String backend : BACKENDS) {
                var run = cli("run", file, backend);
                assertEquals(1, run.code(), run.log());
                assertTrue(run.log().toLowerCase(java.util.Locale.ROOT).contains(test.diagnostic().toLowerCase(java.util.Locale.ROOT)),
                        run.log());
                assertEquals("value\noriginal\n", Files.readString(target));
            }
        }
    }

    @Test
    void localizedConversionsAndWidenedJoinsMatchExpected() throws Exception {
        var file = example("localized-conversions.etl");
        var data = temp.resolve("datasets");
        for (String fixture : List.of("localized-invoices.csv", "invoice-accounts.csv")) {
            Files.copy(ROOT.resolve("datasets").resolve(fixture), data.resolve(fixture));
        }
        Files.writeString(data.resolve("small-keys.csv"), "amount,code\n1.230,A\n1.231,A\n");
        Files.writeString(data.resolve("wide-keys.csv"), "amount,code\n1.23,A\n1.23,OTHER\n");
        Files.writeString(file, Files.readString(file) + """

                SOURCE small FROM CSV "../datasets/small-keys.csv" SCHEMA (amount DECIMAL(8,3), code STRING(3))
                SOURCE wide FROM CSV "../datasets/wide-keys.csv" SCHEMA (amount DECIMAL(9,2), code STRING(8))
                TRANSFORM exact_keys AS JOIN small WITH wide ON small.amount = wide.amount AND small.code = wide.code
                TRANSFORM details AS SELECT exact_keys COLUMNS amount, wide_amount, code,
                    CAST(TIMESTAMP "2024-03-01T00:00:00" AS DATE) AS midnight_day,
                    CAST(CAST("31/12/2024" AS DATE FORMAT "dd/MM/yyyy") AS STRING FORMAT "MM/dd/yyyy") AS year_end,
                    CAST("1 234,50" AS DECIMAL(10,2) FORMAT "fr-FR") AS european_total
                OUTPUT details TO CSV "../output/widened-keys.csv"
                """);
        var output = temp.resolve("output");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(output.resolve("localized-invoices.csv"),
                    List.of("invoice_id", "business_date", "booked_at", "booking_day", "booking_label", "local_amount",
                            "display_amount", "whole_amount", "units", "total"), List.of(),
                    List.of(List.of("101", "2024-02-29", "2024-02-29T09:00:01.123000", "2024-02-29",
                                    "2024/02/29 09:00:01.123", "1234.56", "1.234,56", "1234", "1250", "10001.90"),
                            List.of("102", "2024-03-01", "2024-03-01T12:34:56.000000", "2024-03-01",
                                    "2024/03/01 12:34:56.000", "-5.25", "-5,25", "-5", "9", "2.50"),
                            row("103", "2024-03-02", null, null, null, null, null, null, null, null)));
            assertCsv(output.resolve("widened-keys.csv"),
                    List.of("amount", "wide_amount", "code", "midnight_day", "year_end", "european_total"), List.of(),
                    List.of(List.of("1.230", "1.23", "A", "2024-03-01", "12/31/2024", "1234.50")));
        }
    }

    @Test
    void conversionErrorsIdentifyTheFieldOrCastAndPreserveOutput() throws Exception {
        record Invalid(String declaration, String value, String cast, String diagnostic, String context) {}
        var cases = List.of(
                new Invalid("DECIMAL(10,2) FORMAT \"de-DE\"", "\"12.34,56\"", "value",
                        "expected FORMAT 'de-DE'", "input.value"),
                new Invalid("DATE FORMAT \"dd/MM/yyyy\"", "31/02/2024", "value",
                        "invalid DATE", "input.value"),
                new Invalid("DECIMAL(10,2)", "10.01", "CAST(value AS LONG)",
                        "precision loss for LONG", "CAST from DECIMAL(10,2) to LONG at 3:"),
                new Invalid("TIMESTAMP", "2024-02-29T00:00:00.000001", "CAST(value AS DATE)",
                        "precision loss for DATE", "CAST from TIMESTAMP to DATE at 3:"),
                new Invalid("TIMESTAMP", "2024-02-29T00:00:00.123456", "CAST(value AS STRING FORMAT \"yyyy-MM-dd HH:mm:ss.SSS\")",
                        "precision loss for TIMESTAMP(3)", "CAST from TIMESTAMP to STRING at 3:"),
                new Invalid("STRING", "\"2.147.483.648,00\"", "CAST(value AS INTEGER FORMAT \"de-DE\")",
                        "numeric overflow for INTEGER", "CAST from STRING to INTEGER at 3:"));
        var output = Files.writeString(temp.resolve("existing.csv"), "value\noriginal\n");
        for (var test : cases) {
            Files.writeString(temp.resolve("input.csv"), "value\n" + test.value() + "\n");
            var file = Files.writeString(temp.resolve("invalid-conversion.etl"), """
                    PIPELINE ConversionError
                    SOURCE input FROM CSV "input.csv" SCHEMA (value %s)
                    TRANSFORM result AS SELECT input COLUMNS %s AS value
                    OUTPUT result TO CSV "existing.csv"
                    """.formatted(test.declaration(), test.cast()));
            for (String backend : BACKENDS) {
                var run = cli("run", file, backend);
                assertEquals(1, run.code(), run.log());
                assertTrue(run.log().contains(test.diagnostic()), run.log());
                assertTrue(run.log().contains(test.context()), run.log());
                assertEquals("value\noriginal\n", Files.readString(output));
            }
        }
    }

    @Test
    void checkedPredicatesEvaluateCastsAtTheirOwnStage() throws Exception {
        Files.writeString(temp.resolve("input.csv"), "value,allowed\ninvalid,false\n15,true\n,true\n");
        var target = Files.writeString(temp.resolve("result.csv"), "value,allowed\noriginal,true\n");
        var unsafe = Files.writeString(temp.resolve("unsafe.etl"), """
                PIPELINE PredicateCast
                SOURCE input FROM CSV "input.csv" SCHEMA (value STRING, allowed BOOLEAN)
                TRANSFORM kept AS FILTER input WHERE FALSE AND CAST(value AS LONG) > 0
                OUTPUT kept TO CSV "result.csv"
                """);
        var safe = Files.writeString(temp.resolve("safe.etl"), """
                PIPELINE FilterThenCast
                SOURCE input FROM CSV "input.csv" SCHEMA (value STRING, allowed BOOLEAN)
                TRANSFORM allowed_rows AS FILTER input WHERE allowed
                TRANSFORM valid AS FILTER allowed_rows WHERE CAST(value AS LONG) > 0 OR value IS NULL
                TRANSFORM nobody AS FILTER allowed_rows WHERE FALSE
                TRANSFORM empty_cast AS SELECT nobody COLUMNS CAST("invalid" AS LONG) AS number_value
                OUTPUT valid TO CSV "valid.csv"
                OUTPUT empty_cast TO CSV "empty.csv"
                """);
        for (String backend : BACKENDS) {
            var failure = cli("run", unsafe, backend);
            assertEquals(1, failure.code(), failure.log());
            assertTrue(failure.log().contains("Invalid text for LONG"), failure.log());
            assertEquals("value,allowed\noriginal,true\n", Files.readString(target));
            assertSuccess(cli("run", safe, backend));
            assertCsv(temp.resolve("valid.csv"), List.of("value", "allowed"), List.of(),
                    List.of(List.of("15", "true"), row(null, "true")));
            assertCsv(temp.resolve("empty.csv"), List.of("number_value"), List.of(), List.of());
        }
    }

    @Test
    void roundTripsConfigurableCsvWithStrictEncodingsAndWithoutHeaders() throws Exception {
        var windows1250 = Charset.forName("windows-1250");
        Files.writeString(temp.resolve("windows.csv"), "1;Żółć;\"line; \"\"one\"\"\r\nline two\";1.234,50\r\n"
                + "2;NULL;\"\";N/A\r\n3;\"NULL\";;12,25\r\n4;   ;null;0,00\r\n", windows1250);
        var load = Files.writeString(temp.resolve("csv-options.etl"), """
                PIPELINE CsvOptions
                SOURCE items FROM CSV "windows.csv" DELIMITER ";" HEADER FALSE ENCODING "windows-1250"
                    NULL VALUES ("NULL", "N/A")
                    SCHEMA (id INTEGER, name STRING(10), note STRING, amount DECIMAL(12,2) FORMAT "de-DE")
                TRANSFORM ordered AS SORT items BY id
                TRANSFORM no_rows AS LIMIT ordered 0
                OUTPUT ordered TO CSV "pipe.csv" DELIMITER "|" ENCODING "windows-1250"
                OUTPUT ordered TO CSV "tab.csv" DELIMITER "\\t" HEADER FALSE ENCODING "UTF-16"
                OUTPUT no_rows TO CSV "empty.csv" DELIMITER "i"
                OUTPUT no_rows TO CSV "empty-no-header.csv" HEADER FALSE
                """);
        var reread = Files.writeString(temp.resolve("csv-reread.etl"), """
                PIPELINE CsvReread
                SOURCE pipe FROM CSV "pipe.csv" DELIMITER "|" ENCODING "windows-1250"
                    SCHEMA (id INTEGER, name STRING(10), note STRING, amount DECIMAL(12,2))
                SOURCE tab FROM CSV "tab.csv" DELIMITER "\\t" HEADER FALSE ENCODING "UTF-16"
                    SCHEMA (id INTEGER, name STRING(10), note STRING, amount DECIMAL(12,2))
                TRANSFORM rows AS UNION ALL pipe WITH tab
                OUTPUT rows TO CSV "checked.csv"
                """);
        var rows = List.of(row("1", "Żółć", "line; \"one\"\r\nline two", "1234.5"),
                row("2", null, "", null), row("3", "NULL", null, "12.25"), row("4", "   ", "null", "0"));
        var doubled = new ArrayList<>(rows);
        doubled.addAll(rows);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", load, backend));
            var pipeText = windows1250.newDecoder().decode(ByteBuffer.wrap(Files.readAllBytes(temp.resolve("pipe.csv")))).toString();
            assertTrue(pipeText.startsWith("id|name|note|amount\n"), pipeText);
            assertTrue(pipeText.contains("\"1\"|\"Żółć\"|"), pipeText);
            var tabText = StandardCharsets.UTF_16.newDecoder().decode(ByteBuffer.wrap(Files.readAllBytes(temp.resolve("tab.csv")))).toString();
            assertFalse(tabText.contains("id\tname"), tabText);
            assertTrue(tabText.contains("\"1\"\t\"Żółć\"\t"), tabText);
            assertEquals("\"id\"inameinoteiamount\n", Files.readString(temp.resolve("empty.csv")));
            assertEquals(0, Files.size(temp.resolve("empty-no-header.csv")));
            assertSuccess(cli("run", reread, backend));
            assertCsv(temp.resolve("checked.csv"), List.of("id", "name", "note", "amount"), List.of(3), doubled);
        }
    }

    @Test
    void infersConfiguredCsvWithoutTreatingQuotedMarkersAsNull() throws Exception {
        Files.writeString(temp.resolve("bom.csv"), "\uFEFFid|qty|enabled|day|stamp|label\n"
                + "1|5|TRUE|2026-04-30|2026-04-30T12:15:00|café\n"
                + "2|N/A|NULL|N/A|NULL|NULL\n"
                + "3|||||\"NULL\"\n4|N/A|NULL|N/A|NULL|\"\"\n5|N/A|NULL|N/A|NULL|   \n");
        Files.writeString(temp.resolve("latin.csv"), "id;name\n6;André\n", StandardCharsets.ISO_8859_1);
        Files.writeString(temp.resolve("windows.csv"), "id;name\n7;€\n", Charset.forName("windows-1252"));
        var longText = "a".repeat(9000) + "😀";
        Files.writeString(temp.resolve("unicode.csv"), "id🧪code🧪val\r\n1🧪\"" + longText + "\"🧪NULL\r\n2🧪\"NULL\"🧪7\r\n");
        var file = Files.writeString(temp.resolve("infer-csv-options.etl"), """
                PIPELINE InferCsvOptions
                SOURCE input FROM CSV "bom.csv" DELIMITER "|" NULL VALUES ("N/A", "NULL") SCHEMA INFER
                SOURCE latin FROM CSV "latin.csv" DELIMITER ";" ENCODING "ISO-8859-1" SCHEMA INFER
                SOURCE windows FROM CSV "windows.csv" DELIMITER ";" ENCODING "windows-1252" SCHEMA INFER
                SOURCE unicode FROM CSV "unicode.csv" DELIMITER "🧪" NULL VALUES ("NULL", "N/A")
                    SCHEMA (id INTEGER, code STRING, val INTEGER)
                TRANSFORM names AS UNION ALL latin WITH windows
                TRANSFORM unicode_sorted AS SORT unicode BY id
                TRANSFORM picked AS SELECT input COLUMNS id, qty, enabled, day, stamp, label,
                    COALESCE(label, "missing") AS filled, label IS NULL AS missing
                TRANSFORM counted AS GROUP input AGGREGATE COUNT(label) AS labels, COUNT(qty) AS quantities
                OUTPUT picked TO CSV "picked.csv"
                OUTPUT counted TO CSV "counted.csv"
                OUTPUT names TO CSV "names.csv"
                OUTPUT unicode_sorted TO CSV "unicode-out.csv" DELIMITER "🧪"
                """);
        var explanation = cli("explain", file, null);
        assertSuccess(explanation);
        for (String inferred : List.of("qty, type=INTEGER", "enabled, type=BOOLEAN", "day, type=DATE", "stamp, type=TIMESTAMP")) {
            assertTrue(explanation.log().contains(inferred), explanation.log());
        }
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("picked.csv"), List.of("id", "qty", "enabled", "day", "stamp", "label", "filled", "missing"),
                    List.of(), List.of(row("1", "5", "true", "2026-04-30", "2026-04-30T12:15:00.000000", "café", "café", "false"),
                            row("2", null, null, null, null, null, "missing", "true"),
                            row("3", null, null, null, null, "NULL", "NULL", "false"),
                            row("4", null, null, null, null, "", "", "false"),
                            row("5", null, null, null, null, "   ", "   ", "false")));
            assertCsv(temp.resolve("counted.csv"), List.of("labels", "quantities"), List.of(), List.of(row("4", "1")));
            assertCsv(temp.resolve("names.csv"), List.of("id", "name"), List.of(), List.of(row("6", "André"), row("7", "€")));
            assertEquals("id🧪code🧪val\n\"1\"🧪\"" + longText + "\"🧪\n\"2\"🧪\"NULL\"🧪\"7\"\n",
                    Files.readString(temp.resolve("unicode-out.csv")));
        }
    }

    @Test
    void keepsRawCsvMarkersInRejectionsAndNormalizesBeforeDataQualityRules() throws Exception {
        Files.writeString(temp.resolve("quality-options.csv"), "id;code;amount;stamp\n"
                + "1;NULL;N/A;N/A\n2;\"NULL\";1,25;30/04/2026\n3;NULL;bad;N/A\n4;OK;\"N/A\";N/A\n");
        var template = """
                PIPELINE CsvQualityOptions
                SOURCE input FROM CSV "quality-options.csv" DELIMITER ";" NULL VALUES ("NULL", "N/A")
                    SCHEMA (id INTEGER, code STRING, amount DECIMAL(8,2) FORMAT "de-DE",
                        stamp DATE FORMAT "dd/MM/yyyy") ON ERROR %s
                """;
        var reject = Files.writeString(temp.resolve("reject-csv-options.etl"), template.formatted("REJECT TO bad MAX ERRORS 2") + """
                TRANSFORM checked AS VALIDATE input RULE mandatory REQUIRED code, RULE positive CHECK amount > 0
                    ON ERROR REJECT TO invalid
                TRANSFORM checks AS VALIDATE input RULE positive CHECK amount > 0 ON ERROR REJECT TO null_checks
                TRANSFORM quality AS QUALITY input
                TRANSFORM profile AS PROFILE input COLUMNS code
                OUTPUT checked TO CSV "accepted.csv"
                OUTPUT invalid TO CSV "invalid.csv"
                OUTPUT null_checks TO CSV "null-checks.csv"
                OUTPUT bad TO CSV "rejected.csv"
                OUTPUT quality TO CSV "quality.csv"
                OUTPUT profile TO CSV "profile.csv"
                """);
        var skip = Files.writeString(temp.resolve("skip-csv-options.etl"), template.formatted("SKIP MAX ERRORS 2") + """
                TRANSFORM chosen AS SELECT input COLUMNS id
                OUTPUT chosen TO CSV "skipped.csv"
                """);
        var fail = Files.writeString(temp.resolve("fail-csv-options.etl"), template.formatted("FAIL")
                + "OUTPUT input TO CSV \"failed.csv\"\n");
        var rejectHeader = new ArrayList<>(List.of("id", "code", "amount", "stamp"));
        rejectHeader.addAll(List.of("_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason"));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", reject, backend));
            assertCsv(temp.resolve("accepted.csv"), List.of("id", "code", "amount", "stamp"), List.of(2),
                    List.of(row("2", "NULL", "1.25", "2026-04-30")));
            try (var parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get()
                    .parse(Files.newBufferedReader(temp.resolve("rejected.csv")))) {
                assertEquals(rejectHeader, parser.getHeaderNames());
                var failedFields = new HashMap<String, List<String>>();
                for (var record : parser) failedFields.put(record.get("id"), row(record.get("code"), record.get("amount"),
                        record.get("stamp"), record.get("_etl_item"), record.get("_etl_category")));
                assertEquals(Map.of("3", row("NULL", "bad", "N/A", "amount", "INVALID_CONVERSION"),
                        "4", row("OK", "N/A", "N/A", "amount", "INVALID_CONVERSION")), failedFields);
            }
            assertTrue(Files.readString(temp.resolve("invalid.csv")).contains("REQUIRED"));
            assertTrue(Files.readString(temp.resolve("null-checks.csv")).contains("CHECK_NULL"));
            var quality = Files.readString(temp.resolve("quality.csv"));
            assertTrue(quality.contains("\"4\",\"2\",\"2\",\"0\",\"2\""), quality);
            var profile = Files.readString(temp.resolve("profile.csv"));
            assertTrue(profile.contains("\"code\",\"STRING\",\"2\",\"1\",\"1\""), profile);
            assertSuccess(cli("run", skip, backend));
            assertCsv(temp.resolve("skipped.csv"), List.of("id"), List.of(), List.of(row("1"), row("2")));
            var failed = cli("run", fail, backend);
            assertEquals(1, failed.code(), failed.log());
            assertTrue(failed.log().contains("input.amount") && failed.log().contains("Invalid text for DECIMAL"), failed.log());
            assertFalse(Files.exists(temp.resolve("failed.csv")));
        }
    }

    @Test
    void preservesExistingCsvWhenConfiguredParsingOrEncodingFails() throws Exception {
        Files.writeString(temp.resolve("bad-header.csv"), "identifier;code\n1;ok\n");
        Files.writeString(temp.resolve("bad-width.csv"), "1|ok\n2|too|many\n");
        Files.writeString(temp.resolve("bad-quote.csv"), "1|ok\n2|\"unterminated\n");
        var prefix = "1|ok\n".repeat(2000).getBytes(StandardCharsets.UTF_8);
        var invalid = new byte[]{'1', '|', (byte) 0xC3, 'x', '\n'};
        var malformed = Arrays.copyOf(prefix, prefix.length + invalid.length);
        System.arraycopy(invalid, 0, malformed, prefix.length, invalid.length);
        Files.write(temp.resolve("bad-utf8.csv"), malformed);
        Files.writeString(temp.resolve("good.csv"), "id;code\n1;é\n");
        var output = temp.resolve("destination.csv");
        byte[] original = "id,code\n99,original\n".getBytes(StandardCharsets.UTF_8);
        var scenarios = List.of(
                row("bad-header.csv", "DELIMITER \";\"", "", "CSV header"),
                row("bad-width.csv", "DELIMITER \"|\" HEADER FALSE", "", "3 columns; expected 2"),
                row("bad-quote.csv", "DELIMITER \"|\" HEADER FALSE", "", "EOF reached before encapsulated token finished"),
                row("bad-utf8.csv", "DELIMITER \"|\" HEADER FALSE", "", "cannot be decoded as UTF-8"),
                row("good.csv", "DELIMITER \";\"", "ENCODING \"US-ASCII\"", "cannot be encoded as US-ASCII"));
        for (String backend : BACKENDS) {
            for (var scenario : scenarios) {
                Files.write(output, original);
                var file = Files.writeString(temp.resolve("csv-failure.etl"), """
                        PIPELINE CsvOptionsFailure
                        SOURCE input FROM CSV "%s" %s SCHEMA (id INTEGER, code STRING) ON ERROR SKIP
                        OUTPUT input TO CSV "destination.csv" %s
                        """.formatted(scenario.get(0), scenario.get(1), scenario.get(2)));
                var failed = cli("run", file, backend);
                assertEquals(1, failed.code(), failed.log());
                assertTrue(failed.log().contains(scenario.get(3)), failed.log());
                assertArrayEquals(original, Files.readAllBytes(output));
                try (var files = Files.list(temp)) {
                    assertFalse(files.anyMatch(path -> path.getFileName().toString().startsWith(".etl-")));
                }
            }
        }
    }

    @Test
    void resolvesPipelineParametersAcrossCommandsAndBackends() throws Exception {
        Files.writeString(temp.resolve("base.csv"), "id,amount\n1,10.00\n2,25.50\n");
        Files.writeString(temp.resolve("team input=April.csv"), "id,amount\n3,90.25\n4,5.00\n");
        var program = Files.writeString(temp.resolve("parameters.etl"), """
                PIPELINE Parameters
                PARAM src STRING DEFAULT "base.csv"
                PARAM dest STRING
                PARAM cutoff DECIMAL(8,2) DEFAULT 20
                PARAM enabled BOOLEAN DEFAULT TRUE
                PARAM day DATE DEFAULT DATE "2026-04-30"
                PARAM stamp TIMESTAMP DEFAULT TIMESTAMP "2026-04-30T12:15:00"
                PARAM label STRING DEFAULT ""
                PARAM optional STRING DEFAULT "NULL"
                SOURCE input FROM CSV $src SCHEMA INFER
                TRANSFORM eligible AS FILTER input WHERE amount >= $cutoff AND $enabled
                TRANSFORM reporting AS SELECT eligible COLUMNS id, amount, $day AS posted, $stamp AS booked,
                    $label AS label, $optional AS marker
                OUTPUT reporting TO CSV $dest
                """);
        var errors = Map.of(
                List.<String>of(), "Missing required parameter 'dest'",
                List.of("--param", "dest=out.csv", "--param", "unknown=value"), "Unknown parameter 'unknown'",
                List.of("--param", "dest=out.csv", "--param", "dest=again.csv"), "Duplicate override",
                List.of("--param", "dest=out.csv", "--param-null", "dest"), "Duplicate override",
                List.of("--param", "dest=out.csv", "--param", "cutoff=10 OR TRUE"), "Invalid text for DECIMAL",
                List.of("--param", "dest=out.csv", "--param", "src=missing.csv", "--param-null", "cutoff",
                        "--param", "enabled=off"), "invalid BOOLEAN");
        for (var entry : errors.entrySet()) {
            var failure = cli("validate", program, null, entry.getKey().toArray(String[]::new));
            assertEquals(2, failure.code(), failure.log());
            assertTrue(failure.log().contains(entry.getValue()), failure.log());
        }
        String label = "a=\"quoted\"; OUTPUT input TO CSV \"elsewhere.csv\"";
        // Windows ProcessBuilder leaves embedded native-command quotes to its caller.
        String argumentLabel = System.getProperty("os.name").startsWith("Windows") ? label.replace("\"", "\\\"") : label;
        String[] overrides = {"--param", "src=team input=April.csv", "--param", "dest=override report.csv",
                "--param", "cutoff=50", "--param", "label=" + argumentLabel, "--param-null", "optional"};
        assertSuccess(cli("validate", program, null, overrides));
        var plan = cli("explain", program, null, overrides);
        assertSuccess(plan);
        assertTrue(plan.log().contains("team input=April.csv") && plan.log().contains("override report.csv"), plan.log());
        assertSuccess(cli("compile", program, "hop", overrides));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/Parameters.hpl")));
        var header = List.of("id", "amount", "posted", "booked", "label", "marker");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", program, backend, "--param", "dest=default.csv"));
            assertCsv(temp.resolve("default.csv"), header, List.of(1),
                    List.of(row("2", "25.5", "2026-04-30", "2026-04-30T12:15:00.000000", "", "NULL")));
            assertSuccess(cli("run", program, backend, overrides));
            assertCsv(temp.resolve("override report.csv"), header, List.of(1),
                    List.of(row("3", "90.25", "2026-04-30", "2026-04-30T12:15:00.000000", label, null)));
            assertFalse(Files.exists(temp.resolve("elsewhere.csv")));
        }
    }

    @Test
    void routesNamedPostgresAcrossDatabasesWithoutExportingCredentials() throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String from = "etl_source_" + suffix;
        String to = "etl_target_" + suffix;
        try (var admin = postgresConnection(); var databases = admin.createStatement()) {
            try {
                databases.execute("CREATE DATABASE " + from);
                databases.execute("CREATE DATABASE " + to);
                verifyNamedPostgres(from, to);
            } finally {
                databases.execute("DROP DATABASE IF EXISTS " + to);
                databases.execute("DROP DATABASE IF EXISTS " + from);
            }
        }
    }

    private void verifyNamedPostgres(String from, String to) throws Exception {
        String declarations = """
                CONNECTION source_db POSTGRESQL
                    HOST ENV "ETL_TEST_SOURCE_HOST" PORT ENV "ETL_TEST_SOURCE_PORT" DATABASE ENV "ETL_TEST_SOURCE_DB"
                    USER ENV "ETL_TEST_PG_ROLE" PASSWORD ENV "ETL_TEST_SOURCE_SECRET"
                CONNECTION target_db POSTGRESQL
                    HOST ENV "ETL_TEST_TARGET_HOST" PORT ENV "ETL_TEST_TARGET_PORT" DATABASE ENV "ETL_TEST_TARGET_DB"
                    USER ENV "ETL_TEST_PG_ROLE" PASSWORD ENV "ETL_TEST_TARGET_SECRET"
                """;
        String secret = System.getenv().getOrDefault("ETL_PG_PASSWORD", "");
        var env = new HashMap<>(Map.of(
                "ETL_TEST_SOURCE_HOST", System.getenv().getOrDefault("ETL_PG_HOST", "127.0.0.1"),
                "ETL_TEST_TARGET_HOST", System.getenv().getOrDefault("ETL_PG_HOST", "127.0.0.1"),
                "ETL_TEST_SOURCE_PORT", System.getenv().getOrDefault("ETL_PG_PORT", "5433"),
                "ETL_TEST_TARGET_PORT", System.getenv().getOrDefault("ETL_PG_PORT", "5433"),
                "ETL_TEST_SOURCE_DB", from, "ETL_TEST_TARGET_DB", to,
                "ETL_TEST_PG_ROLE", System.getenv().getOrDefault("ETL_PG_USER", "etl"),
                "ETL_TEST_SOURCE_SECRET", secret, "ETL_TEST_TARGET_SECRET", secret,
                "ETL_PG_DATABASE", "unused_default_" + UUID.randomUUID().toString().substring(0, 8)));
        var file = Files.writeString(temp.resolve("named.etl"), """
                PIPELINE NamedPostgres
                PARAM source_table STRING DEFAULT "orders"
                PARAM minimum_id INTEGER DEFAULT 2
                """ + declarations + """
                SOURCE input FROM POSTGRESQL $source_table CONNECTION source_db SCHEMA INFER
                SOURCE extra FROM POSTGRESQL "extra" CONNECTION source_db SCHEMA
                    (id INTEGER, amount DECIMAL(12,2), active BOOLEAN, posted DATE)
                TRANSFORM eligible AS FILTER input WHERE id >= $minimum_id
                TRANSFORM selected AS UNION ALL eligible WITH extra
                OUTPUT selected TO POSTGRESQL "history" CONNECTION target_db MODE APPEND MAP (id TO record_id) BATCH SIZE 1
                OUTPUT selected TO POSTGRESQL "history" CONNECTION source_db MODE APPEND MAP (id TO record_id) BATCH SIZE 2
                OUTPUT selected TO POSTGRESQL "snapshot" CONNECTION target_db MODE OVERWRITE MAP (id TO record_id) BATCH SIZE 2
                OUTPUT selected TO POSTGRESQL "current_data" CONNECTION target_db
                    MODE UPSERT KEY (id) CREATE IF NOT EXISTS BATCH SIZE 2
                """);
        try (var inputDb = postgresConnection(from); var input = inputDb.createStatement();
             var outputDb = postgresConnection(to); var output = outputDb.createStatement()) {
            input.execute("CREATE TABLE orders (id integer, amount numeric(12,2), active boolean, posted date)");
            input.execute("CREATE TABLE extra (LIKE orders)");
            input.execute("INSERT INTO orders VALUES (1, 1, FALSE, DATE '2026-04-29'),"
                    + " (2, 2.25, TRUE, DATE '2026-04-30'), (3, 3.75, NULL, NULL)");
            input.execute("INSERT INTO extra VALUES (4, NULL, FALSE, DATE '2026-05-01')");
            output.execute("CREATE TABLE orders (unexpected text)");
            input.execute("CREATE TABLE history (record_id integer)");
            output.execute("CREATE TABLE history (record_id bigint)");
            output.execute("CREATE TABLE snapshot (record_id bigint)");

            var validate = cli(env, "validate", file, null, "--check-destinations");
            assertNoPassword(validate.log(), secret);
            assertSuccess(validate);
            assertNull(sqlString(output, "SELECT to_regclass('public.current_data')::text"));
            assertNull(sqlString(input, "SELECT to_regclass('public.current_data')::text"));
            var plan = cli(env, "explain", file, null);
            assertNoPassword(plan.log(), secret);
            assertSuccess(plan);
            assertTrue(plan.log().contains("connection=source_db") && plan.log().contains("connection=target_db")
                    && plan.log().contains("amount, type=DECIMAL(12,2)"), plan.log());

            var withoutTarget = new HashMap<>(env);
            withoutTarget.put("ETL_TEST_TARGET_SECRET", "");
            var exported = cli(withoutTarget, "compile", file, "hop", "--param", "minimum_id=2");
            assertNoPassword(exported.log(), secret);
            assertSuccess(exported);
            assertFalse(exported.log().contains("Removed a hop"), exported.log());
            var artifacts = temp.resolve("artifacts");
            try (var files = Files.walk(artifacts)) {
                var metadata = files.filter(path -> path.toString().endsWith(".json") || path.toString().endsWith(".hpl")).toList();
                var texts = new ArrayList<String>();
                for (var artifact : metadata) {
                    var contents = Files.readString(artifact);
                    assertNoPassword(contents, secret);
                    texts.add(contents);
                }
                assertTrue(texts.stream().anyMatch(text -> text.contains("${ETL_TEST_SOURCE_SECRET}")));
                assertTrue(texts.stream().anyMatch(text -> text.contains("${ETL_TEST_TARGET_SECRET}")));
            }
            var missing = cli(withoutTarget, "validate", file, null, "--check-destinations");
            assertEquals(1, missing.code(), missing.log());
            assertTrue(missing.log().contains("target_db") && missing.log().contains("ETL_TEST_TARGET_SECRET"), missing.log());
            var invalid = new HashMap<>(env);
            invalid.put("ETL_TEST_TARGET_PORT", "65536");
            var invalidPort = cli(invalid, "validate", file, null, "--check-destinations");
            assertEquals(1, invalidPort.code(), invalidPort.log());
            assertTrue(invalidPort.log().contains("1 to 65535"), invalidPort.log());
            invalid.put("ETL_TEST_TARGET_HOST", "hostname/extra?option=value");
            var invalidHost = cli(invalid, "validate", file, null, "--check-destinations");
            assertEquals(1, invalidHost.code(), invalidHost.log());
            assertTrue(invalidHost.log().contains("ETL_TEST_TARGET_HOST"), invalidHost.log());
            var injection = cli(Map.of(), "validate", file, null, "--param", "source_table=orders; DROP TABLE orders");
            assertEquals(2, injection.code(), injection.log());
            assertTrue(injection.log().contains("must be table or schema.table"), injection.log());

            var failureFile = Files.writeString(temp.resolve("named-failure.etl"), "PIPELINE NamedPostgresFailure\n"
                    + declarations + """
                    SOURCE input FROM CSV "rollback.csv" SCHEMA (id INTEGER) ON ERROR SKIP
                    OUTPUT input TO POSTGRESQL "checked" CONNECTION target_db MODE OVERWRITE BATCH SIZE 1
                    """);
            Files.writeString(temp.resolve("rollback.csv"), "id\n2\n3\n");
            output.execute("CREATE TABLE checked (id integer CONSTRAINT no_three CHECK (id <> 3))");
            output.execute("INSERT INTO checked VALUES (99)");
            for (String backend : BACKENDS) {
                input.execute("TRUNCATE history");
                output.execute("TRUNCATE history, snapshot");
                output.execute("INSERT INTO history VALUES (98)");
                output.execute("INSERT INTO snapshot VALUES (99)");
                var success = cli(env, "run", file, backend);
                assertNoPassword(success.log(), secret);
                assertSuccess(success);
                assertDatabaseInts(input, "SELECT record_id FROM history ORDER BY record_id", 2, 3, 4);
                assertDatabaseInts(output, "SELECT record_id FROM history ORDER BY record_id", 2, 3, 4, 98);
                assertDatabaseInts(output, "SELECT record_id FROM snapshot ORDER BY record_id", 2, 3, 4);
                assertDatabaseInts(output, "SELECT id FROM current_data ORDER BY id", 2, 3, 4);
                assertEquals("2.25:true:2026-04-30", sqlString(output,
                        "SELECT amount::text || ':' || active::text || ':' || posted::text FROM current_data WHERE id = 2"));
                assertNull(sqlString(output, "SELECT active::text FROM current_data WHERE id = 3"));
                assertNull(sqlString(input, "SELECT to_regclass('public.current_data')::text"));
                var failure = cli(env, "run", failureFile, backend);
                assertNoPassword(failure.log(), secret);
                assertEquals(1, failure.code(), failure.log());
                assertTrue(failure.log().contains("no_three") && failure.log().contains("target_db"), failure.log());
                assertDatabaseInts(output, "SELECT id FROM checked", 99);
                assertNoLoadStages(input);
                assertNoLoadStages(output);
            }
        }
    }

    private static void assertNoPassword(String text, String secret) {
        if (secret.length() >= 8) assertFalse(text.contains(secret), "PostgreSQL credential appeared in CLI output or export.");
    }

    @Test
    void writesTypedJsonAndRoundTripsInSortAndLimitOrder() throws Exception {
        String label = "Żółć 😀\ntext\tquotes \"A\" and backslash \\";
        var schema = "(id INTEGER, ref LONG, label STRING(60), amount DECIMAL(32,6), paid BOOLEAN, day DATE, stamp TIMESTAMP)";
        var names = List.of("id", "ref", "label", "amount", "paid", "day", "stamp");
        try (var csv = CSVFormat.DEFAULT.builder().setQuoteMode(QuoteMode.ALL_NON_NULL).setNullString("").get()
                .print(Files.newBufferedWriter(temp.resolve("typed.csv")))) {
            csv.printRecord(names);
            csv.printRecord(1, null, "", null, false, null, null);
            csv.printRecord(4, "9223372036854775807", label, "123456789012345678.123456", true,
                    "2026-04-30", "2026-04-30T12:15:00.123456");
            csv.printRecord(2, null, "   ", null, null, null, null);
            csv.printRecord(5, null, null, null, null, null, null);
            csv.printRecord(3, "-9223372036854775808", "NULL", "-0.000001", null, null, null);
        }
        var file = Files.writeString(temp.resolve("write-json.etl"), """
                PIPELINE WriteJson
                PARAM output_file STRING
                SOURCE orders FROM CSV "typed.csv" SCHEMA %s
                TRANSFORM ordered AS SORT orders BY id DESC
                TRANSFORM top_rows AS LIMIT ordered 3
                TRANSFORM no_rows AS LIMIT ordered 0
                OUTPUT ordered TO JSON $output_file
                OUTPUT top_rows TO JSON "limited.json"
                OUTPUT no_rows TO JSON "empty.json"
                """.formatted(schema));
        var reread = Files.writeString(temp.resolve("reread-json.etl"), """
                PIPELINE RereadJson
                SOURCE orders FROM JSON "team output.json" SCHEMA %s
                TRANSFORM ordered AS SORT orders BY id DESC
                OUTPUT ordered TO JSON "roundtrip.json"
                """.formatted(schema));
        var options = new String[]{"--param", "output_file=team output.json"};
        assertSuccess(cli("validate", file, null, options));
        var explanation = cli("explain", file, null, options);
        assertSuccess(explanation);
        assertTrue(explanation.log().contains("format=JSON") && explanation.log().contains("team output.json"), explanation.log());
        assertSuccess(cli("compile", file, "hop", options));
        try (var files = Files.list(temp.resolve("artifacts/csv-runtime"))) {
            assertTrue(files.anyMatch(path -> path.getFileName().toString().startsWith("gson-")));
        }
        var expected = List.of(
                jsonRow(names, new BigDecimal("5"), null, null, null, null, null, null),
                jsonRow(names, new BigDecimal("4"), new BigDecimal("9223372036854775807"), label,
                        new BigDecimal("123456789012345678.123456"), true, "2026-04-30", "2026-04-30T12:15:00.123456"),
                jsonRow(names, new BigDecimal("3"), new BigDecimal("-9223372036854775808"), "NULL",
                        new BigDecimal("-0.000001"), null, null, null),
                jsonRow(names, new BigDecimal("2"), null, "   ", null, null, null, null),
                jsonRow(names, new BigDecimal("1"), null, "", null, false, null, null));
        for (String backend : BACKENDS) {
            Files.writeString(temp.resolve("team output.json"), "[{\"old\":true}]");
            Files.writeString(temp.resolve("empty.json"), "[{\"old\":true}]");
            assertSuccess(cli("run", file, backend, options));
            var actual = jsonRows(temp.resolve("team output.json"));
            assertEquals(expected, actual);
            actual.forEach(record -> assertEquals(names, List.copyOf(record.keySet())));
            assertEquals(expected.subList(0, 3), jsonRows(temp.resolve("limited.json")));
            assertEquals("[]", Files.readString(temp.resolve("empty.json")));
            assertSuccess(cli("run", reread, backend));
            assertEquals(expected, jsonRows(temp.resolve("roundtrip.json")));
            assertNoJsonStages();
        }
    }

    @Test
    void writesJsonAcceptedRejectedQualityAndProfileOutputs() throws Exception {
        Files.copy(ROOT.resolve("datasets/json-orders.json"), temp.resolve("json-orders.json"));
        var file = Files.writeString(temp.resolve("quality-json-output.etl"), """
                PIPELINE JsonQualityOutputs
                SOURCE orders FROM JSON "json-orders.json"
                    SCHEMA (id INTEGER, name STRING(5), amount DECIMAL(12,2), paid BOOLEAN, posted DATE)
                    ON ERROR REJECT TO rejected MAX ERRORS 25 PERCENT
                TRANSFORM quality AS QUALITY orders
                TRANSFORM profile_data AS PROFILE orders COLUMNS name
                OUTPUT orders TO JSON "accepted.json"
                OUTPUT rejected TO JSON "rejected.json"
                OUTPUT quality TO JSON "quality.json"
                OUTPUT profile_data TO JSON "profile.json"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            var accepted = jsonRows(temp.resolve("accepted.json"));
            assertEquals(List.of(new BigDecimal("101"), new BigDecimal("103"), new BigDecimal("104")),
                    accepted.stream().map(row -> (BigDecimal) row.get("id")).sorted().toList());
            assertEquals(new BigDecimal("100.00"), accepted.stream().filter(row -> new BigDecimal("104").equals(row.get("id")))
                    .findFirst().orElseThrow().get("amount"));
            var rejected = jsonRows(temp.resolve("rejected.json")).getFirst();
            assertEquals(List.of("id", "name", "amount", "paid", "posted",
                    "_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason"), List.copyOf(rejected.keySet()));
            assertEquals("102", rejected.get("id"));
            assertEquals("Żaneta", rejected.get("name"));
            assertNull(rejected.get("amount"));
            assertEquals("false", rejected.get("paid"));
            assertEquals("STRING_TRUNCATION", rejected.get("_etl_category"));
            var quality = jsonRows(temp.resolve("quality.json")).getFirst();
            assertEquals(new BigDecimal("4"), quality.get("total_records"));
            assertEquals(new BigDecimal("1"), quality.get("rejected_records"));
            assertEquals(new BigDecimal("25.000000"), quality.get("error_percent"));
            var profile = jsonRows(temp.resolve("profile.json")).getFirst();
            assertEquals("name", profile.get("column_name"));
            assertEquals(new BigDecimal("3"), profile.get("total_rows"));
            assertEquals(new BigDecimal("0"), profile.get("null_count"));
            assertNoJsonStages();
        }
    }

    @Test
    void protectsJsonDestinationsAfterSourceAndQualityFailures() throws Exception {
        var output = temp.resolve("destination.json");
        var input = temp.resolve("values.csv");
        var file = temp.resolve("failure-json-output.etl");
        String original = "[{\"id\":99}]";
        var cases = List.of(
                row("id\n1\nbad\n", "", "orders", "Invalid text for INTEGER"),
                row("id\n1\n-2\n", "\nTRANSFORM cleaned AS VALIDATE orders RULE positive CHECK id > 0", "cleaned", "CHECK evaluated to FALSE"),
                row("id\n1\nbad\n", " ON ERROR SKIP MAX ERRORS 0", "orders", "exceeded MAX ERRORS"));
        for (String backend : BACKENDS) {
            for (var scenario : cases) {
                Files.writeString(output, original);
                Files.writeString(input, scenario.getFirst());
                Files.writeString(file, """
                        PIPELINE FailedJsonOutput
                        SOURCE orders FROM CSV "values.csv" SCHEMA (id INTEGER)%s
                        TRANSFORM no_rows AS LIMIT %s 0
                        OUTPUT no_rows TO JSON "destination.json"
                        """.formatted(scenario.get(1), scenario.get(2)));
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains(scenario.get(3)), result.log());
                assertEquals(original, Files.readString(output));
                assertNoJsonStages();
            }
        }
        Files.writeString(file, """
                PIPELINE ConflictingJson
                SOURCE orders FROM CSV "values.csv" SCHEMA (id INTEGER)
                OUTPUT orders TO JSON "values.csv"
                """);
        var collision = cli("compile", file, "hop");
        assertEquals(1, collision.code(), collision.log());
        assertTrue(collision.log().contains("JSON output would replace an input"), collision.log());
        Files.writeString(file, """
                PIPELINE ConflictingFileOutputs
                SOURCE orders FROM CSV "values.csv" SCHEMA (id STRING)
                OUTPUT orders TO CSV "destination.json"
                OUTPUT orders TO JSON "./destination.json"
                """);
        var duplicate = cli("compile", file, "hop");
        assertEquals(1, duplicate.code(), duplicate.log());
        assertTrue(duplicate.log().contains("File outputs share the same path"), duplicate.log());
        assertEquals(original, Files.readString(output));
    }

    @Test
    void cleansJsonStagesAfterEncodingAndPublicationFailures() throws Exception {
        var output = Files.writeString(temp.resolve("write-failure.json"), "[{\"old\":true}]");
        var schema = new Schema(List.of(new Schema.Field("value", Type.STRING)));
        assertThrows(IOException.class, () -> {
            try (var stage = new StagedJson(output, schema)) {
                stage.add(new Object[]{String.valueOf(Character.MIN_HIGH_SURROGATE)});
                stage.publish();
            }
        });
        assertEquals("[{\"old\":true}]", Files.readString(output));
        assertNoJsonStages();

        var blocked = temp.resolve("blocked.json");
        try (var stage = new StagedJson(blocked, schema)) {
            stage.add(new Object[]{"staged"});
            Files.createDirectory(blocked);
            Files.writeString(blocked.resolve("sentinel"), "keep");
            assertThrows(IOException.class, stage::publish);
        }
        assertEquals("keep", Files.readString(blocked.resolve("sentinel")));
        assertNoJsonStages();
    }

    @Test
    void writesPostgresTypesToJson() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".orders (id bigint, amount numeric(28,6), stamp timestamp, paid boolean)");
                sql.execute("INSERT INTO " + schema + ".orders VALUES "
                        + "(9223372036854775807, 123456789012345678.123456, TIMESTAMP '2026-04-30 12:15:00.999999', true)");
                var program = Files.writeString(temp.resolve("postgres-json-output.etl"), """
                        PIPELINE PostgresJson
                        SOURCE orders FROM POSTGRESQL "%s.orders"
                            SCHEMA (id LONG, amount DECIMAL(28,6), stamp TIMESTAMP, paid BOOLEAN)
                        OUTPUT orders TO JSON "postgres.json"
                        """.formatted(schema));
                var expected = List.of(jsonRow(List.of("id", "amount", "stamp", "paid"),
                        new BigDecimal("9223372036854775807"), new BigDecimal("123456789012345678.123456"),
                        "2026-04-30T12:15:00.999999", true));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", program, backend));
                    assertEquals(expected, jsonRows(temp.resolve("postgres.json")));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private List<Map<String, Object>> jsonRows(Path path) throws IOException {
        try (var reader = new JsonReader(Files.newBufferedReader(path))) {
            reader.setStrictness(Strictness.STRICT);
            var rows = new ArrayList<Map<String, Object>>();
            reader.beginArray();
            while (reader.hasNext()) {
                var object = JsonParser.parseReader(reader).getAsJsonObject();
                var fields = new LinkedHashMap<String, Object>();
                object.entrySet().forEach(entry -> {
                    var value = entry.getValue();
                    if (value.isJsonNull()) {
                        fields.put(entry.getKey(), null);
                    } else {
                        var scalar = value.getAsJsonPrimitive();
                        fields.put(entry.getKey(), scalar.isBoolean() ? scalar.getAsBoolean()
                                : scalar.isNumber() ? scalar.getAsBigDecimal() : scalar.getAsString());
                    }
                });
                rows.add(fields);
            }
            reader.endArray();
            assertEquals(com.google.gson.stream.JsonToken.END_DOCUMENT, reader.peek());
            return rows;
        }
    }

    private Map<String, Object> jsonRow(List<String> names, Object... values) {
        var row = new LinkedHashMap<String, Object>();
        for (int i = 0; i < names.size(); i++) row.put(names.get(i), values[i]);
        return row;
    }

    private void assertNoJsonStages() throws IOException {
        try (var files = Files.list(temp)) {
            assertFalse(files.anyMatch(path -> path.getFileName().toString().startsWith(".etl-json-")));
        }
    }

    @Test
    void readsExplicitJsonWithCheckedScalarsAndParameterizedPaths() throws Exception {
        Files.writeString(temp.resolve("team orders.json"), """
                [
                    {"stamp":"2026-04-30T12:15:00.123456","amount":123456789012345678.123456,"id":1e0,
                     "label":"Żółć \\uD83D\\uDE00\\ntext\\t\\"A\\"","ref":9223372036854775807,"enabled":true,
                     "day":"30/04/2026","extra":false},
                    {"id":2,"label":"","amount":"1.234,50","enabled":"false"},
                    {"id":3,"label":"   ","amount":null,"day":null},
                    {"id":4,"label":"NULL","amount":-2.25,"enabled":false},
                    {"id":5,"label":5e2},
                    {"id":6,"Label":"ignored exact-case mismatch"}
                ]
                """);
        var file = Files.writeString(temp.resolve("read-json.etl"), """
                PIPELINE ReadJson
                PARAM input_file STRING
                SOURCE orders FROM JSON $input_file SCHEMA
                    (id INTEGER, ref LONG, label STRING(30), amount DECIMAL(32,6) FORMAT "de-DE",
                     enabled BOOLEAN, day DATE FORMAT "dd/MM/yyyy", stamp TIMESTAMP)
                TRANSFORM ordered AS SORT orders BY id
                OUTPUT ordered TO CSV "orders.csv"
                """);
        var param = new String[]{"--param", "input_file=team orders.json"};
        assertSuccess(cli("validate", file, null, param));
        var explanation = cli("explain", file, null, param);
        assertSuccess(explanation);
        assertTrue(explanation.log().contains("format=JSON") && explanation.log().contains("team orders.json"), explanation.log());
        assertSuccess(cli("compile", file, "hop", param));
        try (var files = Files.list(temp.resolve("artifacts/csv-runtime"))) {
            assertTrue(files.anyMatch(path -> path.getFileName().toString().startsWith("gson-")));
        }
        var expected = List.of(
                row("1", "9223372036854775807", "Żółć 😀\ntext\t\"A\"", "123456789012345678.123456",
                        "true", "2026-04-30", "2026-04-30T12:15:00.123456"),
                row("2", null, "", "1234.5", "false", null, null),
                row("3", null, "   ", null, null, null, null),
                row("4", null, "NULL", "-2.25", "false", null, null),
                row("5", null, "5e2", null, null, null, null),
                row("6", null, null, null, null, null, null));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend, param));
            assertCsv(temp.resolve("orders.csv"), List.of("id", "ref", "label", "amount", "enabled", "day", "stamp"),
                    List.of(3), expected);
        }
    }

    @Test
    void infersJsonFromAllRecordsAndSupportsAnExplicitEmptyArray() throws Exception {
        Files.writeString(temp.resolve("infer.json"), """
                [
                    {"stamp":"2026-04-30T12:15:00","wide":1,"id":1,"qty":1e-2,"nil":null,"flag":true,
                     "mixed":10,"code":"001","posted":"30/04/2026"},
                    {"code":"002","mixed":"010","wide":2147483648,"id":2,"qty":123456789012345678.123,
                     "posted":"01/05/2026","late":"appeared"}
                ]
                """);
        Files.writeString(temp.resolve("empty.json"), "[]");
        var file = Files.writeString(temp.resolve("infer-json.etl"), """
                PIPELINE InferJson
                SOURCE orders FROM JSON "infer.json" SCHEMA INFER OVERRIDE (posted DATE FORMAT "dd/MM/yyyy")
                SOURCE no_rows FROM JSON "empty.json" SCHEMA (id INTEGER)
                OUTPUT orders TO CSV "inferred.csv"
                OUTPUT no_rows TO CSV "empty.csv"
                """);
        var explain = cli("explain", file, null);
        assertSuccess(explain);
        for (String type : List.of("wide, type=LONG", "id, type=INTEGER", "qty, type=DECIMAL(21,3)",
                "nil, type=STRING", "flag, type=BOOLEAN", "stamp, type=TIMESTAMP", "posted, type=DATE", "mixed, type=STRING")) {
            assertTrue(explain.log().contains(type), explain.log());
        }
        var emptyInference = Files.writeString(temp.resolve("empty-infer.etl"),
                Files.readString(file).replace("SCHEMA (id INTEGER)", "SCHEMA INFER"));
        var failed = cli("validate", emptyInference, null);
        assertEquals(2, failed.code(), failed.log());
        assertTrue(failed.log().contains("no fields to infer"), failed.log());
        var header = List.of("code", "flag", "id", "late", "mixed", "nil", "posted", "qty", "stamp", "wide");
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("inferred.csv"), header, List.of(7),
                    List.of(row("001", "true", "1", null, "10", null, "2026-04-30", "0.01", "2026-04-30T12:15:00.000000", "1"),
                            row("002", null, "2", "appeared", "010", null, "2026-05-01", "123456789012345678.123", null, "2147483648")));
            assertEquals("id\n", Files.readString(temp.resolve("empty.csv")));
        }
    }

    @Test
    void appliesJsonErrorPoliciesAndKeepsRejectedScalarValues() throws Exception {
        Files.writeString(temp.resolve("quality.json"), """
                [
                    {"id":1,"amount":1.25,"active":true},
                    {"id":2,"amount":9.99999e3,"active":1},
                    {"id":3,"amount":"bad","active":true},
                    {"id":4,"amount":1.001,"active":false},
                    {"id":5,"active":null}
                ]
                """);
        var program = """
                PIPELINE JsonQuality
                SOURCE orders FROM JSON "quality.json" SCHEMA (id INTEGER, amount DECIMAL(4,2), active BOOLEAN) %s
                """;
        var reject = Files.writeString(temp.resolve("reject-json.etl"), program.formatted("ON ERROR REJECT TO bad MAX ERRORS 60 PERCENT") + """
                TRANSFORM quality AS QUALITY orders
                OUTPUT orders TO CSV "accepted.csv"
                OUTPUT bad TO CSV "rejected.csv"
                OUTPUT quality TO CSV "quality.csv"
                """);
        var skip = Files.writeString(temp.resolve("skip-json.etl"), program.formatted("ON ERROR SKIP MAX ERRORS 3")
                + "OUTPUT orders TO CSV \"accepted.csv\"\n");
        var failedCases = List.of(row("", "numeric overflow"), row("ON ERROR SKIP MAX ERRORS 59 PERCENT", "exceeded MAX ERRORS"));
        var expected = List.of(row("1", "1.25", "true"), row("5", null, null));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", reject, backend));
            assertCsv(temp.resolve("accepted.csv"), List.of("id", "amount", "active"), List.of(), expected);
            try (var parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get()
                    .parse(Files.newBufferedReader(temp.resolve("rejected.csv")))) {
                var invalid = new HashMap<String, List<String>>();
                for (var record : parser) {
                    invalid.put(record.get("id"), row(record.get("amount"), record.get("active"), record.get("_etl_item"),
                            record.get("_etl_category"), record.get("_etl_source"), record.get("_etl_stage")));
                    assertTrue(record.get("_etl_reason").contains("quality.json record " + record.get("id")));
                }
                assertEquals(Map.of("2", row("9.99999e3", "1", "amount", "NUMERIC_OVERFLOW", "orders", "orders"),
                        "3", row("bad", "true", "amount", "INVALID_CONVERSION", "orders", "orders"),
                        "4", row("1.001", "false", "amount", "PRECISION_LOSS", "orders", "orders")), invalid);
            }
            assertTrue(Files.readString(temp.resolve("quality.csv")).contains("\"5\",\"2\",\"3\",\"0\",\"3\""));
            assertSuccess(cli("run", skip, backend));
            assertCsv(temp.resolve("accepted.csv"), List.of("id", "amount", "active"), List.of(), expected);
            for (var scenario : failedCases) {
                var prior = Files.readString(temp.resolve("accepted.csv"));
                var failure = Files.writeString(temp.resolve("fail-json.etl"), program.formatted(scenario.getFirst()) + """
                        TRANSFORM no_rows AS LIMIT orders 0
                        OUTPUT no_rows TO CSV "accepted.csv"
                        """);
                var result = cli("run", failure, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains(scenario.get(1)), result.log());
                assertEquals(prior, Files.readString(temp.resolve("accepted.csv")));
            }
        }
    }

    @Test
    void treatsJsonStructuralErrorsAsFatalAndProtectsInputsAndOutputs() throws Exception {
        var input = temp.resolve("structural.json");
        var output = temp.resolve("destination.csv");
        var program = """
                PIPELINE BadJson
                SOURCE orders FROM JSON "structural.json" SCHEMA (id INTEGER) ON ERROR REJECT TO bad
                TRANSFORM no_rows AS LIMIT orders 0
                OUTPUT no_rows TO CSV "destination.csv"
                """;
        var file = Files.writeString(temp.resolve("bad-json.etl"), program);
        var scenarios = List.of(
                row("[{\"id\":1},{\"id\":null,\"id\":2}]", "Duplicate property 'id'"),
                row("[{\"id\":1},{\"extra\":{\"nested\":true}}]", "Nested value for property 'extra'"),
                row("[{\"id\":1},{\"id\":[] }]", "Nested value for property 'id'"),
                row("[{\"id\":1},{\"id\":", "Invalid JSON"));
        for (String backend : BACKENDS) {
            for (var scenario : scenarios) {
                Files.writeString(input, scenario.getFirst());
                Files.writeString(output, "id\n99\n");
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains(scenario.get(1)), result.log());
                assertEquals("id\n99\n", Files.readString(output));
            }
        }
        var infer = Files.writeString(temp.resolve("bad-infer.etl"), program.replace("SCHEMA (id INTEGER)", "SCHEMA INFER"));
        for (String invalid : List.of("{}", "[1]", "[] []", "[{\"id\":\"\\uD800\"}]")) {
            Files.writeString(input, invalid);
            var result = cli("validate", infer, null);
            assertEquals(2, result.code(), result.log());
            assertTrue(result.log().contains("Invalid JSON"), result.log());
        }
        Files.write(input, new byte[]{'[', '{', '"', (byte) 0xC3, 'x', '"', ':', '1', '}', ']'});
        var invalidEncoding = cli("validate", infer, null);
        assertEquals(2, invalidEncoding.code(), invalidEncoding.log());
        assertTrue(invalidEncoding.log().contains("Invalid JSON"), invalidEncoding.log());
        Files.writeString(input, "[{\"id\":1}]");
        var conflict = Files.writeString(temp.resolve("same-file.etl"), program.replace("destination.csv", "structural.json"));
        var collided = cli("compile", conflict, "hop");
        assertEquals(1, collided.code(), collided.log());
        assertTrue(collided.log().contains("would replace an input"), collided.log());
        assertEquals("[{\"id\":1}]", Files.readString(input));
    }

    @Test
    void loadsJsonToPostgresAndPreservesTheTargetOnUpstreamFailure() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                String target = schema + ".orders";
                var file = Files.writeString(temp.resolve("json-postgres.etl"), """
                        PIPELINE JsonPostgres
                        SOURCE orders FROM JSON "database.json" SCHEMA (id INTEGER, amount DECIMAL(12,2), paid BOOLEAN)
                            ON ERROR SKIP MAX ERRORS 0
                        OUTPUT orders TO POSTGRESQL "%s" MODE UPSERT KEY (record_id)
                            MAP (id TO record_id, amount TO amount, paid TO paid)
                            CREATE IF NOT EXISTS BATCH SIZE 1
                        """.formatted(target));
                var input = temp.resolve("database.json");
                for (String backend : BACKENDS) {
                    Files.writeString(input, "[{\"id\":1,\"amount\":23.50,\"paid\":true},{\"id\":2,\"amount\":null}]");
                    assertSuccess(cli("run", file, backend));
                    assertDatabaseInts(sql, "SELECT record_id FROM " + target + " ORDER BY record_id", 1, 2);
                    assertEquals("23.50:true", sqlString(sql, "SELECT amount::text || ':' || paid::text FROM " + target + " WHERE record_id = 1"));
                    Files.writeString(input, "[{\"id\":1,\"amount\":42},{\"id\":3,\"amount\":false}]");
                    var failure = cli("run", file, backend);
                    assertEquals(1, failure.code(), failure.log());
                    assertTrue(failure.log().contains("exceeded MAX ERRORS"), failure.log());
                    assertDatabaseInts(sql, "SELECT record_id FROM " + target + " ORDER BY record_id", 1, 2);
                    assertEquals("23.50", sqlString(sql, "SELECT amount::text FROM " + target + " WHERE record_id = 1"));
                    assertNoLoadStages(sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void combinesParameterizedCsvFilesAndLoadsInferredValues() throws Exception {
        String schema = "etl_files_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var sales = Files.createDirectory(temp.resolve("sales"));
                var encoding = Charset.forName("windows-1250");
                var header = "id;name;amount;posted\n";
                var later = Files.writeString(sales.resolve("sales-02.csv"), header
                        + "2147483648;NULL;12345.6789;1/5/2026\n3;\"NULL\";3.40;2/5/2026\n", encoding);
                var first = Files.writeString(sales.resolve("sales-01.csv"), header
                        + "1;\"Żaneta; line\n\"\"quoted\"\"\";1.2;30/4/2026\n", encoding);
                Files.createLink(sales.resolve("sales-03-copy.csv"), first);
                Files.writeString(sales.resolve("ignore.csv"), "incompatible");
                Files.writeString(sales.resolve("sales-04.json"), "incompatible");
                Files.createDirectory(sales.resolve("sales-05.csv"));
                Files.writeString(sales.resolve("sales-05.csv/sales-06.csv"), "incompatible");

                var context = new ExecutionContext(temp, temp.resolve("artifacts"), Map.of());
                var selection = new Plan.Endpoint(Plan.Format.CSV, "sales/sales-*.csv", CsvOptions.DEFAULT, null, false,
                        Plan.FileSelection.GLOB);
                assertEquals(List.of(first.toString(), later.toString()), context.inputPaths(selection));
                var file = Files.writeString(temp.resolve("sales.etl"), """
                        PIPELINE MultipleCsv
                        PARAM pattern STRING DEFAULT "missing/*.csv"
                        SOURCE sales FROM CSV $pattern DELIMITER ";" ENCODING "windows-1250" NULL VALUES ("NULL")
                            SCHEMA INFER OVERRIDE (posted DATE FORMAT "d/M/yyyy")
                        TRANSFORM ordered AS SORT sales BY id
                        OUTPUT ordered TO JSON "combined.json"
                        OUTPUT ordered TO POSTGRESQL "%s.loaded" MODE UPSERT KEY (id) CREATE IF NOT EXISTS BATCH SIZE 2
                        """.formatted(schema));
                var parameter = "pattern=sales/sales-*.csv";
                var explain = cli("explain", file, null, "--param", parameter);
                assertSuccess(explain);
                assertTrue(explain.log().contains("type=LONG") && explain.log().contains("type=DECIMAL(9,4)"), explain.log());
                var fields = List.of("id", "name", "amount", "posted");
                var expected = List.of(
                        jsonRow(fields, BigDecimal.ONE, "Żaneta; line\n\"quoted\"", new BigDecimal("1.2000"), "2026-04-30"),
                        jsonRow(fields, BigDecimal.valueOf(3), "NULL", new BigDecimal("3.4000"), "2026-05-02"),
                        jsonRow(fields, new BigDecimal("2147483648"), null, new BigDecimal("12345.6789"), "2026-05-01"));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", file, backend, "--param", parameter));
                    assertEquals(expected, jsonRows(temp.resolve("combined.json")));
                    assertEquals("1,3,2147483648", sqlString(sql, "SELECT string_agg(id::text, ',' ORDER BY id) FROM " + schema + ".loaded"));
                    assertEquals("12345.6789", sqlString(sql, "SELECT amount::text FROM " + schema + ".loaded WHERE id = 2147483648"));
                    assertNull(sqlString(sql, "SELECT name FROM " + schema + ".loaded WHERE id = 2147483648"));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void combinesJsonDirectoryAndWildcardInputsWithEmptyArraysAndMissingFields() throws Exception {
        var records = Files.createDirectory(temp.resolve("orders"));
        Files.writeString(records.resolve("01.json"), """
                [{"id":1,"amount":1.20,"note":"","paid":true},{"id":3,"amount":0.001,"note":"Żaneta","paid":false}]
                """);
        Files.writeString(records.resolve("02.json"), "[]");
        Files.writeString(records.resolve("03.json"), """
                [{"id":2147483648,"amount":123456789012345.6789,"extra":"kept by inference"}]
                """);
        Files.writeString(records.resolve("ignore.csv"), "incompatible");
        var file = Files.writeString(temp.resolve("multi-json.etl"), """
                PIPELINE MultipleJson
                PARAM directory STRING DEFAULT "missing"
                SOURCE inferred FROM JSON DIRECTORY $directory SCHEMA INFER
                SOURCE explicit_rows FROM JSON "orders/*.json"
                    SCHEMA (id LONG, note STRING, paid BOOLEAN, amount DECIMAL(19,4))
                TRANSFORM selected AS SELECT inferred COLUMNS id, note, paid, amount
                TRANSFORM first_output AS SORT selected BY id
                TRANSFORM second_output AS SORT explicit_rows BY id
                OUTPUT first_output TO CSV "inferred.csv"
                OUTPUT second_output TO CSV "explicit.csv"
                """);
        var columns = List.of("id", "note", "paid", "amount");
        var expected = List.of(row("1", "", "true", "1.2000"), row("3", "Żaneta", "false", "0.0010"),
                row("2147483648", null, null, "123456789012345.6789"));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend, "--param", "directory=orders"));
            assertCsv(temp.resolve("inferred.csv"), columns, List.of(), expected);
            assertCsv(temp.resolve("explicit.csv"), columns, List.of(), expected);
            assertArrayEquals(Files.readAllBytes(temp.resolve("inferred.csv")), Files.readAllBytes(temp.resolve("explicit.csv")));
        }
    }

    @Test
    void appliesCombinedMultiFilePoliciesAndPreservesRejectedValuesAndLocations() throws Exception {
        var parts = Files.createDirectory(temp.resolve("parts"));
        Files.writeString(parts.resolve("01.csv"), "1;2.50;NULL\n2;1.00;\"\"\n3;0.25;\"NULL\"\n");
        Files.writeString(parts.resolve("02.csv"), "4;1.001;NULL\n");
        Files.writeString(parts.resolve("03.csv"), "");
        var source = """
                PIPELINE FileQuality
                SOURCE sales FROM CSV DIRECTORY "parts" HEADER FALSE DELIMITER ";" NULL VALUES ("NULL")
                    SCHEMA (id INTEGER, amount DECIMAL(8,2), label STRING) %s
                """;
        var reject = Files.writeString(temp.resolve("multi-reject.etl"), source.formatted("ON ERROR REJECT TO rejected MAX ERRORS 25 PERCENT") + """
                TRANSFORM quality AS QUALITY sales
                OUTPUT sales TO CSV "accepted.csv"
                OUTPUT rejected TO JSON "rejected.json"
                OUTPUT quality TO JSON "quality.json"
                """);
        var skip = Files.writeString(temp.resolve("multi-skip.etl"), source.formatted("ON ERROR SKIP MAX ERRORS 1") + """
                OUTPUT sales TO CSV "accepted.csv"
                """);
        var expected = List.of(row("1", "2.50", null), row("2", "1.00", ""), row("3", "0.25", "NULL"));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", reject, backend));
            assertCsv(temp.resolve("accepted.csv"), List.of("id", "amount", "label"), List.of(), expected);
            var bad = jsonRows(temp.resolve("rejected.json")).getFirst();
            assertEquals("4", bad.get("id"));
            assertEquals("1.001", bad.get("amount"));
            assertEquals("NULL", bad.get("label"));
            assertEquals("PRECISION_LOSS", bad.get("_etl_category"));
            assertEquals("sales", bad.get("_etl_source"));
            assertTrue(((String) bad.get("_etl_reason")).contains("02.csv record 1"), bad.toString());
            var quality = jsonRows(temp.resolve("quality.json")).getFirst();
            assertEquals(BigDecimal.valueOf(4), quality.get("total_records"));
            assertEquals(BigDecimal.ONE, quality.get("rejected_records"));
            assertEquals(new BigDecimal("25.000000"), quality.get("error_percent"));
            assertSuccess(cli("run", skip, backend));
            assertCsv(temp.resolve("accepted.csv"), List.of("id", "amount", "label"), List.of(), expected);
            var prior = Files.readString(temp.resolve("accepted.csv"));
            for (var failure : List.of(row("", "02.csv record 1"),
                    row("ON ERROR SKIP MAX ERRORS 24 PERCENT", "1 invalid of 4"))) {
                var file = Files.writeString(temp.resolve("multi-fail.etl"), source.formatted(failure.getFirst()) + """
                        TRANSFORM hidden AS LIMIT sales 0
                        OUTPUT hidden TO CSV "accepted.csv"
                        """);
                assertRunFailure(Map.of(), file, backend, failure.get(1));
                assertEquals(prior, Files.readString(temp.resolve("accepted.csv")));
            }
        }
    }

    @Test
    void rejectsEmptySelectionsIncompatibleHeadersAndLaterFatalFileErrors() throws Exception {
        var records = Files.createDirectory(temp.resolve("records"));
        var first = records.resolve("01.csv");
        var second = records.resolve("02.csv");
        var file = temp.resolve("multi-invalid.etl");
        var source = """
                PIPELINE InvalidFiles
                SOURCE input FROM %s %s
                TRANSFORM hidden AS LIMIT input 0
                OUTPUT hidden TO CSV "prior.csv"
                OUTPUT hidden TO JSON "prior.json"
                """;
        for (var empty : List.of("CSV DIRECTORY \"records\"", "JSON \"records/*.json\"")) {
            Files.writeString(file, source.formatted(empty, "SCHEMA INFER"));
            var result = cli("validate", file, null);
            assertEquals(2, result.code(), result.log());
            assertTrue(result.log().contains("No matching regular files"), result.log());
        }
        Files.writeString(first, "id\n1\n");
        Files.writeString(second, "different\n2\n");
        Files.writeString(file, source.formatted("CSV \"records/*.csv\"", "SCHEMA INFER"));
        var incompatible = cli("validate", file, null);
        assertEquals(2, incompatible.code(), incompatible.log());
        assertTrue(incompatible.log().contains("02.csv") && incompatible.log().contains("must be [id], got [different]"),
                incompatible.log());
        Files.writeString(file, source.formatted("CSV \"records/*.csv\"", "SCHEMA (id INTEGER)")
                .replace("\"prior.csv\"", "\"records/generated.csv\""));
        var collision = cli("compile", file, "hop");
        assertEquals(1, collision.code(), collision.log());
        assertTrue(collision.log().contains("output matches an input selection"), collision.log());
        assertFalse(Files.exists(records.resolve("generated.csv")));

        Files.writeString(second, "id\n2,extra\n");
        Files.writeString(records.resolve("01.json"), "[{\"id\":1}]");
        Files.writeString(records.resolve("02.json"), "[{\"id\":2,\"extra\":{\"nested\":true}}]");
        var csv = Files.writeString(temp.resolve("prior.csv"), "id\n99\n");
        var json = Files.writeString(temp.resolve("prior.json"), "[{\"id\":99}]");
        for (String backend : BACKENDS) {
            for (var scenario : List.of(row("CSV \"records/*.csv\"", "02.csv", "has 2 columns"),
                    row("JSON \"records/*.json\"", "02.json", "Nested value for property 'extra'"))) {
                Files.writeString(file, source.formatted(scenario.getFirst(), "SCHEMA (id INTEGER) ON ERROR SKIP"));
                var log = assertRunFailure(Map.of(), file, backend, scenario.get(2));
                assertTrue(log.contains(scenario.get(1)), log);
                assertEquals("id\n99\n", Files.readString(csv));
                assertEquals("[{\"id\":99}]", Files.readString(json));
            }
        }
    }

    @Test
    void manipulatesBusinessRowsAndFiltersCaseOnBothRuntimes() throws Exception {
        var file = example("data-manipulation.etl");
        var guarded = Files.copy(ROOT.resolve("examples/guarded-conversions.etl"),
                temp.resolve("examples/guarded-conversions.etl"));
        Files.copy(ROOT.resolve("datasets/transactions.csv"), temp.resolve("datasets/transactions.csv"));
        Files.copy(ROOT.resolve("datasets/localized-invoices.csv"), temp.resolve("datasets/localized-invoices.csv"));
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/DataManipulation.hpl")));
        var columns = List.of("transaction_id", "missing_customer", "customer_label", "customer_key",
                "customer_slug", "category", "known_amount");
        var selected = List.of(
                List.of("101", "false", "CAFÉ😊", "café😊", "Cafe😊", "large", "1234.5600"),
                List.of("102", "false", "ACME", "acme", "Acme", "standard", "0.0105"),
                List.of("103", "false", "ACME", "acme", "Acme", "large", "9999999999999999.9999"),
                List.of("104", "false", "ACME", "acme", "Acme", "standard", "3.2500"));
        var all = new ArrayList<>(selected);
        all.add(row("105", "true", "UNKNOWN", null, null, "missing", null));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/data-manipulation.csv"), columns, List.of(), all);
            assertCsv(temp.resolve("output/data-manipulation-selected.csv"), columns, List.of(), selected);
            assertSuccess(cli("run", guarded, backend));
            assertCsv(temp.resolve("output/guarded-conversions.csv"), List.of("invoice_id", "units", "amount"), List.of(),
                    List.of(List.of("101", "1250", "10001.90"), List.of("102", "9", "2.50"), List.of("103", "0", "0.00")));
        }
    }

    @Test
    void distinguishesEmptyStringsEndToEndAcrossCsvAndTransforms() throws Exception {
        var file = example("null-and-empty.etl");
        var fixture = Files.copy(ROOT.resolve("datasets/null-and-empty.csv"), temp.resolve("datasets/null-and-empty.csv"));
        String multiline = "comma, line\r\nbreak\nagain";
        Files.writeString(fixture, Files.readString(fixture).replaceAll("comma, line\\Rbreak", multiline));
        assertSuccess(cli("compile", file, "hop"));
        assertTrue(Files.isRegularFile(temp.resolve("artifacts/NullAndEmpty.hpl")));
        try (var libraries = Files.list(temp.resolve("artifacts/csv-runtime"))) {
            assertTrue(libraries.anyMatch(path -> path.getFileName().toString().startsWith("backend-api-")));
        }
        var expressions = Files.writeString(temp.resolve("expressions.etl"), """
                PIPELINE EmptyExpressions
                SOURCE inputs FROM CSV "datasets/null-and-empty.csv" SCHEMA (id INTEGER, value STRING)
                TRANSFORM first AS FILTER inputs WHERE id = 1
                TRANSFORM result AS SELECT first COLUMNS "" IS NULL AS empty_is_null,
                    "" IS NOT NULL AS empty_is_present, NULL IS NULL AS null_is_null,
                    TRIM("   ") AS trimmed, TRIM(NULL) AS null_trim, UPPER("") AS upper_empty,
                    REPLACE("aaa", "a", "") AS removed,
                    COALESCE("", "UNKNOWN") AS retained, COALESCE(NULL, "UNKNOWN") AS fallback,
                    REPLACE("😊", "", "x") AS empty_search
                OUTPUT result TO CSV "expressions.csv"
                """);
        var reread = Files.writeString(temp.resolve("reread.etl"), """
                PIPELINE RereadKeys
                SOURCE items FROM CSV "output/null-and-empty-unique.csv" SCHEMA INFER
                TRANSFORM counts AS GROUP items AGGREGATE COUNT(value) AS non_null, COUNT(*) AS all_rows
                OUTPUT counts TO CSV "reread.csv"
                """);
        var columns = List.of("id", "value", "missing", "present", "retained", "empty_as_null");
        var present = List.of(row("2", "", "false", "true", "", null),
                row("3", "   ", "false", "true", "   ", "   "),
                row("4", "\"\"", "false", "true", "\"\"", "\"\""),
                row("5", "NULL", "false", "true", "NULL", "NULL"),
                row("7", "", "false", "true", "", null),
                row("8", "\\N", "false", "true", "\\N", "\\N"),
                row("9", multiline, "false", "true", multiline, multiline));
        var all = new ArrayList<>(present);
        all.add(row("1", null, "true", "false", "UNKNOWN", null));
        all.add(row("6", null, "true", "false", "UNKNOWN", null));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/null-and-empty.csv"), columns, List.of(), all);
            assertCsv(temp.resolve("output/null-and-empty-present.csv"), columns, List.of(), present);
            assertCsv(temp.resolve("output/null-and-empty-unique.csv"), List.of("value"), List.of(),
                    List.of(row((String) null), row(""), row("   "), row("\"\""), row("NULL"), row("\\N"), row(multiline)));
            assertCsv(temp.resolve("output/null-and-empty-counts.csv"), List.of("value", "non_null", "all_rows"), List.of(),
                    List.of(row(null, "0", "2"), row("", "2", "2"), row("   ", "1", "1"), row("\"\"", "1", "1"),
                            row("NULL", "1", "1"), row("\\N", "1", "1"), row(multiline, "1", "1")));
            assertCsv(temp.resolve("output/null-and-empty-joins.csv"), List.of("id", "empty_values_id"), List.of(),
                    List.of(row("2", "2"), row("2", "7"), row("7", "2"), row("7", "7")));
            assertSuccess(cli("run", expressions, backend));
            assertCsv(temp.resolve("expressions.csv"), List.of("empty_is_null", "empty_is_present", "null_is_null",
                            "trimmed", "null_trim", "upper_empty", "removed", "retained", "fallback", "empty_search"),
                    List.of(), List.of(row("false", "true", "true", "", null, "", "", "", "UNKNOWN", "😊")));
            for (String reader : BACKENDS) {
                assertSuccess(cli("run", reread, reader));
                assertCsv(temp.resolve("reread.csv"), List.of("non_null", "all_rows"), List.of(), List.of(row("6", "7")));
            }
        }
    }

    @Test
    void infersQuotedEmptyTextWithoutDroppingBareNulls() throws Exception {
        var input = Files.writeString(temp.resolve("values.csv"), "id,value\n1,42\n2,\n");
        var file = Files.writeString(temp.resolve("infer.etl"), """
                PIPELINE InferEmpty
                SOURCE input FROM CSV "values.csv" SCHEMA INFER
                OUTPUT input TO CSV "result.csv"
                """);
        var numeric = cli("explain", file, null);
        assertSuccess(numeric);
        assertTrue(numeric.log().contains("value, type=INTEGER"), numeric.log());
        Files.writeString(input, "id,value\n1,42\n2,\n3,\"\"\n");
        var text = cli("explain", file, null);
        assertSuccess(text);
        assertTrue(text.log().contains("value, type=STRING"), text.log());
    }

    @Test
    void handlesUnicodeNullsAndSkipsUnusedConditionalOperands() throws Exception {
        Files.writeString(temp.resolve("input.csv"), """
                id,label,gate,raw
                1,"\u00A0Straße 😊\u3000",true,invalid
                2,,false,17
                3,"\u3000",,19
                """);
        var file = Files.writeString(temp.resolve("branches.etl"), """
                PIPELINE Branches
                SOURCE inputs FROM CSV "input.csv" SCHEMA (id INTEGER, label STRING, gate BOOLEAN, raw STRING)
                TRANSFORM result AS SELECT inputs COLUMNS id,
                    COALESCE(TRIM(label), "empty") AS cleaned,
                    UPPER(TRIM(label)) AS loud, LOWER("İ") AS dotted,
                    REPLACE(TRIM(label), "😊", "♥") AS replaced,
                    REPLACE("a.a", ".", "$") AS literal_replacement,
                    REPLACE("abc", "b", "") AS deleted,
                    REPLACE("abc", "abc", "") IS NULL AS emptied,
                    REPLACE("abc", "b", NULL) IS NULL AS null_replacement,
                    COALESCE(NULL, NULL) IS NULL AS all_null,
                    CASE WHEN gate THEN 7 WHEN CAST(raw AS LONG) > 0 THEN CAST(raw AS LONG) ELSE 0 END AS choice,
                    COALESCE(CASE WHEN gate THEN 11 END, CAST(raw AS LONG), 0) AS first_value,
                    CASE WHEN gate THEN DATE "2024-02-29" ELSE TIMESTAMP "2024-03-01T12:00:00.123456" END AS booked,
                    CASE WHEN gate THEN 1 END AS no_else
                OUTPUT result TO CSV "branch-out.csv"
                TRANSFORM numeric_rows AS FILTER inputs WHERE id > 1
                TRANSFORM checked_rows AS FILTER numeric_rows WHERE CASE WHEN CAST(raw AS LONG) > 17 THEN TRUE END
                TRANSFORM ids AS SELECT checked_rows COLUMNS id
                OUTPUT ids TO CSV "checked-out.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("branch-out.csv"), List.of("id", "cleaned", "loud", "dotted", "replaced",
                            "literal_replacement", "deleted", "emptied", "null_replacement", "all_null", "choice",
                            "first_value", "booked", "no_else"), List.of(),
                    List.of(List.of("1", "Straße 😊", "STRASSE 😊", "i\u0307", "Straße ♥", "a$a", "ac", "false", "true",
                                    "true", "7", "11", "2024-02-29T00:00:00.000000", "1"),
                            row("2", "empty", null, "i\u0307", null, "a$a", "ac", "false", "true", "true",
                                    "17", "17", "2024-03-01T12:00:00.123456", null),
                            row("3", "", "", "i\u0307", "", "a$a", "ac", "false", "true", "true",
                                    "19", "19", "2024-03-01T12:00:00.123456", null)));
            assertCsv(temp.resolve("checked-out.csv"), List.of("id"), List.of(), List.of(List.of("3")));
        }
    }

    @Test
    void reportsFailuresFromEvaluatedConditionalExpressions() throws Exception {
        Files.writeString(temp.resolve("input.csv"), "id,raw\n1,invalid\n");
        var expressions = List.of(
                "CASE WHEN id = 1 THEN CAST(raw AS LONG) ELSE 0 END",
                "COALESCE(CAST(raw AS LONG), 0)",
                "CASE WHEN CAST(raw AS LONG) > 0 THEN NULL END");
        for (var expression : expressions) {
            var file = Files.writeString(temp.resolve("failure.etl"), """
                    PIPELINE CheckedBranch
                    SOURCE inputs FROM CSV "input.csv" SCHEMA (id INTEGER, raw STRING)
                    TRANSFORM result AS SELECT inputs COLUMNS %s AS choice
                    OUTPUT result TO CSV "branch-out.csv"
                    """.formatted(expression));
            for (String backend : BACKENDS) {
                var result = cli("run", file, backend);
                assertEquals(1, result.code(), result.log());
                assertTrue(result.log().contains("CAST from STRING to LONG at"), result.log());
                assertFalse(Files.exists(temp.resolve("branch-out.csv")));
            }
        }
    }

    @Test
    void infersCsvWithLeadingZeroCodesAndManualDateOverride() throws Exception {
        var file = example("schema-inference.etl");
        Files.copy(ROOT.resolve("datasets/inferred-sales.csv"), temp.resolve("datasets/inferred-sales.csv"));
        var explanation = cli("explain", file, null);
        assertSuccess(explanation);
        for (String field : List.of("invoice_code, type=STRING", "posted, type=DATE", "booked_at, type=TIMESTAMP",
                "units, type=LONG", "amount, type=DECIMAL(9,4)", "active, type=BOOLEAN", "blank, type=STRING")) {
            assertTrue(explanation.log().contains(field), explanation.log());
        }
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("output/inferred-sales.csv"),
                    List.of("invoice_code", "posted", "booked_at", "units", "amount", "active", "memo", "blank"), List.of(),
                    List.of(row("00101", "2024-02-29", "2024-02-29T12:00:00.123456", "2", "12345.1000",
                                    "true", "A note, with a comma", null),
                            row("00102", "2024-03-01", "2024-03-01T09:00:00.000000", "2147483648", "0.0015",
                                    "false", "second", null)));
        }
        Files.writeString(temp.resolve("datasets/inferred-sales.csv"), "invoice_code,posted\n00101\n");
        var malformed = cli("validate", file, null);
        assertEquals(2, malformed.code(), malformed.log());
        assertTrue(malformed.log().contains("expected 2"), malformed.log());
    }

    @Test
    void infersPostgresSchemaFromMetadataAndHandlesUnboundedNumericOverride() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var table = schema + ".source_data";
                sql.execute("CREATE TABLE " + table + " (code varchar(8), count_rows bigint, posted date, amount numeric(8,3), extra numeric)");
                sql.execute("INSERT INTO " + table + " VALUES ('001', 5000000000, DATE '2024-02-29', 1.230, 1.0001)");
                var program = """
                        PIPELINE PgInfer
                        SOURCE input FROM POSTGRESQL "%s" SCHEMA INFER%s
                        TRANSFORM checked AS VALIDATE input
                            RULE code_required REQUIRED code, RULE code_key UNIQUE (code), RULE amount_range CHECK amount > 0
                        OUTPUT checked TO CSV "out.csv"
                        """;
                var file = Files.writeString(temp.resolve("infer.etl"), program.formatted(table, ""));
                var ambiguous = cli("validate", file, null);
                assertEquals(2, ambiguous.code(), ambiguous.log());
                assertTrue(ambiguous.log().contains("Cannot infer 'extra'"), ambiguous.log());
                Files.writeString(file, program.formatted(table, " OVERRIDE (extra DECIMAL(18,4))"));
                assertSuccess(cli("validate", file, null));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", file, backend));
                    assertCsv(temp.resolve("out.csv"), List.of("code", "count_rows", "posted", "amount", "extra"),
                            List.of(), List.of(List.of("001", "5000000000", "2024-02-29", "1.230", "1.0001")));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void extractsTypedPostgresQueriesThroughDefaultAndNamedConnections() throws Exception {
        String schema = "etl_query_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".orders (id integer, label varchar(8), amount numeric(28,6),"
                        + " stamp timestamp, posted date, paid boolean)");
                sql.execute("CREATE TABLE " + schema + ".chosen (id integer)");
                sql.execute("INSERT INTO " + schema + ".chosen VALUES (1), (2)");
                sql.execute("INSERT INTO " + schema + ".orders VALUES "
                        + "(1, '', 123456789012345678.123456, TIMESTAMP '2026-04-30 12:15:00.999999', DATE '2024-02-29', TRUE),"
                        + "(2, NULL, 0.000001, NULL, NULL, TRUE), (3, 'ignored', 12.000000, NULL, NULL, FALSE)");
                var records = "WITH matched AS (SELECT o.* FROM " + schema + ".orders o JOIN "
                        + schema + ".chosen c ON o.id = c.id) SELECT id AS order_id, label, amount, stamp, posted,"
                        + " paid, current_setting('transaction_read_only')::varchar(3) AS read_mode FROM matched WHERE paid";
                var totals = "SELECT count(*) AS records, sum(amount) AS total FROM " + schema + ".orders WHERE paid";
                var environment = queryEnvironment(System.getenv().getOrDefault("ETL_PG_USER", "etl"),
                        System.getenv().getOrDefault("ETL_PG_PASSWORD", ""));
                var program = Files.writeString(temp.resolve("postgres-query.etl"), """
                        PIPELINE QueryResults
                        """ + queryConnection() + """
                        SOURCE orders FROM POSTGRESQL QUERY %s SCHEMA INFER
                        SOURCE totals FROM POSTGRESQL QUERY %s CONNECTION reader
                            SCHEMA INFER OVERRIDE (total DECIMAL(28,6))
                        SOURCE empty_rows FROM POSTGRESQL QUERY %s SCHEMA (order_id INTEGER)
                        TRANSFORM ordered AS SORT orders BY order_id ASC
                        TRANSFORM for_db AS SELECT ordered COLUMNS order_id, label, amount
                        OUTPUT ordered TO JSON "orders.json"
                        OUTPUT totals TO CSV "totals.csv"
                        OUTPUT empty_rows TO JSON "empty.json"
                        OUTPUT for_db TO POSTGRESQL "%s.loaded" MODE OVERWRITE CREATE IF NOT EXISTS
                        """.formatted(queryLiteral(records), queryLiteral(totals),
                        queryLiteral("SELECT id AS order_id FROM " + schema + ".orders WHERE FALSE"), schema));
                assertSuccess(cli(environment, "validate", program, null, "--check-destinations"));
                var explain = cli(environment, "explain", program, null);
                assertSuccess(explain);
                assertTrue(explain.log().contains("connection=reader"), explain.log());
                assertFalse(explain.log().contains("current_setting"), explain.log());
                assertSuccess(cli(environment, "compile", program, "hop"));
                var fields = List.of("order_id", "label", "amount", "stamp", "posted", "paid", "read_mode");
                var expected = List.of(
                        jsonRow(fields, BigDecimal.ONE, "", new BigDecimal("123456789012345678.123456"),
                                "2026-04-30T12:15:00.999999", "2024-02-29", true, "on"),
                        jsonRow(fields, BigDecimal.valueOf(2), null, new BigDecimal("0.000001"), null, null, true, "on"));
                for (String backend : BACKENDS) {
                    assertSuccess(cli(environment, "run", program, backend));
                    var orders = jsonRows(temp.resolve("orders.json"));
                    assertEquals(expected, orders);
                    assertEquals(fields, new ArrayList<>(orders.getFirst().keySet()));
                    assertCsv(temp.resolve("totals.csv"), List.of("records", "total"), List.of(),
                            List.of(row("2", "123456789012345678.123457")));
                    assertEquals(List.of(), jsonRows(temp.resolve("empty.json")));
                    assertDatabaseInts(sql, "SELECT order_id FROM " + schema + ".loaded ORDER BY order_id", 1, 2);
                    assertEquals("", sqlString(sql, "SELECT label FROM " + schema + ".loaded WHERE order_id = 1"));
                    assertNull(sqlString(sql, "SELECT label FROM " + schema + ".loaded WHERE order_id = 2"));
                    assertEquals("123456789012345678.123456",
                            sqlString(sql, "SELECT amount::text FROM " + schema + ".loaded WHERE order_id = 1"));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void reconcilesReceiptFilesWithPostgresReferenceAndQualityOnBothBackends() throws Exception {
        var root = Files.createDirectory(temp.resolve("receipts 100% complete"));
        var files = Files.createDirectory(root.resolve("incoming"));
        Files.writeString(files.resolve("01.csv"), """
                id;account;label;amount;stamp
                1;10;"";123456789012345678.123456;2026-04-30T12:15:00.999999
                3;10;Écart;-0.010000;2026-04-30T12:15:01.000001
                """);
        Files.writeString(files.resolve("02.csv"), """
                id;account;label;amount;stamp
                2;99;NULL;0.000001;2026-04-30T12:15:00.000001
                """);
        var schema = "etl_receipts_" + UUID.randomUUID().toString().replace("-", "");
        var target = schema + ".ledger";
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".accounts (code bigint, segment text)");
                sql.execute("INSERT INTO " + schema + ".accounts VALUES (10, 'Retail')");
                sql.execute("CREATE TABLE " + target + " (id integer PRIMARY KEY, label text,"
                        + " amount numeric(24,6), stamp timestamp, segment text)");
                var program = Files.writeString(root.resolve("receipts.etl"), """
                        PIPELINE ReconcileReceipts
                        PARAM receipts_path STRING DEFAULT "missing/*.csv"
                        """ + queryConnection() + """
                        SOURCE receipts FROM CSV $receipts_path DELIMITER ";" NULL VALUES ("NULL")
                            SCHEMA INFER OVERRIDE (amount DECIMAL(24,6), stamp TIMESTAMP)
                        SOURCE accounts FROM POSTGRESQL QUERY %s CONNECTION reader SCHEMA INFER
                        TRANSFORM clean AS VALIDATE receipts
                            RULE nonnegative CHECK amount >= 0 MESSAGE "Refunds need review"
                            ON ERROR REJECT TO rejected MAX ERRORS 1
                        TRANSFORM enriched AS LOOKUP clean WITH accounts ON (account TO code) RETURN segment
                        TRANSFORM ledger AS SELECT enriched COLUMNS id, label, amount, stamp, segment
                        TRANSFORM ordered AS SORT ledger BY id
                        TRANSFORM metrics AS QUALITY clean
                        TRANSFORM labels AS PROFILE ledger COLUMNS label
                        OUTPUT ordered TO JSON "ledger.json"
                        OUTPUT ledger TO CSV "ledger.csv"
                        OUTPUT ledger TO POSTGRESQL "%s" MODE UPSERT KEY (id) BATCH SIZE 1
                        OUTPUT rejected TO JSON "rejects.json"
                        OUTPUT metrics TO JSON "metrics.json"
                        OUTPUT labels TO JSON "labels.json"
                        """.formatted(queryLiteral("SELECT code, segment FROM " + schema + ".accounts"), target));
                var environment = queryEnvironment(System.getenv().getOrDefault("ETL_PG_USER", "etl"),
                        System.getenv().getOrDefault("ETL_PG_PASSWORD", ""));
                var columns = List.of("id", "label", "amount", "stamp", "segment");
                var firstAmount = "123456789012345678.123456";
                var firstStamp = "2026-04-30T12:15:00.999999";
                var secondStamp = "2026-04-30T12:15:00.000001";
                var expected = List.of(
                        jsonRow(columns, BigDecimal.ONE, "", new BigDecimal(firstAmount), firstStamp, "Retail"),
                        jsonRow(columns, BigDecimal.valueOf(2), null, new BigDecimal("0.000001"), secondStamp, null));
                for (String backend : BACKENDS) {
                    sql.execute("TRUNCATE " + target);
                    sql.execute("INSERT INTO " + target + " (id, label) VALUES (1, 'stale'), (99, 'untouched')");
                    var run = cli(environment, "run", program, backend, "--param", "receipts_path=incoming/*.csv");
                    assertSuccess(run);
                    assertTrue(run.log().contains("(UPSERT): COMMITTED (2 records staged)"), run.log());
                    var records = jsonRows(root.resolve("ledger.json"));
                    assertEquals(expected, records);
                    assertEquals(columns, new ArrayList<>(records.getFirst().keySet()));
                    assertCsv(root.resolve("ledger.csv"), columns, List.of(), List.of(
                            row("1", "", firstAmount, firstStamp, "Retail"),
                            row("2", null, "0.000001", secondStamp, null)));
                    var rejects = jsonRows(root.resolve("rejects.json"));
                    assertEquals(1, rejects.size());
                    var reject = rejects.getFirst();
                    assertEquals(BigDecimal.valueOf(3), reject.get("id"));
                    assertEquals("Écart", reject.get("label"));
                    assertEquals(new BigDecimal("-0.010000"), reject.get("amount"));
                    assertEquals("nonnegative", reject.get("_etl_item"));
                    assertTrue(reject.get("_etl_reason").toString().contains("Refunds need review"), reject.toString());
                    var metrics = jsonRows(root.resolve("metrics.json")).getFirst();
                    assertEquals(BigDecimal.valueOf(3), metrics.get("total_records"));
                    assertEquals(BigDecimal.valueOf(2), metrics.get("accepted_records"));
                    assertEquals(BigDecimal.ONE, metrics.get("rejected_records"));
                    var profile = jsonRows(root.resolve("labels.json")).getFirst();
                    assertEquals(BigDecimal.ONE, profile.get("null_count"));
                    assertEquals(BigDecimal.ONE, profile.get("empty_string_count"));
                    try (var stored = sql.executeQuery("SELECT id, label, amount, stamp, segment FROM " + target + " ORDER BY id")) {
                        for (var record : expected) {
                            assertTrue(stored.next());
                            assertEquals(((BigDecimal) record.get("id")).intValueExact(), stored.getInt("id"));
                            assertEquals(record.get("label"), stored.getString("label"));
                            assertEquals(record.get("amount"), stored.getBigDecimal("amount"));
                            assertEquals(java.time.LocalDateTime.parse((String) record.get("stamp")),
                                    stored.getObject("stamp", java.time.LocalDateTime.class));
                            assertEquals(record.get("segment"), stored.getString("segment"));
                        }
                        assertTrue(stored.next());
                        assertEquals(99, stored.getInt("id"));
                        assertEquals("untouched", stored.getString("label"));
                        assertFalse(stored.next());
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void diagnosesInvalidPostgresQueryMetadataWithoutReadingRows() throws Exception {
        try (var connection = postgresConnection()) {
            var file = temp.resolve("metadata.etl");
            for (var scenario : List.of(
                    List.of("SELECT 1 AS id, 2 AS \"ID\"", "SCHEMA INFER", "Duplicate or ambiguous PostgreSQL query column"),
                    List.of("SELECT sum(1::numeric) AS total", "SCHEMA INFER", "Cannot infer 'total'"),
                    List.of("SELECT 1 + AS id", "SCHEMA INFER", "SQLSTATE 42601"),
                    List.of("SELECT 1 AS id", "SCHEMA (id STRING)", "must match STRING"),
                    List.of("SELECT now() AS stamp", "SCHEMA (stamp TIMESTAMP)", "must match TIMESTAMP"),
                    List.of("SELECT 1 AS id", "SCHEMA (missing INTEGER)", "Missing PostgreSQL column 'missing'"))) {
                Files.writeString(file, queryProgram(scenario.get(0), scenario.get(1), "OUTPUT input TO CSV \"unused.csv\""));
                var result = cli("validate", file, null, "--check-destinations");
                assertNotEquals(0, result.code(), result.log());
                assertTrue(result.log().contains(scenario.get(2)), result.log());
            }
        }
    }

    @Test
    void enforcesPostgresQueryPermissionsAndReadOnlyExecutionBeforePublication() throws Exception {
        String schema = "etl_query_" + UUID.randomUUID().toString().replace("-", "");
        String reader = schema + "_reader";
        String password = UUID.randomUUID().toString();
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE ROLE " + reader + " LOGIN PASSWORD '" + password + "'");
                sql.execute("CREATE TABLE " + schema + ".guard (id integer)");
                sql.execute("CREATE TABLE " + schema + ".destination (id integer)");
                sql.execute("INSERT INTO " + schema + ".guard VALUES (7)");
                sql.execute("INSERT INTO " + schema + ".destination VALUES (99)");
                sql.execute("GRANT USAGE ON SCHEMA " + schema + " TO " + reader);
                sql.execute("CREATE FUNCTION " + schema + ".attempt_write() RETURNS integer LANGUAGE sql VOLATILE"
                        + " AS 'INSERT INTO " + schema + ".guard VALUES (8) RETURNING id'");
                var outputs = """
                        TRANSFORM hidden AS LIMIT input 0
                        OUTPUT hidden TO CSV "prior.csv"
                        OUTPUT hidden TO JSON "prior.json"
                        OUTPUT hidden TO POSTGRESQL "%s.destination" MODE OVERWRITE
                        """.formatted(schema);
                var file = temp.resolve("postgres-query-failures.etl");
                var csv = Files.writeString(temp.resolve("prior.csv"), "id\n99\n");
                var json = Files.writeString(temp.resolve("prior.json"), "[{\"id\":99}]");
                var writerQuery = "SELECT " + schema + ".attempt_write() AS id";
                Files.writeString(file, queryProgram(writerQuery, "SCHEMA INFER", outputs));
                assertSuccess(cli("validate", file, null, "--check-destinations"));
                assertDatabaseInts(sql, "SELECT id FROM " + schema + ".guard", 7);
                for (var backend : BACKENDS) {
                    Files.writeString(file, queryProgram(writerQuery, "SCHEMA INFER", outputs));
                    assertRunFailure(Map.of(), file, backend, "SQLSTATE 25006");
                    Files.writeString(file, queryProgram("SELECT 1 + AS id", "SCHEMA (id INTEGER)", outputs));
                    assertRunFailure(Map.of(), file, backend, "SQLSTATE 42601");
                    Files.writeString(file, "PIPELINE QueryChecks\n" + queryConnection()
                            + "SOURCE input FROM POSTGRESQL QUERY " + queryLiteral("SELECT id FROM " + schema + ".guard")
                            + " CONNECTION reader SCHEMA (id INTEGER)\n" + outputs);
                    var log = assertRunFailure(queryEnvironment(reader, password), file, backend, "SQLSTATE 42501");
                    assertFalse(log.contains(password), log);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".guard", 7);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".destination", 99);
                    assertEquals("id\n99\n", Files.readString(csv));
                    assertEquals("[{\"id\":99}]", Files.readString(json));
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
                sql.execute("DROP ROLE IF EXISTS " + reader);
            }
        }
    }

    private String assertRunFailure(Map<String, String> environment, Path file, String backend, String diagnostic)
            throws Exception {
        var result = cli(environment, "run", file, backend);
        assertEquals(1, result.code(), result.log());
        assertTrue(result.log().contains(diagnostic), result.log());
        return result.log();
    }

    private String queryProgram(String sql, String schema, String output) {
        return "PIPELINE QueryChecks\nSOURCE input FROM POSTGRESQL QUERY " + queryLiteral(sql) + " " + schema + "\n" + output;
    }

    private String queryLiteral(String sql) {
        return "\"" + sql.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }

    private String queryConnection() {
        return """
                CONNECTION reader POSTGRESQL HOST ENV "QUERY_HOST" PORT ENV "QUERY_PORT"
                    DATABASE ENV "QUERY_DB" USER ENV "QUERY_USER" PASSWORD ENV "QUERY_SECRET"
                """;
    }

    private Map<String, String> queryEnvironment(String user, String password) {
        return Map.of("QUERY_HOST", System.getenv().getOrDefault("ETL_PG_HOST", "127.0.0.1"),
                "QUERY_PORT", System.getenv().getOrDefault("ETL_PG_PORT", "5433"),
                "QUERY_DB", System.getenv().getOrDefault("ETL_PG_DATABASE", "etl"),
                "QUERY_USER", user, "QUERY_SECRET", password);
    }

    @Test
    void validatesAndLoadsAutomaticAndExplicitPostgresMappings() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var archive = schema + ".invoice_archive";
                var automatic = schema + ".automatic";
                sql.execute("CREATE TABLE " + archive + " (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
                        + " total numeric(18,4) NOT NULL, posted_at timestamp NOT NULL, reference varchar(8) NOT NULL,"
                        + " units_as_decimal numeric(21,2) NOT NULL, status text NOT NULL DEFAULT 'new',"
                        + " marker text GENERATED ALWAYS AS (reference || '-ok') STORED)");
                sql.execute("CREATE TABLE " + automatic + " (marker bigint NOT NULL, invoice_code varchar(8) NOT NULL)");
                var file = example("postgres-mapping.etl");
                Files.copy(ROOT.resolve("datasets/inferred-sales.csv"), temp.resolve("datasets/inferred-sales.csv"));
                Files.writeString(file, Files.readString(file).replace("\"invoice_archive\"", "\"" + archive + "\"") + """

                        TRANSFORM picked AS SELECT sales COLUMNS invoice_code, 7 AS marker
                        OUTPUT picked TO POSTGRESQL "%s"
                        """.formatted(automatic));
                assertSuccess(cli("validate", file, null, "--check-destinations"));
                assertSuccess(cli("compile", file, "hop"));
                assertTrue(Files.readString(temp.resolve("artifacts/MappedInvoices.hpl")).contains("units_as_decimal"));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", file, backend));
                    try (var rows = sql.executeQuery("SELECT * FROM " + archive + " ORDER BY reference")) {
                        assertTrue(rows.next());
                        assertEquals("00101", rows.getString("reference"));
                        assertEquals(new BigDecimal("12345.1000"), rows.getBigDecimal("total"));
                        assertEquals(java.time.LocalDateTime.parse("2024-02-29T00:00:00"),
                                rows.getObject("posted_at", java.time.LocalDateTime.class));
                        assertEquals(new BigDecimal("2.00"), rows.getBigDecimal("units_as_decimal"));
                        assertEquals("new", rows.getString("status"));
                        assertEquals("00101-ok", rows.getString("marker"));
                        assertTrue(rows.getLong("id") > 0);
                        assertTrue(rows.next());
                        assertEquals("00102", rows.getString("reference"));
                        assertEquals(new BigDecimal("2147483648.00"), rows.getBigDecimal("units_as_decimal"));
                        assertFalse(rows.next());
                    }
                    try (var rows = sql.executeQuery("SELECT marker, invoice_code FROM " + automatic + " ORDER BY invoice_code")) {
                        assertTrue(rows.next());
                        assertEquals(7, rows.getLong(1));
                        assertEquals("00101", rows.getString(2));
                        assertTrue(rows.next());
                        assertEquals("00102", rows.getString(2));
                        assertFalse(rows.next());
                    }
                    sql.execute("TRUNCATE " + archive + ", " + automatic);
                }

                var check = temp.resolve("invalid-map.etl");
                var source = "PIPELINE CheckMap\nSOURCE input FROM CSV \"unused.csv\" SCHEMA (code STRING, value LONG)\n";
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + archive
                        + "\" MAP (code TO reference)\n", "Required PostgreSQL column 'total'");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + archive
                        + "\" MAP (value TO id)\n", "GENERATED ALWAYS identity column");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + archive
                        + "\" MAP (code TO missing)\n", "Missing PostgreSQL column 'missing'");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + archive
                        + "\" MAP (code TO total)\n", "Use an explicit CAST");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + archive
                        + "\" MAP (value TO total)\n", "Use an explicit CAST");
                sql.execute("CREATE VIEW " + schema + ".readonly_report AS SELECT DISTINCT total FROM " + archive);
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + schema
                        + ".readonly_report\" MAP (value TO total)\n", "does not accept INSERT");
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void checksNotNullAndSmallintValuesBeforeDatabaseInsertion() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                String table = schema + ".limited_values";
                sql.execute("CREATE TABLE " + table + " (code text NOT NULL, small_value smallint NOT NULL)");
                var file = Files.writeString(temp.resolve("limited.etl"), """
                        PIPELINE LimitedValues
                        SOURCE input FROM CSV "limits.csv" SCHEMA (code STRING, small_value INTEGER)
                        OUTPUT input TO POSTGRESQL "%s"
                        """.formatted(table));
                record InvalidRow(String row, String message) {}
                for (var invalid : List.of(new InvalidRow(",1", "NULL cannot be written to a NOT NULL column"),
                        new InvalidRow("x,32768", "numeric overflow for PostgreSQL SMALLINT"))) {
                    Files.writeString(temp.resolve("limits.csv"), "code,small_value\n" + invalid.row() + "\n");
                    for (String backend : BACKENDS) {
                        var result = cli("run", file, backend);
                        assertEquals(1, result.code(), result.log());
                        assertTrue(result.log().contains(invalid.message()), result.log());
                        try (var rows = sql.executeQuery("SELECT count(*) FROM " + table)) {
                            assertTrue(rows.next());
                            assertEquals(0, rows.getLong(1));
                        }
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private void assertDestinationError(Path file, String source, String diagnostic) throws Exception {
        Files.writeString(file, source);
        var result = cli("validate", file, null, "--check-destinations");
        assertEquals(1, result.code(), result.log());
        assertTrue(result.log().contains(diagnostic), result.log());
    }

    @Test
    void postgresRoundTripMatchesExpectedAndAppends() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                verifyRevenueDatabase(sql, schema);
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void loadsRepeatedAppendOverwriteAndEmptyOutputsWithoutReplacingTables() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var existing = List.of("history", "current_data", "empty_append", "empty_overwrite");
                for (String name : existing) {
                    sql.execute("CREATE TABLE " + schema + "." + name + " (load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
                            + " record_id bigint NOT NULL, origin text DEFAULT 'etl' NOT NULL,"
                            + " generated_id bigint GENERATED ALWAYS AS (record_id * 2) STORED)");
                }
                sql.execute("CREATE INDEX record_id_idx ON " + schema + ".current_data(record_id)");
                sql.execute("GRANT SELECT ON " + schema + ".current_data TO PUBLIC");
                Files.writeString(temp.resolve("loads.csv"), "id\n2\n3\n");
                var file = Files.writeString(temp.resolve("loads.etl"), """
                        PIPELINE LoadModes
                        SOURCE items FROM CSV "loads.csv" SCHEMA (id INTEGER)
                        TRANSFORM no_rows AS LIMIT items 0
                        OUTPUT items TO POSTGRESQL "%s.history" MODE APPEND MAP (id TO record_id)
                        OUTPUT items TO POSTGRESQL "%s.current_data" MAP (id TO record_id) MODE OVERWRITE
                        OUTPUT no_rows TO POSTGRESQL "%s.empty_append" MODE APPEND MAP (id TO record_id)
                        OUTPUT no_rows TO POSTGRESQL "%s.empty_overwrite" MODE OVERWRITE MAP (id TO record_id)
                        OUTPUT no_rows TO CSV "empty.csv"
                        """.formatted(schema, schema, schema, schema));
                String objectQuery = "SELECT c.oid::text || ':' || i.indexrelid::text || ':' || c.relacl::text "
                        + "FROM pg_class c JOIN pg_index i ON i.indrelid = c.oid "
                        + "WHERE c.oid = '" + schema + ".current_data'::regclass "
                        + "AND i.indexrelid = '" + schema + ".record_id_idx'::regclass";
                var identity = sqlString(sql, objectQuery);
                for (String backend : BACKENDS) {
                    for (String name : existing) {
                        sql.execute("TRUNCATE " + schema + "." + name + " RESTART IDENTITY");
                        sql.execute("INSERT INTO " + schema + "." + name + " (record_id, origin) VALUES (9, 'prior')");
                    }
                    assertSuccess(cli("run", file, backend));
                    assertSuccess(cli("run", file, backend));
                    assertDatabaseInts(sql, "SELECT record_id FROM " + schema + ".history ORDER BY record_id", 2, 2, 3, 3, 9);
                    assertDatabaseInts(sql, "SELECT record_id FROM " + schema + ".current_data ORDER BY record_id", 2, 3);
                    assertDatabaseInts(sql, "SELECT load_id FROM " + schema + ".current_data ORDER BY load_id", 4, 5);
                    assertDatabaseInts(sql, "SELECT generated_id FROM " + schema + ".current_data ORDER BY generated_id", 4, 6);
                    assertEquals("etl", sqlString(sql, "SELECT DISTINCT origin FROM " + schema + ".current_data"));
                    assertEquals(identity, sqlString(sql, objectQuery));
                    assertDatabaseInts(sql, "SELECT record_id FROM " + schema + ".empty_append", 9);
                    assertDatabaseInts(sql, "SELECT record_id FROM " + schema + ".empty_overwrite");
                    assertCsv(temp.resolve("empty.csv"), List.of("id"), List.of(), List.of());
                    assertNoLoadStages(sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void rollsBackDatabaseConstraintsForAppendAndOverwriteIncludingCommitFailure() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".records";
                sql.execute("CREATE TABLE " + schema + ".parents (id integer PRIMARY KEY)");
                sql.execute("INSERT INTO " + schema + ".parents VALUES (1)");
                sql.execute("CREATE TABLE " + target + " (id integer CONSTRAINT load_pk PRIMARY KEY, label text NOT NULL,"
                        + " parent integer CONSTRAINT load_fk REFERENCES " + schema + ".parents(id),"
                        + " amount integer CONSTRAINT load_amount CHECK (amount > 0),"
                        + " CONSTRAINT load_label UNIQUE(label) DEFERRABLE INITIALLY DEFERRED)");
                sql.execute("INSERT INTO " + target + " VALUES (9000, 'original', 1, 25)");
                sql.execute("CREATE FUNCTION " + schema + ".suppress_insert() RETURNS trigger LANGUAGE plpgsql "
                        + "AS $$ BEGIN IF NEW.label = 'ignored' THEN RETURN NULL; END IF; RETURN NEW; END $$");
                sql.execute("CREATE TRIGGER suppress_insert BEFORE INSERT ON " + target
                        + " FOR EACH ROW EXECUTE FUNCTION " + schema + ".suppress_insert()");
                record Invalid(String mode, String lastRow, String diagnostic) {}
                var scenarios = List.of(
                        new Invalid("APPEND", "9000,duplicate_id,1,1", "load_pk"),
                        new Invalid("OVERWRITE", "8000,item1,1,1", "load_label"),
                        new Invalid("OVERWRITE", "8000,invalid_parent,2,1", "load_fk"),
                        new Invalid("APPEND", "8000,invalid_amount,1,-1", "load_amount"),
                        new Invalid("APPEND", "8000,ignored,1,1", "520 inserts for 521 staged rows"),
                        new Invalid("OVERWRITE", "8000,,1,1", "NULL cannot be written to a NOT NULL column"));
                var initial = new StringBuilder("id,label,parent,amount\n");
                for (int id = 1; id <= 520; id++) initial.append(id).append(",item").append(id).append(",1,1\n");
                for (var scenario : scenarios) {
                    Files.writeString(temp.resolve("bad-load.csv"), initial + scenario.lastRow() + "\n");
                    var file = Files.writeString(temp.resolve("bad-load.etl"), """
                            PIPELINE FailedLoad
                            SOURCE items FROM CSV "bad-load.csv" SCHEMA (id INTEGER, label STRING, parent INTEGER, amount INTEGER)
                                ON ERROR %s
                            OUTPUT items TO POSTGRESQL "%s" MODE %s
                            """.formatted(scenario.mode().equals("APPEND") ? "SKIP" : "REJECT TO rejected", target, scenario.mode()));
                    for (String backend : BACKENDS) {
                        var result = cli("run", file, backend);
                        assertEquals(1, result.code(), result.log());
                        assertTrue(result.log().contains(target) && result.log().contains(scenario.mode())
                                && result.log().contains(scenario.diagnostic()), result.log());
                        var constraintState = switch (scenario.diagnostic()) {
                            case "load_pk", "load_label" -> "23505";
                            case "load_fk" -> "23503";
                            case "load_amount" -> "23514";
                            default -> null;
                        };
                        if (constraintState != null) {
                            assertTrue(result.log().contains("SQLSTATE " + constraintState), result.log());
                        }
                        assertEquals("9000,original,1,25", sqlString(sql, "SELECT concat_ws(',', id, label, parent, amount) FROM " + target));
                        assertNoLoadStages(sql);
                    }
                }
                sql.execute("CREATE FUNCTION " + schema + ".preserve_original() RETURNS trigger LANGUAGE plpgsql "
                        + "AS $$ BEGIN RETURN NULL; END $$");
                sql.execute("CREATE TRIGGER preserve_original BEFORE DELETE ON " + target
                        + " FOR EACH ROW EXECUTE FUNCTION " + schema + ".preserve_original()");
                Files.writeString(temp.resolve("bad-load.csv"), initial.toString());
                for (String backend : BACKENDS) {
                    var result = cli("run", temp.resolve("bad-load.etl"), backend);
                    assertEquals(1, result.code(), result.log());
                    assertTrue(result.log().contains("Destination rows remained after DELETE"), result.log());
                    assertEquals("9000,original,1,25", sqlString(sql, "SELECT concat_ws(',', id, label, parent, amount) FROM " + target));
                    assertNoLoadStages(sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void preservesExistingCsvAndPostgresOnUpstreamConversionValidationOrThresholdFailure() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".records";
                sql.execute("CREATE TABLE " + target + " (id integer PRIMARY KEY)");
                sql.execute("INSERT INTO " + target + " VALUES (999)");
                var csv = temp.resolve("existing.csv");
                var original = "id\n\"999\"\n";
                Files.writeString(csv, original);
                Files.writeString(temp.resolve("input.csv"), "text\n4\n6\ninvalid\n");
                var policies = Map.of(
                        "Invalid text for INTEGER", "TRANSFORM checked AS SELECT raw COLUMNS CAST(text AS INTEGER) AS id",
                        "CHECK evaluated to FALSE", "TRANSFORM checked AS VALIDATE raw RULE valid CHECK text <> \"invalid\"",
                        "exceeded MAX ERRORS 0", "TRANSFORM checked AS VALIDATE raw RULE valid CHECK text <> \"invalid\""
                                + " ON ERROR REJECT TO rejected MAX ERRORS 0");
                for (var scenario : policies.entrySet()) {
                    var projection = scenario.getValue().contains(" VALIDATE ")
                            ? "TRANSFORM records AS SELECT checked COLUMNS CAST(text AS INTEGER) AS id"
                            : "TRANSFORM records AS SELECT checked COLUMNS id";
                    var file = Files.writeString(temp.resolve("upstream.etl"), """
                            PIPELINE UpstreamFailure
                            SOURCE raw FROM CSV "input.csv" SCHEMA (text STRING)
                            %s
                            %s
                            OUTPUT records TO CSV "existing.csv"
                            OUTPUT records TO POSTGRESQL "%s" MODE OVERWRITE
                            """.formatted(scenario.getValue(), projection, target));
                    for (String backend : BACKENDS) {
                        var result = cli("run", file, backend);
                        assertEquals(1, result.code(), result.log());
                        assertTrue(result.log().contains(scenario.getKey()), result.log());
                        assertDatabaseInts(sql, "SELECT id FROM " + target, 999);
                        assertEquals(original, Files.readString(csv));
                        assertNoLoadStages(sql);
                        try (var paths = Files.list(temp)) {
                            assertFalse(paths.anyMatch(path -> path.getFileName().toString().startsWith(".etl-")));
                        }
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void serializesConcurrentOverwritePublicationsAcrossBackends() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".records";
                sql.execute("CREATE TABLE " + target + " (id integer PRIMARY KEY)");
                sql.execute("INSERT INTO " + target + " VALUES (99)");
                // Hold the first final insert in its transaction until a second loader is waiting for it.
                sql.execute("CREATE FUNCTION " + schema + ".delay_insert() RETURNS trigger LANGUAGE plpgsql "
                        + "AS $$ BEGIN PERFORM pg_advisory_xact_lock(71352, 1); RETURN NULL; END $$");
                sql.execute("CREATE TRIGGER delay_insert BEFORE INSERT ON " + target
                        + " FOR EACH STATEMENT EXECUTE FUNCTION " + schema + ".delay_insert()");
                var program = """
                        PIPELINE ConcurrentLoad
                        SOURCE items FROM CSV "%s.csv" SCHEMA (id INTEGER)
                        OUTPUT items TO POSTGRESQL "%s" MODE OVERWRITE
                        """;
                Files.writeString(temp.resolve("hop.csv"), "id\n1\n2\n");
                Files.writeString(temp.resolve("spark.csv"), "id\n8\n9\n");
                var hop = Files.writeString(temp.resolve("hop.etl"), program.formatted("hop", target));
                var spark = Files.writeString(temp.resolve("spark.etl"), program.formatted("spark", target));
                try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
                    sql.execute("SELECT pg_advisory_lock(71352, 1)");
                    var first = executor.submit(() -> cli("run", hop, "hop"));
                    var second = executor.submit(() -> cli("run", spark, "spark"));
                    try {
                        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                        int waiting;
                        do {
                            waiting = Integer.parseInt(sqlString(sql, """
                                    SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'
                                        AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                                    """));
                            if (waiting >= 2 || first.isDone() || second.isDone()) break;
                            Thread.sleep(100);
                        } while (System.nanoTime() < deadline);
                        assertTrue(waiting >= 2, "Both publications must contend while one holds the target lock.");
                    } finally {
                        sql.execute("SELECT pg_advisory_unlock(71352, 1)");
                    }
                    assertSuccess(first.get());
                    assertSuccess(second.get());
                }
                assertTrue(List.of("1,2", "8,9").contains(
                        sqlString(sql, "SELECT string_agg(id::text, ',' ORDER BY id) FROM " + target)));
                assertNoLoadStages(sql);
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void upsertsMappedCompositeKeysAndHandlesEmptyAndKeyOnlyOutputs() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".sales";
                var ids = schema + ".ids";
                sql.execute("CREATE TABLE " + target + " (customer_id bigint, product_id integer, total numeric(8,2),"
                        + " load_id bigint GENERATED ALWAYS AS IDENTITY, note text DEFAULT 'new',"
                        + " doubled numeric GENERATED ALWAYS AS (total * 2) STORED, PRIMARY KEY (customer_id, product_id))");
                sql.execute("CREATE TABLE " + ids + " (id integer NOT NULL, note text DEFAULT 'new')");
                sql.execute("CREATE UNIQUE INDEX ids_with_payload ON " + ids + " (id) INCLUDE (note)");
                Files.writeString(temp.resolve("sales.csv"), "customer,product,amount\n1,8,7.25\n2,9,13.50\n");
                var file = Files.writeString(temp.resolve("upsert.etl"), """
                        PIPELINE MappedUpsert
                        SOURCE sales FROM CSV "sales.csv" SCHEMA (customer INTEGER, product INTEGER, amount DECIMAL(8,2))
                        TRANSFORM keys AS SELECT sales COLUMNS customer AS id
                        OUTPUT sales TO POSTGRESQL "%s" MODE UPSERT KEY (product_id, customer_id)
                            MAP (customer TO customer_id, product TO product_id, amount TO total)
                        OUTPUT keys TO POSTGRESQL "%s" MODE UPSERT KEY (id)
                        """.formatted(target, ids));
                var empty = Files.writeString(temp.resolve("empty.etl"), """
                        PIPELINE EmptyUpsert
                        SOURCE sales FROM CSV "sales.csv" SCHEMA (customer INTEGER, product INTEGER, amount DECIMAL(8,2))
                        TRANSFORM no_rows AS LIMIT sales 0
                        OUTPUT no_rows TO POSTGRESQL "%s" MODE UPSERT KEY (customer_id, product_id)
                            MAP (customer TO customer_id, product TO product_id, amount TO total)
                        """.formatted(target));
                assertSuccess(cli("compile", file, "hop"));
                assertTrue(Files.readString(temp.resolve("artifacts/MappedUpsert.hpl")).contains("customer_id"));
                for (String backend : BACKENDS) {
                    sql.execute("TRUNCATE " + target + ", " + ids + " RESTART IDENTITY");
                    sql.execute("INSERT INTO " + target + " (customer_id, product_id, total, note) "
                            + "VALUES (1, 8, 1, 'keep'), (99, 9, 3, 'untouched')");
                    sql.execute("INSERT INTO " + ids + " VALUES (1, 'keep')");
                    assertSuccess(cli("run", file, backend));
                    assertSuccess(cli("run", file, backend));
                    assertSuccess(cli("run", empty, backend));
                    assertEquals("1:8:7.25:keep:1:14.50,2:9:13.50:new:true:27.00,99:9:3.00:untouched:2:6.00",
                            sqlString(sql, "SELECT string_agg(concat_ws(':', customer_id, product_id, total, note, "
                                    + "CASE WHEN customer_id = 2 THEN (load_id > 2)::text ELSE load_id::text END, doubled),"
                                    + " ',' ORDER BY customer_id) FROM " + target));
                    assertEquals("1:keep,2:new", sqlString(sql, "SELECT string_agg(id || ':' || note, ',' ORDER BY id) FROM " + ids));
                    assertNoLoadStages(sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void rejectsUnsupportedUpsertArbitersDuringDestinationValidation() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var definitions = List.of(
                        "CREATE UNIQUE INDEX wrong_key ON %s(value)",
                        "CREATE UNIQUE INDEX partial_key ON %s(id) WHERE id <> ''",
                        "CREATE UNIQUE INDEX expression_key ON %s(lower(id))",
                        "ALTER TABLE %s ADD UNIQUE (id) DEFERRABLE",
                        "CREATE UNIQUE INDEX custom_key ON %s(id text_pattern_ops)");
                for (int i = 0; i < definitions.size(); i++) {
                    String target = schema + ".invalid" + i;
                    sql.execute("CREATE TABLE " + target + " (id text, value integer)");
                    sql.execute(definitions.get(i).formatted(target));
                    var file = Files.writeString(temp.resolve("invalid-arbiter.etl"), """
                            PIPELINE InvalidArbiter
                            SOURCE values_in FROM CSV "unused.csv" SCHEMA (id STRING, value INTEGER)
                            OUTPUT values_in TO POSTGRESQL "%s" MODE UPSERT KEY (id)
                            """.formatted(target));
                    var result = cli("validate", file, null, "--check-destinations");
                    assertEquals(1, result.code(), result.log());
                    assertTrue(result.log().contains(target) && result.log().contains("UPSERT KEY [id]")
                            && result.log().contains(i < 3 ? "full unique index" : "immediate B-tree uniqueness"), result.log());
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void rollsBackUpsertForNullDuplicateConstraintAndThresholdFailures() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".items";
                sql.execute("CREATE TABLE " + target + " (id char(4) UNIQUE, amount integer CONSTRAINT positive_amount CHECK (amount > 0))");
                sql.execute("INSERT INTO " + target + " VALUES ('a', 100), ('old', 90)");
                var scenarios = Map.of(
                        "NULL incoming UPSERT key", "a,1\nb,2\n,5\n",
                        "Duplicate incoming UPSERT keys", "a,1\nb,2\n\"b \",5\n",
                        "positive_amount", "a,1\nb,2\nc,-5\n",
                        "exceeded MAX ERRORS", "a,1\nb,2\nc,invalid\n");
                for (var scenario : scenarios.entrySet()) {
                    Files.writeString(temp.resolve("bad-upsert.csv"), "id,amount\n" + scenario.getValue());
                    var file = Files.writeString(temp.resolve("bad-upsert.etl"), """
                            PIPELINE BadUpsert
                            SOURCE records FROM CSV "bad-upsert.csv" SCHEMA (id STRING, amount INTEGER)
                                ON ERROR REJECT TO rejected MAX ERRORS 0
                            OUTPUT records TO POSTGRESQL "%s" MODE UPSERT KEY (id)
                            """.formatted(target));
                    for (String backend : BACKENDS) {
                        var result = cli("run", file, backend);
                        assertEquals(1, result.code(), result.log());
                        assertTrue(result.log().contains(scenario.getKey()), result.log());
                        assertEquals("a:100,old:90", sqlString(sql,
                                "SELECT string_agg(rtrim(id) || ':' || amount, ',' ORDER BY id) FROM " + target));
                        assertNoLoadStages(sql);
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void createsDestinationsAndPreservesTypesMappingsAndKeys() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                Files.writeString(temp.resolve("typed.csv"), """
                        id,code,note,total,flag,day,stamp,wide
                        1,A,test,12.340,true,2024-02-29,2024-02-29T12:30:45.123456,9000000000
                        """);
                var file = Files.writeString(temp.resolve("create.etl"), """
                        PIPELINE CreateDestinations
                        SOURCE items FROM CSV "typed.csv" SCHEMA (id INTEGER, code STRING(8), note STRING,
                            total DECIMAL(12,3), flag BOOLEAN, day DATE, stamp TIMESTAMP, wide LONG)
                        TRANSFORM no_rows AS LIMIT items 0
                        OUTPUT items TO POSTGRESQL "%s.history" MAP (id TO record_id, code TO Tag, note TO note, total TO total,
                            flag TO flag, day TO day, stamp TO stamp, wide TO wide) CREATE IF NOT EXISTS
                        OUTPUT no_rows TO POSTGRESQL "%s.empty_overwrite" MODE OVERWRITE CREATE IF NOT EXISTS
                        OUTPUT items TO POSTGRESQL "%s.current_data" MODE UPSERT KEY (id, code) CREATE IF NOT EXISTS
                        OUTPUT no_rows TO POSTGRESQL "%s.empty_upsert" MODE UPSERT KEY (id) CREATE IF NOT EXISTS
                        """.formatted(schema, schema, schema, schema));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("validate", file, null, "--check-destinations"));
                    assertEquals("0", sqlString(sql, "SELECT count(*) FROM pg_tables WHERE schemaname = '" + schema + "'"));
                    assertSuccess(cli("run", file, backend));
                    var history = schema + ".history";
                    var current = schema + ".current_data";
                    assertEquals("record_id:integer,Tag:character varying(8),note:text,total:numeric(12,3),flag:boolean,"
                                    + "day:date,stamp:timestamp(6) without time zone,wide:bigint",
                            sqlString(sql, "SELECT string_agg(attname || ':' || format_type(atttypid, atttypmod), ',' ORDER BY attnum)"
                                    + " FROM pg_attribute WHERE attrelid = '" + history + "'::regclass AND attnum > 0"));
                    assertEquals("1|A|test|12.340|true|2024-02-29|2024-02-29 12:30:45.123456|9000000000",
                            sqlString(sql, "SELECT concat_ws('|', record_id, \"Tag\", note, total, flag::text, day, stamp, wide) FROM " + history));
                    assertEquals("PRIMARY KEY (id, code)", sqlString(sql, "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                            + " WHERE conrelid = '" + current + "'::regclass AND contype = 'p'"));
                    assertEquals("PRIMARY KEY (id)", sqlString(sql, "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                            + " WHERE conrelid = '" + schema + ".empty_upsert'::regclass AND contype = 'p'"));
                    assertEquals("0", sqlString(sql, "SELECT count(*) FROM " + schema + ".empty_overwrite"));
                    assertEquals("0", sqlString(sql, "SELECT count(*) FROM " + schema + ".empty_upsert"));
                    sql.execute("CREATE INDEX retained_tag ON " + history + " (\"Tag\")");
                    var indexOid = sqlString(sql, "SELECT '" + schema + ".retained_tag'::regclass::oid::text");
                    assertSuccess(cli("run", file, backend));
                    assertEquals("2", sqlString(sql, "SELECT count(*) FROM " + history));
                    assertEquals("1", sqlString(sql, "SELECT count(*) FROM " + current));
                    assertEquals(indexOid, sqlString(sql, "SELECT '" + schema + ".retained_tag'::regclass::oid::text"));
                    assertNoLoadStages(sql);
                    sql.execute("DROP TABLE " + history + ", " + current + ", " + schema + ".empty_overwrite, " + schema + ".empty_upsert");
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void validatesExistingAndProposedDestinationsWithoutCreatingTables() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".existing";
                sql.execute("CREATE TABLE " + target + " (id integer PRIMARY KEY, needs_value text NOT NULL,"
                        + " always_id bigint GENERATED ALWAYS AS IDENTITY, manual_id integer GENERATED BY DEFAULT AS IDENTITY,"
                        + " doubled int GENERATED ALWAYS AS (id * 2) STORED, note text NOT NULL DEFAULT 'ok')");
                var source = "PIPELINE CheckCreate\nSOURCE input FROM CSV \"unused.csv\" SCHEMA (id INTEGER, val STRING)\n";
                var check = temp.resolve("validate-create.etl");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + schema + ".absent\"\n", "does not exist");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + schema
                        + "_missing.absent\" CREATE IF NOT EXISTS\n", "Destination schema");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + target
                        + "\" MAP (id TO id) CREATE IF NOT EXISTS\n", "NOT NULL and has no default");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + target
                        + "\" MAP (id TO always_id) CREATE IF NOT EXISTS\n", "GENERATED ALWAYS identity column");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + target
                        + "\" MAP (id TO doubled) CREATE IF NOT EXISTS\n", "generated expression column");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + target
                        + "\" MAP (val TO id) CREATE IF NOT EXISTS\n", "Use an explicit CAST");
                var nameLimit = Integer.parseInt(sqlString(sql, "SHOW max_identifier_length"));
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + schema
                        + ".absent\" MAP (id TO " + "x".repeat(nameLimit + 1) + ") CREATE IF NOT EXISTS\n",
                        "exceeds " + nameLimit + " bytes");
                assertDestinationError(check, source + "OUTPUT input TO POSTGRESQL \"" + schema
                        + ".absent\" MAP (id TO ctid) CREATE IF NOT EXISTS\n", "reserved for PostgreSQL system use");
                assertSuccess(cli("validate", Files.writeString(check, source + "OUTPUT input TO POSTGRESQL \""
                        + target + "\" MAP (id TO id, id TO manual_id, val TO needs_value) CREATE IF NOT EXISTS\n"), null,
                        "--check-destinations"));
                assertEquals("existing", sqlString(sql, "SELECT tablename FROM pg_tables WHERE schemaname = '" + schema + "'"));
                assertEquals("0", sqlString(sql, "SELECT count(*) FROM " + target));
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void rollsBackCreationOnTargetWriteAndUpstreamFailures() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var random = new byte[6000];
                new java.util.Random(162).nextBytes(random);
                var oversizedKey = java.util.Base64.getEncoder().encodeToString(random);
                Files.writeString(temp.resolve("bad.csv"), "id\n1\nbad\n");
                Files.writeString(temp.resolve("load.csv"), "id\nok\n" + oversizedKey + "\n");
                String target = schema + ".new_table";
                var programs = Map.of(
                        "SQLSTATE 54000", """
                            SOURCE items FROM CSV "load.csv" SCHEMA (id STRING)
                            OUTPUT items TO POSTGRESQL "%s" MODE UPSERT KEY (id) CREATE IF NOT EXISTS
                            """,
                        "Invalid text for INTEGER", """
                            SOURCE raw FROM CSV "bad.csv" SCHEMA (id STRING)
                            TRANSFORM items AS SELECT raw COLUMNS CAST(id AS INTEGER) AS id
                            OUTPUT items TO POSTGRESQL "%s" CREATE IF NOT EXISTS
                            """,
                        "CHECK evaluated to FALSE", """
                            SOURCE raw FROM CSV "bad.csv" SCHEMA (id STRING)
                            TRANSFORM items AS VALIDATE raw RULE valid CHECK id <> "bad"
                            OUTPUT items TO POSTGRESQL "%s" CREATE IF NOT EXISTS
                            """,
                        "exceeded MAX ERRORS", """
                            SOURCE items FROM CSV "bad.csv" SCHEMA (id INTEGER) ON ERROR SKIP MAX ERRORS 0
                            OUTPUT items TO POSTGRESQL "%s" CREATE IF NOT EXISTS
                            """);
                for (var program : programs.entrySet()) {
                    var file = Files.writeString(temp.resolve("create-fail.etl"), "PIPELINE CreateFailure\n"
                            + program.getValue().formatted(target));
                    for (String backend : BACKENDS) {
                        var result = cli("run", file, backend);
                        assertEquals(1, result.code(), result.log());
                        assertTrue(result.log().contains(program.getKey()), result.log());
                        assertNull(sqlString(sql, "SELECT to_regclass('" + target + "')::text"));
                        assertNoLoadStages(sql);
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void serializesConcurrentCreationAndLoadsForTheSameMissingTable() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var target = schema + ".created_once";
                var program = """
                        PIPELINE ConcurrentCreate
                        SOURCE items FROM CSV "%s.csv" SCHEMA (id INTEGER, code STRING(8))
                        OUTPUT items TO POSTGRESQL "%s" MODE UPSERT KEY (code) CREATE IF NOT EXISTS
                        """;
                Files.writeString(temp.resolve("hop.csv"), "id,code\n1,a\n");
                Files.writeString(temp.resolve("spark.csv"), "id,code\n2,b\n");
                var hop = Files.writeString(temp.resolve("hop-create.etl"), program.formatted("hop", target));
                var spark = Files.writeString(temp.resolve("spark-create.etl"), program.formatted("spark", target));
                try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
                    sql.execute("SELECT pg_advisory_lock(hashtextextended('etldsl:" + target + "', 0))");
                    var first = executor.submit(() -> cli("run", hop, "hop"));
                    var second = executor.submit(() -> cli("run", spark, "spark"));
                    try {
                        assertTrue(waitForAdvisoryContention(sql, first, second));
                        assertNull(sqlString(sql, "SELECT to_regclass('" + target + "')::text"));
                    } finally {
                        sql.execute("SELECT pg_advisory_unlock(hashtextextended('etldsl:" + target + "', 0))");
                    }
                    assertSuccess(first.get());
                    assertSuccess(second.get());
                }
                assertDatabaseInts(sql, "SELECT id FROM " + target + " ORDER BY id", 1, 2);
                assertNoLoadStages(sql);
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private boolean waitForAdvisoryContention(java.sql.Statement sql, java.util.concurrent.Future<?> first,
                                              java.util.concurrent.Future<?> second) throws Exception {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        do {
            var waiting = Integer.parseInt(sqlString(sql, """
                    SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'
                      AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                    """));
            if (waiting >= 2) return true;
            if (first.isDone() || second.isDone()) return false;
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        return false;
    }

    private String sqlString(java.sql.Statement sql, String query) throws Exception {
        try (var result = sql.executeQuery(query)) {
            assertTrue(result.next(), query);
            String value = result.getString(1);
            assertFalse(result.next(), query);
            return value;
        }
    }

    @Test
    void loadsConfiguredPostgresBatchesInAllModes() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                Files.writeString(temp.resolve("batch.csv"), "id\n1\n2\n3\n4\n5\n");
                var file = Files.writeString(temp.resolve("batch.etl"), """
                        PIPELINE LoadBatches
                        SOURCE items FROM CSV "batch.csv" SCHEMA (id INTEGER)
                        TRANSFORM no_rows AS LIMIT items 0
                        OUTPUT items TO POSTGRESQL "%1$s.default_size" CREATE IF NOT EXISTS
                        OUTPUT items TO POSTGRESQL "%1$s.appended" MODE APPEND CREATE IF NOT EXISTS BATCH SIZE 1
                        OUTPUT items TO POSTGRESQL "%1$s.replaced" MODE OVERWRITE
                            MAP (id TO mapped_id) BATCH SIZE 2
                        OUTPUT items TO POSTGRESQL "%1$s.upserted" MODE UPSERT KEY (id)
                            CREATE IF NOT EXISTS BATCH SIZE 10000
                        OUTPUT no_rows TO POSTGRESQL "%1$s.empty" CREATE IF NOT EXISTS BATCH SIZE 2
                        """.formatted(schema));
                sql.execute("CREATE TABLE " + schema + ".replaced (mapped_id bigint NOT NULL)");
                for (String backend : BACKENDS) {
                    sql.execute("INSERT INTO " + schema + ".replaced VALUES (99)");
                    assertSuccess(cli("run", file, backend));
                    for (String table : List.of("default_size", "appended", "upserted")) {
                        assertDatabaseInts(sql, "SELECT id FROM " + schema + "." + table + " ORDER BY id", 1, 2, 3, 4, 5);
                    }
                    assertDatabaseInts(sql, "SELECT mapped_id FROM " + schema + ".replaced ORDER BY mapped_id", 1, 2, 3, 4, 5);
                    assertDatabaseInts(sql, "SELECT id FROM " + schema + ".empty");
                    assertNoLoadStages(sql);
                    sql.execute("DROP TABLE " + schema + ".default_size, " + schema + ".appended, "
                            + schema + ".upserted, " + schema + ".empty");
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void rollsBackConfiguredBatchesOnDestinationConstraintFailure() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                String target = schema + ".destination";
                sql.execute("CREATE TABLE " + target + " (id integer CONSTRAINT excludes_five CHECK (id <> 5))");
                sql.execute("INSERT INTO " + target + " VALUES (99)");
                Files.writeString(temp.resolve("batch-failure.csv"), "id\n1\n2\n3\n4\n5\n");
                var file = Files.writeString(temp.resolve("batch-failure.etl"), """
                        PIPELINE LoadBatchFailure
                        SOURCE items FROM CSV "batch-failure.csv" SCHEMA (id INTEGER) ON ERROR SKIP
                        OUTPUT items TO POSTGRESQL "%s" MODE OVERWRITE BATCH SIZE 2
                        """.formatted(target));
                // Both full batches and the partial batch reach staging before the target CHECK runs.
                for (String backend : BACKENDS) {
                    var result = cli("run", file, backend);
                    assertEquals(1, result.code(), result.log());
                    assertTrue(result.log().contains("excludes_five"), result.log());
                    assertTrue(result.log().contains("SQLSTATE 23514"), result.log());
                    assertDatabaseInts(sql, "SELECT id FROM " + target, 99);
                    assertNoLoadStages(sql);
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private void assertDatabaseInts(java.sql.Statement sql, String query, Integer... expected) throws Exception {
        try (var result = sql.executeQuery(query)) {
            var actual = new ArrayList<Integer>();
            while (result.next()) actual.add(result.getInt(1));
            assertEquals(List.of(expected), actual, query);
        }
    }

    private void assertNoLoadStages(java.sql.Statement sql) throws Exception {
        assertEquals("0", sqlString(sql, """
                SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'etl_load_rows' AND relpersistence = 't'
                """));
    }

    @Test
    void preservesEmptyAndNullPostgresValuesAndNotNullAcceptsEmptyText() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                sql.execute("CREATE TABLE " + schema + ".source_values (id integer, value varchar(8))");
                sql.execute("INSERT INTO " + schema + ".source_values VALUES (1, ''), (2, NULL)");
                sql.execute("CREATE TABLE " + schema + ".target_values (id integer, value varchar(8) NOT NULL)");
                var file = Files.writeString(temp.resolve("pg-empty.etl"), """
                        PIPELINE PgEmpty
                        SOURCE items FROM POSTGRESQL "%s.source_values" SCHEMA INFER
                        TRANSFORM known AS FILTER items WHERE value IS NOT NULL
                        OUTPUT items TO CSV "pg-empty.csv"
                        OUTPUT known TO POSTGRESQL "%s.target_values"
                        """.formatted(schema, schema));
                for (String backend : BACKENDS) {
                    sql.execute("TRUNCATE " + schema + ".target_values");
                    assertSuccess(cli("run", file, backend));
                    assertCsv(temp.resolve("pg-empty.csv"), List.of("id", "value"), List.of(),
                            List.of(row("1", ""), row("2", null)));
                    try (var inserted = sql.executeQuery("SELECT id, value FROM " + schema + ".target_values")) {
                        assertTrue(inserted.next());
                        assertEquals(1, inserted.getInt(1));
                        assertEquals("", inserted.getString(2));
                        assertFalse(inserted.next());
                    }
                }
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    @Test
    void postgresPreservesBatchOneTypesAndRejectsNarrowDestinations() throws Exception {
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        String tiny = "0." + "0".repeat(33) + "1";
        try (var connection = postgresConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                var columns = " (id bigint, tag varchar(8), posted date, recorded timestamp(6), amount ";
                sql.execute("CREATE TABLE " + schema + ".source_data" + columns + "numeric)");
                sql.execute("CREATE TABLE " + schema + ".result_data" + columns + "numeric(38,34))");
                sql.execute("INSERT INTO " + schema + ".source_data VALUES "
                        + "(1, 'Café😊', DATE '0001-01-01', TIMESTAMP '2024-03-31 02:30:00.123456', " + tiny + "), "
                        + "(2, NULL, NULL, NULL, NULL)");
                var copy = Files.writeString(temp.resolve("pg-types.etl"), """
                        PIPELINE PgTypes
                        SOURCE input FROM POSTGRESQL "%s.source_data"
                          SCHEMA (id LONG, tag STRING(8), posted DATE, recorded TIMESTAMP, amount DECIMAL(38,34))
                        OUTPUT input TO POSTGRESQL "%s.result_data"
                        """.formatted(schema, schema));
                for (String backend : BACKENDS) {
                    assertSuccess(cli("run", copy, backend));
                    try (var rows = sql.executeQuery("SELECT * FROM " + schema + ".result_data ORDER BY id")) {
                        assertTrue(rows.next());
                        assertEquals("Café😊", rows.getString("tag"));
                        assertEquals(java.time.LocalDate.of(1, 1, 1), rows.getObject("posted", java.time.LocalDate.class));
                        assertEquals(java.time.LocalDateTime.parse("2024-03-31T02:30:00.123456"),
                                rows.getObject("recorded", java.time.LocalDateTime.class));
                        assertEquals(new BigDecimal(tiny), rows.getBigDecimal("amount"));
                        assertTrue(rows.next());
                        assertNull(rows.getString("tag"));
                        assertNull(rows.getObject("posted"));
                        assertNull(rows.getObject("recorded"));
                        assertNull(rows.getBigDecimal("amount"));
                        assertFalse(rows.next());
                    }
                    sql.execute("TRUNCATE " + schema + ".result_data");
                }

                verifyNarrowDestination(sql, schema, "numeric(10,2)", "DECIMAL(20,4)", "1.2345", "precision loss");
                verifyNarrowDestination(sql, schema, "varchar(2)", "STRING", "AB ", "string truncation");
                verifyNarrowDestination(sql, schema, "timestamp(3)", "TIMESTAMP", "2024-03-31T02:30:00.123456", "precision loss");
                verifyNarrowDestination(sql, schema, "timestamp with time zone", "TIMESTAMP",
                        "2024-03-31T02:30:00", "must match TIMESTAMP");
                verifyFormattedDatabaseInput(sql, schema);
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private void verifyFormattedDatabaseInput(java.sql.Statement sql, String schema) throws Exception {
        String table = schema + ".localized";
        sql.execute("CREATE TABLE " + table + " (posted date, booked timestamp(6), total numeric(18,2))");
        Files.writeString(temp.resolve("pg-localized.csv"), """
                posted,booked,total_text
                29/02/2024,29.02.2024 12:00:00.123,"1.234,56"
                """);
        var file = Files.writeString(temp.resolve("pg-localized.etl"), """
                PIPELINE PgLocalized
                SOURCE input FROM CSV "pg-localized.csv"
                  SCHEMA (posted DATE FORMAT "dd/MM/yyyy", booked TIMESTAMP FORMAT "dd.MM.yyyy HH:mm:ss.SSS",
                          total_text STRING)
                TRANSFORM result AS SELECT input COLUMNS posted, booked, CAST(total_text AS DECIMAL(18,2) FORMAT "de-DE") AS total
                OUTPUT result TO POSTGRESQL "%s"
                """.formatted(table));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            try (var rows = sql.executeQuery("SELECT * FROM " + table)) {
                assertTrue(rows.next());
                assertEquals(java.time.LocalDate.of(2024, 2, 29), rows.getObject("posted", java.time.LocalDate.class));
                assertEquals(java.time.LocalDateTime.parse("2024-02-29T12:00:00.123"),
                        rows.getObject("booked", java.time.LocalDateTime.class));
                assertEquals(new BigDecimal("1234.56"), rows.getBigDecimal("total"));
                assertFalse(rows.next());
            }
            sql.execute("TRUNCATE " + table);
        }
    }

    private void verifyNarrowDestination(java.sql.Statement sql, String schema, String sqlType, String dslType,
                                         String value, String diagnostic) throws Exception {
        String table = schema + ".limited";
        sql.execute("CREATE TABLE " + table + " (value " + sqlType + ")");
        try {
            Files.writeString(temp.resolve("pg-value.csv"), "value\n" + value + "\n");
            var file = Files.writeString(temp.resolve("pg-bounds.etl"), """
                    PIPELINE PgBounds
                    SOURCE input FROM CSV "pg-value.csv" SCHEMA (value %s)
                    OUTPUT input TO POSTGRESQL "%s"
                    """.formatted(dslType, table));
            for (String backend : BACKENDS) {
                var run = cli("run", file, backend);
                assertEquals(1, run.code(), run.log());
                assertTrue(run.log().contains(diagnostic), run.log());
                try (var rows = sql.executeQuery("SELECT count(*) FROM " + table)) {
                    assertTrue(rows.next());
                    assertEquals(0, rows.getLong(1));
                }
            }
        } finally {
            sql.execute("DROP TABLE " + table);
        }
    }

    private Connection postgresConnection() throws Exception {
        return postgresConnection(System.getenv().getOrDefault("ETL_PG_DATABASE", "etl"));
    }

    private Connection postgresConnection(String database) throws Exception {
        assumeTrue("1".equals(System.getenv("ETL_VERIFY_PG")), "Set ETL_VERIFY_PG=1 for local PostgreSQL integration.");
        var environment = System.getenv();
        String host = environment.getOrDefault("ETL_PG_HOST", "127.0.0.1");
        String port = environment.getOrDefault("ETL_PG_PORT", "5433");
        var properties = new Properties();
        properties.setProperty("user", environment.getOrDefault("ETL_PG_USER", "etl"));
        properties.setProperty("password", environment.getOrDefault("ETL_PG_PASSWORD", ""));
        var url = "jdbc:postgresql://" + host + ":" + port + "/" + database;
        return DriverManager.getConnection(url, properties);
    }

    private void verifyRevenueDatabase(java.sql.Statement sql, String schema) throws Exception {
        for (String table : List.of("sales_report", "sales_report_copy")) {
            sql.execute("CREATE TABLE " + schema + "." + table
                    + " (country text, total_revenue numeric(28, 8), total_orders bigint)");
        }
        var revenue = example("revenue-postgres.etl");
        Files.writeString(revenue, Files.readString(revenue).replace("\"sales_report\"", "\"" + schema + ".sales_report\""));
        var copy = Files.writeString(revenue.resolveSibling("copy.etl"),
                Files.readString(ROOT.resolve("examples/postgres-roundtrip.etl"))
                        .replace("\"sales_report\"", "\"" + schema + ".sales_report\"")
                        .replace("\"sales_report_copy\"", "\"" + schema + ".sales_report_copy\""));
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", revenue, backend));
            assertDatabase(sql, schema + ".sales_report", 1);
            assertSuccess(cli("run", copy, backend));
            assertDatabase(sql, schema + ".sales_report_copy", 1);
            assertSuccess(cli("run", revenue, backend));
            assertDatabase(sql, schema + ".sales_report", 2);
            sql.execute("TRUNCATE " + schema + ".sales_report, " + schema + ".sales_report_copy");
        }
    }

    private void assertDatabase(java.sql.Statement sql, String table, int copies) throws Exception {
        try (var rows = sql.executeQuery("SELECT * FROM " + table)) {
            var meta = rows.getMetaData();
            assertEquals(3, meta.getColumnCount());
            assertEquals(REVENUE_HEADER, List.of(meta.getColumnLabel(1), meta.getColumnLabel(2), meta.getColumnLabel(3)));
            assertEquals(java.sql.Types.VARCHAR, meta.getColumnType(1));
            assertEquals(java.sql.Types.NUMERIC, meta.getColumnType(2));
            assertEquals(java.sql.Types.BIGINT, meta.getColumnType(3));
            var actual = new ArrayList<List<String>>();
            while (rows.next()) actual.add(List.of(rows.getString(1), decimal(rows.getBigDecimal(2).toString()),
                    Long.toString(rows.getLong(3))));
            var expected = new ArrayList<List<String>>();
            for (int i = 0; i < copies; i++) expected.addAll(REVENUE_ROWS);
            assertEquals(multiset(expected), multiset(actual));
        }
    }

    private Path example(String name) throws Exception {
        var datasets = Files.createDirectories(temp.resolve("datasets"));
        for (String source : List.of("customers.csv", "orders.csv")) {
            Files.copy(ROOT.resolve("datasets").resolve(source), datasets.resolve(source));
        }
        var examples = Files.createDirectories(temp.resolve("examples"));
        return Files.copy(ROOT.resolve("examples").resolve(name), examples.resolve(name));
    }

    private record Result(int code, String log) {}

    private Result cli(String operation, Path source, String backend, String... options) throws Exception {
        return cli(Map.of(), operation, source, backend, options);
    }

    private Result cli(Map<String, String> environment, String operation, Path source, String backend, String... options)
            throws Exception {
        var args = new ArrayList<String>();
        args.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        args.add("-Duser.timezone=Europe/Berlin");
        args.add("-Dstdout.encoding=UTF-8");
        args.add("-Dstderr.encoding=UTF-8");
        var classpath = new ArrayList<String>();
        for (String module : List.of("cli", "backend-api", "compiler-core")) classpath.add(jar(module));
        classpath.add(runtime("cli"));
        if (backend != null) {
            classpath.add(jar("backend-" + backend));
            classpath.add(runtime("backend-" + backend));
            if (backend.equals("hop")) {
                args.addAll(List.of("-Duser.language=en", "-Duser.country=US"));
            } else {
                args.add("@" + ROOT.resolve("config/spark-jvm.options"));
            }
        }
        args.addAll(List.of("-cp", String.join(File.pathSeparator, classpath), "com.etldsl.cli.Etl",
                operation, source.toString()));
        if (backend != null) {
            args.addAll(List.of("--backend", backend));
            if (operation.equals("compile") || operation.equals("run")) {
                args.addAll(List.of("--artifacts", temp.resolve("artifacts").toString()));
            }
        }
        args.addAll(List.of(options));
        var log = Files.createTempFile(temp, "cli-", ".log");
        var child = new ProcessBuilder(args).directory(temp.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        child.environment().putAll(environment);
        var process = child.start();
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("CLI timed out: " + new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
        }
        // Native runtime messages can still use the host encoding. Preserve the exit
        // status and diagnostics even if such a message contains a malformed byte.
        return new Result(process.exitValue(), new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
    }

    private String jar(String module) {
        return ROOT.resolve(module).resolve("target").resolve(module + "-" + VERSION + ".jar").toString();
    }

    private String runtime(String module) {
        return ROOT.resolve(module).resolve("target/runtime") + File.separator + "*";
    }

    private void assertSuccess(Result result) {
        assertEquals(0, result.code(), result.log());
    }

    private void assertCsv(Path file, List<String> header, List<Integer> numeric, List<List<String>> expected)
            throws Exception {
        try (var reader = Files.newBufferedReader(file);
             var parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).setIgnoreEmptyLines(false)
                     .setQuoteMode(QuoteMode.ALL_NON_NULL).setNullString("").get().parse(reader)) {
            assertEquals(header, parser.getHeaderNames());
            var actual = new ArrayList<List<String>>();
            for (var record : parser) {
                assertEquals(header.size(), record.size());
                var values = new ArrayList<>(record.toList());
                for (int column : numeric) values.set(column, decimal(values.get(column)));
                actual.add(values);
            }
            assertEquals(expected.size(), actual.size(), file.toString());
            assertEquals(multiset(expected), multiset(actual), file.toString());
        }
    }

    private static String decimal(String value) {
        return value == null ? null : new BigDecimal(value).stripTrailingZeros().toPlainString();
    }

    private static List<String> row(String... values) {
        return Arrays.asList(values);
    }

    private Map<List<String>, Long> multiset(List<List<String>> rows) {
        var counts = new HashMap<List<String>, Long>();
        rows.forEach(row -> counts.merge(row, 1L, Long::sum));
        return counts;
    }
}
