package com.etldsl.semantic;

import static org.junit.jupiter.api.Assertions.*;

import com.etldsl.diagnostics.CompilationException;
import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EtlCompilerTest {
    @Test
    void compilesLocalFileSelectionsAndParameterizedPatterns() {
        var plan = compiler.compile("""
                PIPELINE MultipleFiles
                PARAM pattern STRING DEFAULT "missing/*.csv"
                PARAM folder STRING DEFAULT "orders"
                SOURCE sales FROM CSV $pattern DELIMITER ";" SCHEMA INFER OVERRIDE (amount DECIMAL(12,2))
                SOURCE orders FROM JSON DIRECTORY $folder SCHEMA (id INTEGER)
                SOURCE labels FROM CSV "labels.csv" SCHEMA (id INTEGER)
                OUTPUT sales TO CSV "prepared.csv"
                OUTPUT orders TO JSON "prepared.json"
                """, (endpoint, overrides) -> {
            assertEquals(Plan.FileSelection.GLOB, endpoint.fileSelection());
            assertEquals("sales/sales-2026-*.csv", endpoint.location());
            assertEquals(";", endpoint.csv().delimiter());
            return new Schema(List.of(new Schema.Field("amount", overrides.get("amount"))));
        }, Map.of("pattern", "sales/sales-2026-*.csv"));
        var directory = ((Plan.Source) plan.datasets().get(1)).endpoint();
        assertEquals(Plan.FileSelection.DIRECTORY, directory.fileSelection());
        assertEquals("orders", directory.location());
        assertEquals(Plan.FileSelection.SINGLE, ((Plan.Source) plan.datasets().get(2)).endpoint().fileSelection());
        assertEquals(Plan.FileSelection.SINGLE, plan.outputs().getFirst().endpoint().fileSelection());
    }

    @Test
    void rejectsUnsupportedFileSelectionSyntax() {
        for (var pattern : List.of("**/*.csv", "sales*/sales.csv", "sales/**.csv", "sales/file?.csv",
                "sales/{one,two}.csv", "sales/[ab].csv", "https://example.test/*.csv", "//server/share/*.csv")) {
            assertInvalid("SOURCE many FROM CSV \"" + pattern + "\" SCHEMA (id INTEGER)\n", "file");
        }
        assertInvalid("SOURCE many FROM JSON DIRECTORY \"sales*\" SCHEMA (id INTEGER)\n", "without DIRECTORY");
        assertInvalid("SOURCE many FROM POSTGRESQL DIRECTORY \"sales\" SCHEMA (id INTEGER)\n", "CSV or JSON source");
        assertInvalid("OUTPUT input TO CSV DIRECTORY \"sales\"\n", "CSV or JSON source");
        assertInvalid("OUTPUT input TO JSON \"sales/*.json\"\n", "Wildcards apply only");
        assertInvalid("SOURCE many FROM CSV \"sales/*.csv\" HEADER FALSE SCHEMA INFER\n", "requires an explicit SCHEMA");
    }

    @Test
    void compilesPostgresQueriesAndKeepsTableSourcesCompatible() {
        var plan = compiler.compile("""
                PIPELINE PgQueries
                CONNECTION source_db POSTGRESQL HOST ENV "HOST" PORT ENV "PORT"
                    DATABASE ENV "DB" USER ENV "USER" PASSWORD ENV "PASSWORD"
                SOURCE input FROM POSTGRESQL QUERY "/* outer /* nested */ */ WITH data AS (SELECT 1 AS id) SELECT id, 'DELETE;it''s text' AS label FROM data -- end"
                    CONNECTION source_db SCHEMA INFER OVERRIDE (label STRING(24))
                SOURCE other FROM POSTGRESQL "records" SCHEMA (id INTEGER)
                OUTPUT input TO CSV "query.csv"
                OUTPUT other TO CSV "table.csv"
                """, (endpoint, overrides) -> {
            assertTrue(endpoint.query());
            assertTrue(endpoint.location().startsWith("/* outer"));
            assertEquals("source_db", endpoint.connection().name());
            assertEquals(Map.of("label", Type.string(24)), overrides);
            return new Schema(List.of(new Schema.Field("id", Type.INTEGER), new Schema.Field("label", Type.STRING)));
        });
        var query = (Plan.Source) plan.datasets().getFirst();
        assertEquals(List.of("id", "label"), query.schema().names());
        assertEquals(Type.string(24), query.schema().field("label").type());
        assertFalse(query.endpoint().toString().contains("SELECT"));
        var table = (Plan.Source) plan.datasets().get(1);
        assertFalse(table.endpoint().query());
        assertEquals("public.records", table.endpoint().location());
    }

    @Test
    void rejectsUnsupportedPostgresQueryFormsAndEndpoints() {
        for (var sql : List.of("INSERT INTO t VALUES (1)", "UPDATE t SET id=2", "DELETE FROM t", "MERGE INTO t",
                "DROP TABLE t", "SELECT 1; SELECT 2", "SELECT 1;",
                "WITH t AS (DELETE FROM x RETURNING id) SELECT id FROM t", "WITH t AS (SELECT 1) VALUES (2)",
                "SELECT 1 INTO t", "SELECT * FROM t FOR SHARE", "SELECT * FROM t FOR NO KEY UPDATE",
                "SELECT nextval('x')", "SELECT pg_catalog.pg_advisory_lock(1)", "SELECT pg_catalog.pg_notify ('a','b')",
                "SELECT ? AS id", "SELECT $$abc$$ AS id", "SELECT E'abc' AS id", "SELECT (1 AS id")) {
            assertInvalid("SOURCE db FROM POSTGRESQL QUERY \"" + sql + "\" SCHEMA (id INTEGER)\n"
                    + "OUTPUT db TO CSV \"out.csv\"\n", "Invalid PostgreSQL QUERY");
        }
        assertInvalid("SOURCE db FROM CSV QUERY \"SELECT 1 AS id\" SCHEMA (id INTEGER)\n", "requires a PostgreSQL source");
        assertInvalid("OUTPUT input TO POSTGRESQL QUERY \"SELECT 1 AS id\"\n", "requires a PostgreSQL source");
        assertInvalid("SOURCE db FROM POSTGRESQL QUERY $text SCHEMA (id INTEGER)\n", "Syntax error");
        assertInvalid("SOURCE db FROM POSTGRESQL QUERY \"SELECT 1 AS id\" SCHEMA (id INTEGER) ON ERROR SKIP\n",
                "requires a CSV source or a JSON source");
    }

    @Test
    void compilesJsonSourcesWithParametersInferenceFormatsAndPolicies() {
        var program = """
                PIPELINE JsonShape
                PARAM path STRING DEFAULT "rows.json"
                SOURCE json FROM JSON $path SCHEMA INFER OVERRIDE (posted DATE FORMAT "dd/MM/yyyy")
                    ON ERROR REJECT TO rejected MAX ERRORS 5 PERCENT
                TRANSFORM health AS QUALITY json
                OUTPUT json TO CSV "rows.csv"
                OUTPUT rejected TO CSV "rejected.csv"
                OUTPUT health TO CSV "health.csv"
                """;
        var plan = compiler.compile(program, (endpoint, overrides) -> {
            assertEquals(Plan.Format.JSON, endpoint.format());
            assertEquals("team input.json", endpoint.location());
            assertEquals(Map.of("posted", Type.DATE), overrides);
            return new Schema(List.of(new Schema.Field("id", Type.INTEGER), new Schema.Field("posted", Type.STRING)));
        }, Map.of("path", "team input.json"));
        var source = (Plan.Source) plan.datasets().getFirst();
        assertEquals(Plan.ErrorAction.REJECT, source.errors().action());
        assertTrue(source.errors().threshold().percent());
        assertEquals(Type.DATE, source.schema().field("posted").type());
        assertEquals(List.of("id", "posted", "_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason"),
                plan.datasets().get(1).schema().names());
        assertInvalid("""
                SOURCE file FROM JSON "items.json" HEADER FALSE SCHEMA (id INTEGER)
                OUTPUT file TO CSV "out.csv"
                """, "CSV options apply only to CSV endpoints");
        assertInvalid("""
                SOURCE file FROM JSON "items-?.json" SCHEMA (id INTEGER)
                OUTPUT file TO CSV "out.csv"
                """, "Patterns support only '*'");
    }

    @Test
    void compilesJsonDestinationsAndRejectsOtherConnectorsOptions() {
        var plan = compiler.compile("""
                PIPELINE JsonOutputs
                PARAM path STRING DEFAULT "out.json"
                SOURCE input FROM CSV "input.csv" SCHEMA (name STRING, id INTEGER)
                OUTPUT input TO JSON $path
                OUTPUT input TO JSON "another.json"
                """, (endpoint, overrides) -> fail("Unexpected inference"), Map.of("path", "team report.json"));
        assertEquals(List.of("team report.json", "another.json"),
                plan.outputs().stream().map(output -> output.endpoint().location()).toList());
        assertTrue(plan.outputs().stream().allMatch(output -> output.endpoint().format() == Plan.Format.JSON));
        assertEquals(List.of("name", "id"), plan.outputs().getFirst().schema().names());
        for (var option : Map.of("HEADER FALSE", "CSV options apply only to CSV endpoints",
                "ENCODING \"UTF-8\"", "CSV options apply only to CSV endpoints", "MODE APPEND", "MODE applies to PostgreSQL",
                "CONNECTION unknown", "CONNECTION applies only to PostgreSQL", "KEY (id)", "requires MODE UPSERT",
                "MAP (id TO other)", "MAP applies to PostgreSQL", "CREATE IF NOT EXISTS", "applies to PostgreSQL",
                "BATCH SIZE 2", "BATCH SIZE applies to PostgreSQL").entrySet()) {
            assertInvalid("OUTPUT input TO JSON \"out.json\" " + option.getKey() + "\n", option.getValue());
        }
    }

    @Test
    void validatesNamedPostgresDeclarationsAndRoutesIdenticalTableNamesIndependently() {
        var properties = "HOST ENV \"PG_HOST\" PORT ENV \"PG_PORT\" DATABASE ENV \"PG_DB\" "
                + "USER ENV \"PG_USER\" PASSWORD ENV \"PG_SECRET\"";
        var declaration = "CONNECTION origin POSTGRESQL " + properties + "\n";
        var pipeline = "PIPELINE named\n" + declaration + declaration.replace("origin", "target") + """
                SOURCE input FROM POSTGRESQL "table_data" CONNECTION ORIGIN SCHEMA (id INTEGER)
                OUTPUT input TO POSTGRESQL "archive" CONNECTION origin
                OUTPUT input TO POSTGRESQL "archive" CONNECTION target
                """;
        var plan = compiler.compile(pipeline);
        var source = (Plan.Source) plan.datasets().getFirst();
        assertEquals("origin", source.endpoint().connection().name());
        assertEquals("PG_SECRET", source.endpoint().connection().password());
        assertEquals(List.of("origin", "target"), plan.outputs().stream()
                .map(output -> output.endpoint().connection().name()).toList());
        assertFalse(source.endpoint().toString().contains("PG_SECRET"));

        for (var invalid : Map.of(
                pipeline.replace("CONNECTION target POSTGRESQL", "CONNECTION ORIGIN POSTGRESQL"), "Duplicate PostgreSQL connection",
                pipeline.replace("CONNECTION ORIGIN SCHEMA", "CONNECTION absent SCHEMA"), "Unknown PostgreSQL connection",
                pipeline.replace("PASSWORD ENV \"PG_SECRET\"", ""), "requires PASSWORD ENV",
                pipeline.replace("PORT ENV \"PG_PORT\"", "HOST ENV \"PG_PORT\""), "Duplicate HOST",
                pipeline.replace("\"PG_SECRET\"", "\"invalid env name\""), "Invalid environment-variable name",
                pipeline.replace("PASSWORD ENV \"PG_SECRET\"", "PASSWORD \"plaintext\""), "PASSWORD requires ENV",
                pipeline.replace("OUTPUT input TO POSTGRESQL \"archive\" CONNECTION target", "OUTPUT input TO CSV \"archive\" CONNECTION target"),
                "applies only to PostgreSQL endpoints",
                pipeline.replace("CONNECTION target\n", "CONNECTION origin\n"), "Duplicate output destination").entrySet()) {
            var failure = assertThrows(CompilationException.class, () -> compiler.compile(invalid.getKey()));
            assertTrue(failure.getMessage().contains(invalid.getValue()), failure.getMessage());
            assertFalse(failure.getMessage().contains("plaintext"));
        }
        var malformedPassword = pipeline.replace("ENV \"PG_SECRET\"", "\"plaintext\\q\"");
        var failure = assertThrows(CompilationException.class, () -> compiler.compile(malformedPassword));
        assertTrue(failure.getMessage().contains("Syntax error"));
        assertFalse(failure.getMessage().contains("plaintext"));
    }

    @Test
    void bindsTypedParametersBeforeInferenceAndValidatesConnectorLocations() {
        String program = """
                PIPELINE Demo
                PARAM path STRING
                PARAM target STRING DEFAULT "archive"
                PARAM cutoff DECIMAL(8,2) DEFAULT -1.25
                PARAM day DATE DEFAULT DATE "2026-04-30"
                PARAM when_at TIMESTAMP DEFAULT "2026-04-30T12:15:00"
                PARAM label STRING(8) DEFAULT ""
                PARAM enabled BOOLEAN DEFAULT TRUE
                PARAM nullable INTEGER DEFAULT NULL
                SOURCE input FROM CSV $path SCHEMA INFER
                TRANSFORM selected AS SELECT input COLUMNS
                    $cutoff AS amount, $day AS posted, $when_at AS booked, $label AS label,
                    $enabled AS enabled, $nullable IS NULL AS missing
                OUTPUT selected TO POSTGRESQL $target
                """;
        var plan = compiler.compile(program, (endpoint, overrides) -> {
            assertEquals("team input=April.csv", endpoint.location());
            return new Schema(List.of(new Schema.Field("id", Type.INTEGER)));
        }, Map.of("path", "team input=April.csv", "cutoff", "12.5"));
        assertEquals("public.archive", plan.outputs().getFirst().endpoint().location());
        var columns = ((Plan.Projection) plan.datasets().getLast()).selections();
        assertEquals(new Plan.Literal(new java.math.BigDecimal("12.50"), Type.decimal(8, 2)), columns.getFirst().expression());
        assertEquals(new Plan.Literal("", Type.string(8)), columns.get(3).expression());
        assertEquals(List.of(Type.decimal(8, 2), Type.DATE, Type.TIMESTAMP, Type.string(8), Type.BOOLEAN, Type.BOOLEAN),
                columns.stream().map(selection -> selection.expression().type()).toList());
        assertTrue(assertThrows(CompilationException.class, () -> compiler.compile(program)).getMessage().contains("Missing required parameter 'path'"));
        var explicit = program.replace("SCHEMA INFER", "SCHEMA (id INTEGER)");
        for (var entry : Map.of("wrong", "Unknown parameter", "cutoff", "precision loss", "label", "truncation",
                "target", "table or schema.table", "enabled", "invalid BOOLEAN",
                "day", "invalid DATE", "when_at", "invalid TIMESTAMP").entrySet()) {
            String value = switch (entry.getKey()) {
                case "cutoff" -> "12.501";
                case "label" -> "much too long";
                case "target" -> "archive; DROP TABLE customers";
                case "day" -> "2026-04-31";
                case "when_at" -> "2026-04-30T12:15:00Z";
                default -> "invalid";
            };
            var failure = assertThrows(CompilationException.class, () -> compiler.compile(explicit,
                    (endpoint, overrides) -> fail("Should not infer"), Map.of("path", "input.csv", entry.getKey(), value)));
            assertTrue(failure.getMessage().toLowerCase(java.util.Locale.ROOT)
                    .contains(entry.getValue().toLowerCase(java.util.Locale.ROOT)), failure.getMessage());
        }
        for (var invalid : Map.of(
                explicit.replace("PARAM target STRING", "PARAM path STRING\nPARAM target STRING"), "Duplicate parameter",
                explicit.replace("DEFAULT -1.25", "DEFAULT TRUE"), "must be a DECIMAL",
                explicit.replace("DEFAULT -1.25", "DEFAULT 10000000"), "overflow",
                explicit.replace("CSV $path", "CSV $nullable"), "requires a non-NULL STRING",
                explicit.replace("CSV $path", "CSV $unknown"), "Unknown parameter").entrySet()) {
            var failure = assertThrows(CompilationException.class, () -> compiler.compile(invalid.getKey(),
                    (endpoint, overrides) -> fail("Should not infer"), Map.of("path", "input.csv")));
            assertTrue(failure.getMessage().toLowerCase(java.util.Locale.ROOT)
                    .contains(invalid.getValue().toLowerCase(java.util.Locale.ROOT)), failure.getMessage());
        }
    }

    private final EtlCompiler compiler = new EtlCompiler();
    private final String source = """
            PIPELINE sample
            SOURCE input FROM CSV "input.csv" SCHEMA (id INTEGER, amount DECIMAL, country STRING)
            """;

    @Test
    void validatesPostgresLoadingModesAndPreservesOutputMappings() {
        var plan = compiler.compile(source + """
                OUTPUT input TO POSTGRESQL "defaults"
                OUTPUT input TO POSTGRESQL "history" MAP (id TO record_id) MODE APPEND
                OUTPUT input TO POSTGRESQL "current" MODE OVERWRITE MAP (id TO record_id, amount TO total)
                """);
        assertEquals(List.of(Plan.LoadMode.APPEND, Plan.LoadMode.APPEND, Plan.LoadMode.OVERWRITE),
                plan.outputs().stream().map(Plan.Output::mode).toList());
        assertEquals(List.of("record_id", "total"), plan.outputs().getLast().schema().names());
        assertInvalid("OUTPUT input TO CSV \"out.csv\" MODE APPEND\n", "MODE applies to PostgreSQL");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" MODE OVERWRITE\n", "MODE applies to PostgreSQL");
        assertInvalid("OUTPUT input TO POSTGRESQL \"target\" MODE UPSERT\n", "requires KEY");
        assertInvalid("OUTPUT input TO POSTGRESQL \"target\" MODE APPEND MODE OVERWRITE\n", "Syntax error");
    }

    @Test
    void upsertRequiresDistinctMappedDestinationKeys() {
        var output = compiler.compile(source + """
                OUTPUT input TO POSTGRESQL "result" MODE upsert KEY (record_id, region)
                    MAP (id TO record_id, country TO region, amount TO total)
                """).outputs().getFirst();
        assertEquals(Plan.LoadMode.UPSERT, output.mode());
        assertEquals(List.of("record_id", "region"), output.keys());
        assertEquals(List.of("record_id", "region", "total"), output.schema().names());
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" MODE UPSERT KEY (id) MAP (id TO alias)\n", "mapped destination column");
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" MODE UPSERT KEY (id, id)\n", "Duplicate UPSERT key");
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" MODE UPSERT KEY ()\n", "Syntax error");
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" MODE APPEND KEY (id)\n", "requires MODE UPSERT");
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" MODE OVERWRITE KEY (id)\n", "requires MODE UPSERT");
        assertInvalid("OUTPUT input TO POSTGRESQL \"result\" KEY (id)\n", "requires MODE UPSERT");
        assertInvalid("OUTPUT input TO CSV \"result.csv\" MODE UPSERT KEY (id)\n", "MODE applies to PostgreSQL");
    }

    @Test
    void createsPostgresOnlyByExplicitRequest() {
        var outputs = compiler.compile(source + """
                OUTPUT input TO POSTGRESQL "plain"
                OUTPUT input TO POSTGRESQL "history" CREATE IF NOT EXISTS
                OUTPUT input TO POSTGRESQL "current" MODE UPSERT KEY (record_id)
                    MAP (id TO record_id, amount TO total) CREATE IF NOT EXISTS
                """).outputs();
        assertFalse(outputs.getFirst().createIfMissing());
        assertTrue(outputs.get(1).createIfMissing());
        assertEquals(Plan.LoadMode.APPEND, outputs.get(1).mode());
        assertTrue(outputs.getLast().createIfMissing());
        assertEquals(List.of("record_id"), outputs.getLast().keys());
        assertInvalid("OUTPUT input TO CSV \"out.csv\" CREATE IF NOT EXISTS\n", "applies to PostgreSQL");
        assertInvalid("OUTPUT input TO POSTGRESQL \"out\" CREATE\n", "Syntax error");
    }

    @Test
    void validatesPostgresBatchSizesAndRetainsTheDefault() {
        var outputs = compiler.compile(source + """
                OUTPUT input TO POSTGRESQL "plain"
                OUTPUT input TO POSTGRESQL "one_at_a_time" BATCH SIZE 1
                OUTPUT input TO POSTGRESQL "current" MODE UPSERT KEY (record_id)
                    MAP (id TO record_id) CREATE IF NOT EXISTS batch size 10000
                """).outputs();
        assertEquals(List.of(512, 1, 10000), outputs.stream().map(Plan.Output::batchSize).toList());
        assertTrue(outputs.getLast().createIfMissing());
        assertEquals(List.of("record_id"), outputs.getLast().keys());

        assertEquals(2, compiler.compile("""
                PIPELINE batch
                SOURCE size FROM CSV "input.csv" SCHEMA (batch INTEGER, size STRING)
                OUTPUT size TO POSTGRESQL "result" MAP (batch TO size) BATCH SIZE 2
                """).outputs().getFirst().batchSize());

        for (String invalid : List.of("0", "-1", "1.5", "1.0", "10001", "99999999999999")) {
            assertInvalid("OUTPUT input TO POSTGRESQL \"out\" BATCH SIZE " + invalid + "\n",
                    "BATCH SIZE must be an integer from 1 to 10000");
        }
        assertInvalid("OUTPUT input TO POSTGRESQL \"out\" BATCH SIZE large\n", "Syntax error");
        assertInvalid("OUTPUT input TO POSTGRESQL \"out\" BATCH SIZE 1 BATCH SIZE 2\n", "Syntax error");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" BATCH SIZE 2\n", "BATCH SIZE applies to PostgreSQL");
    }

    @Test
    void compilesCsvOptionsAndRejectsAmbiguousConfigurations() {
        var plan = compiler.compile("""
                PIPELINE header
                SOURCE delimiter FROM CSV "data.csv"
                    ENCODING "CP1250" HEADER FALSE DELIMITER "\\t" NULL VALUES ("N/A", "NULL")
                    SCHEMA (encoding STRING, values INTEGER)
                OUTPUT delimiter TO CSV "custom.csv" DELIMITER "🧪" HEADER FALSE
                OUTPUT delimiter TO CSV "default.csv"
                """);
        var input = (Plan.Source) plan.datasets().getFirst();
        assertEquals(new CsvOptions("\t", false, "windows-1250", List.of("N/A", "NULL")), input.endpoint().csv());
        assertEquals(new CsvOptions("🧪", false, "UTF-8", List.of()), plan.outputs().getFirst().endpoint().csv());
        assertEquals(CsvOptions.DEFAULT, plan.outputs().getLast().endpoint().csv());

        assertInvalid("OUTPUT input TO CSV \"out.csv\" DELIMITER \"\"\n", "CSV DELIMITER must be one character");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" DELIMITER \";;\"\n", "CSV DELIMITER must be one character");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" DELIMITER \"\\n\"\n", "CSV DELIMITER must be one character");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" DELIMITER \"\\\"\"\n", "CSV DELIMITER must be one character");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" ENCODING \"invalid-charset\"\n", "Unsupported CSV ENCODING");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" ENCODING \"US-ASCII\" DELIMITER \"é\"\n", "must support CSV punctuation");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" HEADER TRUE HEADER FALSE\n", "Duplicate CSV HEADER");
        assertInvalid("OUTPUT input TO POSTGRESQL \"target\" HEADER FALSE\n", "only to CSV endpoints");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" NULL VALUES (\"n/a\")\n", "only to CSV sources");
        assertInvalid("OUTPUT input TO CSV \"out.csv\" HEADER FALSE\nOUTPUT input TO CSV \"out.csv\"\n",
                "Duplicate output destination");

        var noHeader = assertThrows(CompilationException.class, () -> compiler.compile("""
                PIPELINE NoHeader
                SOURCE input FROM CSV "data.csv" HEADER FALSE SCHEMA INFER OVERRIDE (id INTEGER)
                OUTPUT input TO CSV "out.csv"
                """));
        assertTrue(noHeader.getMessage().contains("HEADER FALSE requires an explicit SCHEMA"), noHeader.getMessage());
        for (String invalid : List.of("\"\"", "\"   \"", "\"a;b\"", "\"a\\nb\"", "\"a\\\"b\"")) {
            var failure = assertThrows(CompilationException.class, () -> compiler.compile("""
                    PIPELINE InvalidMarker
                    SOURCE input FROM CSV "data.csv" DELIMITER ";" NULL VALUES (%s) SCHEMA (id INTEGER)
                    OUTPUT input TO CSV "out.csv"
                    """.formatted(invalid)));
            assertTrue(failure.getMessage().contains("one unquoted field"), failure.getMessage());
        }
        var duplicate = assertThrows(CompilationException.class, () -> compiler.compile("""
                PIPELINE DuplicateMarker
                SOURCE input FROM CSV "data.csv" NULL VALUES ("N/A", "N/A") SCHEMA (id INTEGER)
                OUTPUT input TO CSV "out.csv"
                """));
        assertTrue(duplicate.getMessage().contains("Duplicate CSV NULL VALUES marker"), duplicate.getMessage());
    }

    @Test
    void typesValidationAndRejectsBadRules() {
        var plan = compiler.compile(source + """
                TRANSFORM result AS VALIDATE input
                    RULE range CHECK amount >= 0 AND amount <= 100,
                    RULE required_country REQUIRED country MESSAGE "Country is mandatory.",
                    RULE key UNIQUE (id, country)
                OUTPUT result TO CSV "out.csv"
                """);
        var validation = (Plan.Validate) plan.datasets().getLast();
        assertEquals(plan.datasets().getFirst().schema(), validation.schema());
        assertEquals(Type.BOOLEAN, ((Plan.Check) validation.rules().getFirst()).predicate().type());
        assertEquals("Country is mandatory.", ((Plan.Required) validation.rules().get(1)).message());
        assertEquals(List.of("id", "country"), ((Plan.Unique) validation.rules().getLast()).keys());

        assertInvalidValidation("RULE typed CHECK id", "Validation rule 'typed' requires BOOLEAN");
        assertInvalidValidation("RULE typed CHECK missing IS NOT NULL", "Unknown column 'missing'");
        assertInvalidValidation("RULE req REQUIRED missing", "Unknown column 'missing'");
        assertInvalidValidation("RULE key UNIQUE (missing)", "Unknown column 'missing'");
        assertInvalidValidation("RULE key UNIQUE (id, id)", "Duplicate column 'id' in UNIQUE rule");
        assertInvalidValidation("RULE a CHECK TRUE, RULE A REQUIRED country", "Duplicate validation rule name");
        assertInvalidValidation("RULE key UNIQUE ()", "Syntax error");
    }

    private void assertInvalidValidation(String rules, String diagnostic) {
        assertInvalid("TRANSFORM q AS VALIDATE input " + rules + "\nOUTPUT q TO CSV \"q.csv\"\n", diagnostic);
    }

    @Test
    void validatesMonitoringLimitsAndReportOwners() {
        var plan = compiler.compile(source + """
                TRANSFORM q AS VALIDATE input RULE required_id REQUIRED id ON ERROR SKIP MAX ERRORS 12.5 PERCENT
                TRANSFORM stats AS QUALITY q
                TRANSFORM breakdown AS QUALITY q BY RULE
                OUTPUT stats TO CSV "stats.csv"
                OUTPUT breakdown TO CSV "breakdown.csv"
                """);
        var threshold = ((Plan.Validate) plan.datasets().get(1)).errors().threshold();
        assertTrue(threshold.percent());
        assertEquals("12.5", threshold.limit().toPlainString());
        assertEquals(Type.LONG, plan.datasets().get(2).schema().field("invalid_records").type());
        assertEquals(Type.STRING, plan.datasets().get(3).schema().field("rule").type());
        for (String value : List.of("-1", "1.5", "9223372036854775808", "100.01 PERCENT", "-0.1 PERCENT")) {
            assertInvalid("TRANSFORM q AS VALIDATE input RULE id_ok REQUIRED id ON ERROR SKIP MAX ERRORS "
                    + value + "\nOUTPUT q TO CSV \"q.csv\"\n", "MAX ERRORS");
        }
        assertInvalid("TRANSFORM q AS VALIDATE input RULE id_ok REQUIRED id ON ERROR FAIL MAX ERRORS 1\n"
                + "OUTPUT q TO CSV \"q.csv\"\n", "requires ON ERROR SKIP or REJECT");
        assertInvalid("TRANSFORM q AS QUALITY input\nOUTPUT q TO CSV \"q.csv\"\n", "requires a stage using");
        assertInvalid("SOURCE s FROM CSV \"s.csv\" SCHEMA (id INTEGER) ON ERROR SKIP\n"
                + "TRANSFORM q AS QUALITY s BY RULE\nOUTPUT q TO CSV \"q.csv\"\n", "requires a VALIDATE stage");
    }

    @Test
    void typesProfileColumnsAndValidatesTheirNames() {
        var plan = compiler.compile(source + """
                TRANSFORM selected AS PROFILE input COLUMNS input.country, amount
                TRANSFORM all_columns AS PROFILE input
                OUTPUT selected TO CSV "selected.csv"
                OUTPUT all_columns TO CSV "all.csv"
                """);
        var selected = (Plan.Profile) plan.datasets().get(1);
        assertEquals(List.of(new Plan.Column("country", Type.STRING), new Plan.Column("amount", Type.DECIMAL)),
                selected.columns());
        assertEquals(3, ((Plan.Profile) plan.datasets().get(2)).columns().size());
        assertEquals(Plan.PERCENTAGE, selected.schema().field("null_percent").type());
        assertEquals(Type.STRING, selected.schema().field("average_value").type());
        assertInvalid("TRANSFORM q AS PROFILE input COLUMNS missing\nOUTPUT q TO CSV \"q.csv\"\n", "Unknown column");
        assertInvalid("TRANSFORM q AS PROFILE input COLUMNS id, input.id\nOUTPUT q TO CSV \"q.csv\"\n", "Repeated PROFILE column");
    }

    @Test
    void typesRejectedBranchesAndValidatesErrorPolicyLocations() {
        var plan = compiler.compile("""
                PIPELINE Recovery
                SOURCE input FROM CSV "input.csv" SCHEMA (id INTEGER, code STRING)
                    ON ERROR REJECT TO bad_input
                TRANSFORM typed AS MAP input ADD CAST(code AS INTEGER) AS converted ON ERROR REJECT TO bad_cast
                TRANSFORM checked AS VALIDATE typed RULE key UNIQUE (converted) ON ERROR SKIP
                OUTPUT bad_input TO CSV "input_errors.csv"
                OUTPUT bad_cast TO CSV "cast_errors.csv"
                OUTPUT checked TO CSV "valid.csv"
                """);
        var raw = (Plan.Rejected) plan.datasets().get(1);
        assertEquals(List.of("input"), raw.inputs());
        assertEquals(Type.STRING, raw.schema().field("id").type());
        assertEquals(List.of("id", "code", "_etl_source", "_etl_stage", "_etl_item", "_etl_category", "_etl_reason"),
                raw.schema().names());
        var typed = (Plan.Rejected) plan.datasets().get(3);
        assertEquals(List.of("typed"), typed.inputs());
        assertEquals(Type.INTEGER, typed.schema().field("id").type());
        assertEquals(raw.schema().names(), typed.schema().names());
        assertEquals(Plan.ErrorAction.SKIP, ((Plan.Validate) plan.datasets().getLast()).errors().action());
        assertInvalid("TRANSFORM q AS VALIDATE input RULE req REQUIRED id ON ERROR REJECT TO input\n"
                + "OUTPUT q TO CSV \"q.csv\"\n", "Duplicate dataset 'input'");
        assertInvalid("TRANSFORM q AS SELECT input COLUMNS id ON ERROR SKIP\nOUTPUT q TO CSV \"q.csv\"\n",
                "requires a selected CAST");
        assertInvalid("""
                SOURCE source_rows FROM CSV "input.csv" SCHEMA (_ETL_REASON STRING) ON ERROR REJECT TO errors
                OUTPUT errors TO CSV "errors.csv"
                """, "conflicts with an input column");
        assertInvalid("""
                SOURCE records FROM POSTGRESQL "records" SCHEMA (id INTEGER) ON ERROR SKIP
                OUTPUT records TO CSV "records.csv"
                """, "requires a CSV source");
    }

    @Test
    void typesUnionByNameAndValidatesDeduplicationColumns() {
        var plan = compiler.compile("""
                PIPELINE DatasetOperations
                SOURCE a FROM CSV "a.csv" SCHEMA (id INTEGER, day DATE, amount DECIMAL(8,2))
                SOURCE b FROM CSV "b.csv" SCHEMA (amount DECIMAL(10,4), day TIMESTAMP, id LONG)
                TRANSFORM keep AS DEDUPLICATE a BY id, day ORDER BY amount DESC, day
                TRANSFORM result AS UNION ALL keep WITH b
                OUTPUT result TO CSV "out.csv"
                """);
        var union = (Plan.Union) plan.datasets().getLast();
        assertTrue(union.all());
        assertEquals(List.of("id", "day", "amount"), union.schema().names());
        assertEquals(List.of(Type.LONG, Type.TIMESTAMP, Type.decimal(10,4)),
                union.schema().fields().stream().map(Schema.Field::type).toList());
        var dedup = (Plan.Deduplicate) plan.datasets().get(2);
        assertEquals(List.of("id", "day"), dedup.keys());
        assertEquals(List.of(new Plan.OrderKey("amount", true), new Plan.OrderKey("day", false)), dedup.order());
        assertInvalid("TRANSFORM q AS DEDUPLICATE input BY no_key ORDER BY amount\nOUTPUT q TO CSV \"q.csv\"",
                "Unknown column 'no_key'");
        assertInvalid("TRANSFORM q AS DEDUPLICATE input BY id ORDER BY amount, amount\nOUTPUT q TO CSV \"q.csv\"",
                "Duplicate ordering column");
        assertInvalid("SOURCE b FROM CSV \"b.csv\" SCHEMA (id LONG)\nTRANSFORM q AS UNION input WITH b\nOUTPUT q TO CSV \"q.csv\"",
                "same column names");
        assertInvalid("SOURCE b FROM CSV \"b.csv\" SCHEMA (id STRING, country STRING, amount DECIMAL)\n"
                + "TRANSFORM q AS UNION input WITH b\nOUTPUT q TO CSV \"q.csv\"", "UNION column 'id' has no lossless common type");
    }

    @Test
    void distinguishesLeftJoinAndTypesCompositeLookupKeys() {
        var plan = compiler.compile("""
                PIPELINE AccountDetails
                SOURCE orders FROM CSV "orders.csv" SCHEMA (id INTEGER, day DATE, left STRING)
                SOURCE accounts FROM CSV "accounts.csv" SCHEMA (id LONG, day TIMESTAMP, label STRING(8), rank DATE)
                TRANSFORM joined AS LEFT OUTER JOIN orders WITH accounts ON orders.id = accounts.id
                    AND accounts.day = orders.day
                TRANSFORM enriched AS LOOKUP orders WITH accounts ON (id TO id, day TO day)
                    RETURN label AS account_label, id AS account_id
                TRANSFORM ranked AS LOOKUP orders WITH accounts ON (id TO id)
                    RETURN label ON DUPLICATE FIRST BY rank DESC ON UNMATCHED DROP
                OUTPUT joined TO CSV "joined.csv"
                OUTPUT enriched TO CSV "enriched.csv"
                OUTPUT ranked TO CSV "ranked.csv"
                """);
        var join = (Plan.Join) plan.datasets().get(2);
        assertEquals(Plan.JoinKind.LEFT, join.kind());
        var lookup = (Plan.Lookup) plan.datasets().get(3);
        assertEquals(join.keys(), lookup.keys());
        assertEquals(List.of("id", "day", "left", "account_label", "account_id"), lookup.schema().names());
        assertEquals(Type.string(8), lookup.schema().field("account_label").type());
        assertEquals(Type.INTEGER, lookup.schema().field("id").type());
        assertEquals(Type.LONG, lookup.schema().field("account_id").type());
        assertEquals(Plan.Unmatched.KEEP, lookup.unmatched());
        assertNull(lookup.order());
        var ranked = (Plan.Lookup) plan.datasets().getLast();
        assertEquals(new Plan.LookupOrder("rank", true), ranked.order());
        assertEquals(Plan.Unmatched.DROP, ranked.unmatched());
    }

    @Test
    void rejectsIncompatibleJoinKeysAndInvalidLookupConfigurations() {
        var reference = "SOURCE ref FROM CSV \"ref.csv\" SCHEMA (code LONG, label STRING, rank INTEGER)\n";
        assertInvalid(reference + """
                TRANSFORM result AS LEFT JOIN input WITH ref ON input.country = ref.code
                OUTPUT result TO CSV "out.csv"
                """, "Incompatible JOIN key types");
        assertInvalidLookup(reference, "ON (country TO code) RETURN label", "Incompatible LOOKUP key types");
        assertInvalidLookup(reference, "ON (id TO code, id TO code) RETURN label", "Duplicate LOOKUP key");
        assertInvalidLookup(reference, "ON (id TO missing) RETURN label", "Unknown column 'missing'");
        assertInvalidLookup(reference, "ON (id TO code) RETURN missing", "Unknown column 'missing'");
        assertInvalidLookup(reference, "ON (id TO code) RETURN label AS COUNTRY", "conflicts with another column");
        assertInvalidLookup(reference, "ON (id TO code) RETURN label, code AS Label", "conflicts with another column");
        assertInvalidLookup(reference, "ON (id TO code) RETURN label ON UNMATCHED KEEP ON UNMATCHED FAIL",
                "Specify ON UNMATCHED only once");
        assertInvalidLookup(reference, "ON (id TO code) RETURN label ON DUPLICATE FAIL ON DUPLICATE FIRST BY rank",
                "Specify ON DUPLICATE only once");
        assertInvalidLookup(reference, "ON (id TO code) RETURN label ON DUPLICATE FIRST BY label",
                "requires a numeric, DATE, or TIMESTAMP reference column");
    }

    private void assertInvalidLookup(String reference, String clauses, String diagnostic) {
        assertInvalid(reference + "TRANSFORM result AS LOOKUP input WITH ref " + clauses
                + "\nOUTPUT result TO CSV \"out.csv\"\n", diagnostic);
    }

    @Test
    void typesNullStringAndCaseExpressionsUsingLosslessConversions() {
        var plan = compiler.compile("""
                PIPELINE Expressions
                SOURCE input FROM CSV "input.csv" SCHEMA (code STRING(5), id LONG, amount DECIMAL(8,3), day DATE)
                TRANSFORM result AS SELECT input COLUMNS
                    COALESCE(NULL, id, 1) AS chosen,
                    CASE WHEN NOT code IS NULL THEN amount WHEN NULL THEN 1.10 END AS priced,
                    CASE WHEN code IS NOT NULL THEN day ELSE TIMESTAMP "2024-01-01T10:00:00" END AS booked,
                    TRIM(code) AS neat, UPPER(code) AS loud, LOWER(code) AS quiet,
                    REPLACE(code, "x", "") AS cleaned, COALESCE(NULL, NULL) AS empty,
                    CAST(CASE WHEN code IS NULL THEN NULL END AS LONG) AS typed_empty
                OUTPUT result TO CSV "out.csv"
                """);
        var projection = (Plan.Projection) plan.datasets().getLast();
        assertEquals(List.of(Type.LONG, Type.decimal(8, 3), Type.TIMESTAMP, Type.string(5),
                Type.STRING, Type.STRING, Type.STRING, Type.STRING, Type.LONG),
                projection.schema().fields().stream().map(Schema.Field::type).toList());
        var coalesce = (Plan.Call) projection.selections().getFirst().expression();
        assertEquals(Type.LONG, coalesce.arguments().getFirst().type());
        assertEquals(Plan.Conversion.IMPLICIT, ((Plan.Cast) coalesce.arguments().getLast()).conversion());
        var conditional = (Plan.Case) projection.selections().get(1).expression();
        assertEquals(Type.BOOLEAN, conditional.branches().getLast().condition().type());
        assertEquals(new Plan.Literal(null, Type.decimal(8, 3)), conditional.otherwise());
        var replace = (Plan.Call) projection.selections().get(6).expression();
        assertEquals(new Plan.Literal("", Type.STRING), replace.arguments().getLast());
    }

    @Test
    void typesNumericTemporalAndOrderedExpressions() {
        var plan = compiler.compile("""
                PIPELINE Advanced
                SOURCE inputs FROM CSV "input.csv" SCHEMA (day DATE, amount DECIMAL(8,3), id INTEGER)
                TRANSFORM aggregates AS GROUP inputs AGGREGATE MIN(day) AS first_day, MAX(amount) AS highest
                TRANSFORM computed AS SELECT inputs COLUMNS ABS(id) AS positive, ROUND(amount, 2) AS rounded,
                    FLOOR(amount) AS floored, SECOND(day) AS seconds, DATE_ADD(day, -1) AS moved,
                    TIMESTAMP_ADD(day, id, "hour") AS instant, TIMESTAMP_DIFF(day, day, "DAY") AS delta
                TRANSFORM ordered AS SORT computed BY rounded DESC, positive
                TRANSFORM one AS LIMIT ordered 1
                OUTPUT one TO CSV "out.csv"
                """);
        var aggregate = (Plan.Group) plan.datasets().get(1);
        assertEquals(List.of(Type.DATE, Type.decimal(8,3)), aggregate.schema().fields().stream().map(Schema.Field::type).toList());
        var result = (Plan.Projection) plan.datasets().get(2);
        assertEquals(List.of(Type.INTEGER, Type.decimal(8,2), Type.decimal(6,0), Type.decimal(8,6),
                Type.DATE, Type.TIMESTAMP, Type.LONG), result.schema().fields().stream().map(Schema.Field::type).toList());
        var timestamp = (Plan.Advanced) result.selections().get(5).expression();
        assertEquals(Plan.TimeUnit.HOUR, timestamp.unit());
        assertEquals(Type.TIMESTAMP, timestamp.arguments().getFirst().type());
        assertEquals(new Plan.OrderKey("rounded", true), ((Plan.Sort) plan.datasets().get(3)).order().getFirst());
        assertEquals(1, ((Plan.Limit) plan.datasets().getLast()).count());
    }

    @Test
    void rejectsInvalidAdvancedArgumentsAndOrdering() {
        assertInvalidExpression("ABS(country)", "requires a numeric first argument");
        assertInvalidExpression("ROUND(amount, -1)", "ROUND precision requires an integer from 0 to 38");
        assertInvalidExpression("ROUND(amount, 1.5)", "ROUND precision requires an integer from 0 to 38");
        assertInvalidExpression("CEIL()", "CEIL requires 1 argument");
        assertInvalidExpression("YEAR(country)", "requires DATE or TIMESTAMP");
        assertInvalidExpression("DATE_ADD(DATE \"2024-02-29\", 1.5)", "requires an INTEGER or LONG interval");
        assertInvalidExpression("TIMESTAMP_DIFF(NULL, NULL, \"MONTH\")", "Timestamp unit must be a quoted");
        assertInvalidExpression("DATE_DIFF(TIMESTAMP \"2024-02-29T00:00:00\", NULL)", "requires DATE, got TIMESTAMP");
        assertInvalid("TRANSFORM q AS GROUP input AGGREGATE MIN(*) AS least\nOUTPUT q TO CSV \"q.csv\"",
                "MIN requires a numeric, DATE, or TIMESTAMP column");
        assertInvalid("TRANSFORM q AS SORT input BY missing DESC\nOUTPUT q TO CSV \"q.csv\"", "Unknown column 'missing'");
        assertInvalid("TRANSFORM q AS LIMIT input -1\nOUTPUT q TO CSV \"q.csv\"", "LIMIT requires an integer");
        assertInvalid("TRANSFORM q AS LIMIT input 2147483648\nOUTPUT q TO CSV \"q.csv\"", "LIMIT requires an integer");
    }

    @Test
    void rejectsInvalidArgumentsAndConditionalTypes() {
        assertInvalidExpression("COALESCE(id)", "COALESCE requires at least two arguments");
        assertInvalidExpression("COALESCE(id, country)", "COALESCE arguments have no lossless common type");
        assertInvalidExpression("TRIM()", "TRIM requires one argument");
        assertInvalidExpression("UPPER(amount)", "UPPER argument 1 requires STRING");
        assertInvalidExpression("LOWER(TRUE)", "LOWER argument 1 requires STRING");
        assertInvalidExpression("REPLACE(country, \"x\")", "REPLACE requires three arguments");
        assertInvalidExpression("REPLACE(country, \"x\", id)", "REPLACE argument 3 requires STRING");
        assertInvalidExpression("CASE WHEN id THEN 1 END", "CASE WHEN condition requires BOOLEAN");
        assertInvalidExpression("CASE WHEN TRUE THEN amount ELSE country END", "CASE results have no lossless common type");
        assertInvalidExpression("CASE WHEN TRUE THEN CAST(id AS DECIMAL(38,38)) ELSE id END", "no lossless common type");
        assertInvalidExpression("CASE WHEN TRUE THEN 1", "Syntax error");
    }

    @Test
    void expressionKeywordsRemainUsableAsIdentifiers() {
        var plan = compiler.compile("""
                PIPELINE Case
                SOURCE coalesce FROM CSV "input.csv" SCHEMA (trim STRING, upper STRING, end BOOLEAN)
                TRANSFORM then AS SELECT coalesce COLUMNS
                    CASE WHEN end THEN UPPER(trim) ELSE upper END AS replace, trim
                OUTPUT then TO CSV "out.csv"
                """);
        assertEquals(List.of("replace", "trim"), plan.datasets().getLast().schema().names());
    }

    private void assertInvalidExpression(String expression, String diagnostic) {
        assertInvalid("TRANSFORM projected AS SELECT input COLUMNS " + expression
                + " AS result\nOUTPUT projected TO CSV \"out.csv\"\n", diagnostic);
    }

    @Test
    void inferenceResolvesTheSchemaBeforeTypeCheckingTransforms() {
        var program = """
                PIPELINE InferExample
                SOURCE input FROM CSV "input.csv" SCHEMA INFER OVERRIDE (posted DATE FORMAT "dd/MM/yyyy")
                TRANSFORM keep AS FILTER input WHERE id >= 10 AND posted <= DATE "2024-12-31"
                OUTPUT keep TO CSV "out.csv"
                """;
        assertThrows(CompilationException.class, () -> compiler.compile(program));
        var plan = compiler.compile(program, (endpoint, overrides) -> {
            assertEquals("input.csv", endpoint.location());
            assertEquals(Type.DATE, overrides.get("posted"));
            return new Schema(List.of(new Schema.Field("id", Type.INTEGER), new Schema.Field("posted", Type.STRING)));
        });
        var source = (Plan.Source) plan.datasets().getFirst();
        assertEquals(List.of("id", "posted"), source.schema().names());
        assertEquals(Type.DATE, source.schema().field("posted").type());
        assertTrue(source.formats().containsKey("posted"));
        var error = assertThrows(CompilationException.class, () -> compiler.compile(program,
                (endpoint, overrides) -> new Schema(List.of(new Schema.Field("id", Type.INTEGER)))));
        assertTrue(error.getMessage().contains("Unknown override column 'posted'"), error.getMessage());
    }

    @Test
    void lowersExplicitOutputMapsAndRejectsBadMappings() {
        var plan = compiler.compile(source + """
                OUTPUT input TO POSTGRESQL "archive" MAP (country TO destination, id TO invoice_id)
                """);
        var projection = (Plan.Projection) plan.datasets().getLast();
        assertEquals("input", projection.input());
        assertEquals(List.of("destination", "invoice_id"), plan.outputs().getFirst().schema().names());
        assertEquals(new Plan.Column("country", Type.STRING), projection.selections().getFirst().expression());
        assertInvalid("""
                OUTPUT input TO POSTGRESQL "archive" MAP (unknown TO invoice_id)
                """, "Unknown column 'unknown'");
        assertInvalid("""
                OUTPUT input TO POSTGRESQL "archive" MAP (id TO invoice_id, amount TO Invoice_id)
                """, "Duplicate column");
        assertInvalid("""
                OUTPUT input TO CSV "out.csv" MAP (id TO invoice_id)
                """, "OUTPUT MAP applies to PostgreSQL");
    }

    @Test
    void propagatesProjectionAndAggregationSchemas() {
        var plan = compiler.compile(source + """
                TRANSFORM p AS SELECT input COLUMNS country, amount * 2 + 5 AS net
                TRANSFORM g AS GROUP p BY country AGGREGATE SUM(net) AS revenue, COUNT(*) AS volume
                OUTPUT g TO CSV "out.csv"
                """);
        var schema = plan.outputs().getFirst().schema();
        assertEquals(List.of("country", "revenue", "volume"), schema.names());
        assertEquals(Type.decimal(38, 8), schema.field("revenue").type());
        assertEquals(Type.LONG, schema.field("volume").type());
        var projection = (Plan.Projection) plan.datasets().get(1);
        var addition = (Plan.Binary) projection.selections().get(1).expression();
        assertEquals("+", addition.operator());
        assertEquals("*", ((Plan.Binary) addition.left()).operator());
    }

    @Test
    void carriesTypeParametersAndContextualTemporalNamesIntoThePlan() {
        var plan = compiler.compile("""
                PIPELINE Dates
                SOURCE input FROM CSV "input.csv"
                SCHEMA (date DATE, timestamp TIMESTAMP, amount DECIMAL(12,4), code STRING(6))
                TRANSFORM keep AS FILTER input WHERE date >= DATE "2024-02-29"
                TRANSFORM typed AS SELECT keep COLUMNS timestamp, code, amount * 0.01 AS tax,
                    CAST(amount AS DECIMAL(14,4)) AS widened
                OUTPUT typed TO CSV "out.csv"
                """);
        var schema = plan.outputs().getFirst().schema();
        assertEquals(Type.TIMESTAMP, schema.field("timestamp").type());
        assertEquals(Type.string(6), schema.field("code").type());
        assertEquals(Type.decimal(14, 6), schema.field("tax").type());
        assertEquals(Type.decimal(14, 4), schema.field("widened").type());
    }

    @Test
    void rejectsInvalidTypeParametersAndTemporalLiterals() {
        for (String type : List.of("DECIMAL(39,1)", "DECIMAL(3,4)", "DECIMAL(4,-1)", "STRING(0)", "DECIMAL(1.5,0)")) {
            var failure = assertThrows(CompilationException.class, () -> compiler.compile("""
                    PIPELINE Invalid
                    SOURCE input FROM CSV "input.csv" SCHEMA (value %s)
                    OUTPUT input TO CSV "out.csv"
                    """.formatted(type)));
            assertEquals(2, failure.position().line(), failure.getMessage());
        }
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS DATE "2023-02-29" AS bad
                OUTPUT p TO CSV "out.csv"
                """, "invalid DATE");
        for (String timestamp : List.of("2024-01-01T10:00:00Z", "2024-01-01T10:00:00.1234567", "0000-01-01T10:00:00")) {
            assertInvalid("""
                    TRANSFORM p AS SELECT input COLUMNS TIMESTAMP "%s" AS bad
                    OUTPUT p TO CSV "out.csv"
                    """.formatted(timestamp), "invalid TIMESTAMP");
        }
        assertInvalid("""
                TRANSFORM p AS FILTER input WHERE DATE "2024-02-29" = "2024-02-29"
                OUTPUT p TO CSV "out.csv"
                """, "Incompatible operand types");
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS CAST(amount AS DECIMAL(38,30)) * amount * 0.01 AS bad
                OUTPUT p TO CSV "out.csv"
                """, "multiplication scale");
    }

    @Test
    void rejectsRemovedColumnAndIncompatibleTypesWithPositions() {
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS country
                TRANSFORM q AS FILTER p WHERE id > 2
                OUTPUT q TO CSV "out.csv"
                """, "Unknown column 'id'");
        assertInvalid("""
                TRANSFORM q AS FILTER input WHERE id > "two"
                OUTPUT q TO CSV "out.csv"
                """, "Column 'id' has type INTEGER. The literal has type STRING.");
    }

    @Test
    void rejectsInvalidKeysAndAggregates() {
        assertInvalid("""
                SOURCE right FROM CSV "right.csv" SCHEMA (id STRING)
                TRANSFORM j AS JOIN input WITH right ON input.id = right.id
                OUTPUT j TO CSV "out.csv"
                """, "Incompatible JOIN key types");
        assertInvalid("""
                TRANSFORM g AS GROUP input BY country AGGREGATE SUM(country) AS total
                OUTPUT g TO CSV "out.csv"
                """, "SUM requires a numeric column");
        assertInvalid("""
                TRANSFORM g AS GROUP input BY missing AGGREGATE COUNT(*) AS total
                OUTPUT g TO CSV "out.csv"
                """, "Unknown column 'missing'");
    }

    @Test
    void recordsLosslessWideningButRetainsOriginalJoinColumns() {
        var plan = compiler.compile("""
                PIPELINE Conversions
                SOURCE left FROM CSV "left.csv" SCHEMA (id INTEGER, day DATE, amount DECIMAL(8,3), code STRING(3))
                SOURCE right FROM CSV "right.csv" SCHEMA (id LONG, day TIMESTAMP, amount DECIMAL(9,2), code STRING(8))
                TRANSFORM j AS JOIN left WITH right ON left.id = right.id AND left.day = right.day
                    AND left.amount = right.amount AND left.code = right.code
                TRANSFORM f AS FILTER j WHERE day >= TIMESTAMP "2024-02-29T00:00:00"
                OUTPUT f TO CSV "out.csv"
                """);
        var join = (Plan.Join) plan.datasets().get(2);
        assertEquals(List.of(Type.LONG, Type.TIMESTAMP, Type.decimal(10, 3), Type.string(8)),
                join.keys().stream().map(Plan.JoinKey::type).toList());
        assertEquals(Type.INTEGER, join.schema().field("id").type());
        assertEquals(Type.DATE, join.schema().field("day").type());
        var comparison = (Plan.Binary) ((Plan.Filter) plan.datasets().get(3)).predicate();
        var promoted = (Plan.Cast) comparison.left();
        assertEquals(Plan.Conversion.IMPLICIT, promoted.conversion());
        assertEquals(Type.TIMESTAMP, promoted.type());
        assertInvalid("""
                SOURCE other FROM CSV "right.csv" SCHEMA (value DECIMAL(38,38))
                TRANSFORM j AS JOIN input WITH other ON input.id = other.value
                OUTPUT j TO CSV "out.csv"
                """, "Use CAST in a projection");
    }

    @Test
    void validatesFormatsAndTruncationAtTheirSyntaxLocations() {
        var plan = compiler.compile("""
                PIPELINE Formats
                SOURCE input FROM CSV "input.csv"
                  SCHEMA (day DATE FORMAT "d/M/yyyy", amount DECIMAL(10,2) FORMAT "de-DE", format STRING)
                TRANSFORM result AS SELECT input COLUMNS CAST(day AS STRING FORMAT "MM/dd/yyyy") AS day,
                    CAST(amount AS INTEGER TRUNCATE) AS whole
                OUTPUT result TO CSV "out.csv"
                """);
        var input = (Plan.Source) plan.datasets().getFirst();
        assertEquals("d/M/uuuu", ((TextFormat.Temporal) input.formats().get("day")).pattern());
        assertEquals(",", ((TextFormat.Number) input.formats().get("amount")).decimal());
        var projection = (Plan.Projection) plan.datasets().get(1);
        assertEquals(Plan.Conversion.TRUNCATE, ((Plan.Cast) projection.selections().get(1).expression()).conversion());
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS CAST(country AS DATE FORMAT "yyyy-MM") AS day
                OUTPUT p TO CSV "out.csv"
                """, "DATE format needs");
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS CAST(country AS DECIMAL FORMAT "xx-XY") AS value
                OUTPUT p TO CSV "out.csv"
                """, "Unknown numeric locale");
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS CAST(country AS LONG TRUNCATE) AS value
                OUTPUT p TO CSV "out.csv"
                """, "TRUNCATE applies");
        assertInvalid("""
                SOURCE db FROM POSTGRESQL "my_table" SCHEMA (day DATE FORMAT "dd/MM/yyyy")
                OUTPUT db TO CSV "out.csv"
                """, "Use FORMAT on a CSV or JSON column");
    }

    @Test
    void rejectsDuplicateDeclarationsAndSyntaxErrors() {
        assertInvalid("""
                SOURCE input FROM CSV "again.csv" SCHEMA (id INTEGER)
                OUTPUT input TO CSV "out.csv"
                """, "Duplicate dataset");
        assertInvalid("""
                TRANSFORM p AS SELECT input COLUMNS id, id
                OUTPUT p TO CSV "out.csv"
                """, "Duplicate column");
        assertInvalid("OUTPUT input CSV \"out.csv\"\n", "Syntax error");
    }

    private void assertInvalid(String suffix, String message) {
        var error = assertThrows(CompilationException.class, () -> compiler.compile(source + suffix));
        assertTrue(error.getMessage().contains(message), error.getMessage());
        assertTrue(error.position().line() >= 3);
        assertTrue(error.position().column() >= 1);
    }
}
