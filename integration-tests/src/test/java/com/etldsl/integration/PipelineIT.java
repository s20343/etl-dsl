package com.etldsl.integration;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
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
                        + "\" MAP (value TO id)\n", "is generated and must be omitted");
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
        assumeTrue("1".equals(System.getenv("ETL_VERIFY_PG")), "Set ETL_VERIFY_PG=1 for local PostgreSQL integration.");
        var environment = System.getenv();
        String host = environment.getOrDefault("ETL_PG_HOST", "127.0.0.1");
        String port = environment.getOrDefault("ETL_PG_PORT", "5433");
        String database = environment.getOrDefault("ETL_PG_DATABASE", "etl");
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
        var args = new ArrayList<String>();
        args.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        args.add("-Duser.timezone=Europe/Berlin");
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
        if (backend != null) args.addAll(List.of("--backend", backend, "--artifacts", temp.resolve("artifacts").toString()));
        args.addAll(List.of(options));
        var log = Files.createTempFile(temp, "cli-", ".log");
        var process = new ProcessBuilder(args).directory(temp.toFile()).redirectErrorStream(true)
                .redirectOutput(log.toFile()).start();
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("CLI timed out: " + Files.readString(log));
        }
        return new Result(process.exitValue(), Files.readString(log));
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
