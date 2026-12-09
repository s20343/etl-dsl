package com.etldsl.integration;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.commons.csv.CSVFormat;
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
                    CAST(2147483647.9 AS INTEGER) AS truncated_max
                OUTPUT stats TO CSV "stats.csv"
                OUTPUT global_stats TO CSV "global.csv"
                OUTPUT none TO CSV "none.csv"
                OUTPUT precision_check TO CSV "precise.csv"
                """);
        for (String backend : BACKENDS) {
            assertSuccess(cli("run", file, backend));
            assertCsv(temp.resolve("stats.csv"), List.of("area", "average_amount", "non_null", "all_rows"),
                    List.of(1, 2, 3), List.of(List.of("N", "1.50000002", "2", "3"), List.of("", "4.5", "1", "1"),
                            List.of("n", "2.5", "1", "1"), List.of("a,b", "1.5", "1", "1")));
            assertCsv(temp.resolve("global.csv"), List.of("total", "average_amount", "count_rows"),
                    List.of(0, 1, 2), List.of(List.of("", "", "0")));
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
    void postgresRoundTripMatchesExpectedAndAppends() throws Exception {
        assumeTrue("1".equals(System.getenv("ETL_VERIFY_PG")), "Set ETL_VERIFY_PG=1 for local PostgreSQL integration.");
        var environment = System.getenv();
        String host = environment.getOrDefault("ETL_PG_HOST", "127.0.0.1");
        String port = environment.getOrDefault("ETL_PG_PORT", "5433");
        String database = environment.getOrDefault("ETL_PG_DATABASE", "etl");
        var properties = new Properties();
        properties.setProperty("user", environment.getOrDefault("ETL_PG_USER", "etl"));
        properties.setProperty("password", environment.getOrDefault("ETL_PG_PASSWORD", ""));
        var url = "jdbc:postgresql://" + host + ":" + port + "/" + database;
        String schema = "etl_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(url, properties); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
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
            } finally {
                sql.execute("DROP SCHEMA " + schema + " CASCADE");
            }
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

    private Result cli(String operation, Path source, String backend) throws Exception {
        var args = new ArrayList<String>();
        args.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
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
             var parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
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
        return value.isEmpty() ? value : new BigDecimal(value).stripTrailingZeros().toPlainString();
    }

    private Map<List<String>, Long> multiset(List<List<String>> rows) {
        var counts = new HashMap<List<String>, Long>();
        rows.forEach(row -> counts.merge(row, 1L, Long::sum));
        return counts;
    }
}
