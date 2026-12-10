package com.etldsl.semantic;

import static org.junit.jupiter.api.Assertions.*;

import com.etldsl.diagnostics.CompilationException;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import java.util.List;
import org.junit.jupiter.api.Test;

class EtlCompilerTest {
    private final EtlCompiler compiler = new EtlCompiler();
    private final String source = """
            PIPELINE sample
            SOURCE input FROM CSV "input.csv" SCHEMA (id INTEGER, amount DECIMAL, country STRING)
            """;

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
                """, "Use FORMAT on a CSV column");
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
