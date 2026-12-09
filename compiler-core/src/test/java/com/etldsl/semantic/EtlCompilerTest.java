package com.etldsl.semantic;

import static org.junit.jupiter.api.Assertions.*;

import com.etldsl.diagnostics.CompilationException;
import com.etldsl.ir.Plan;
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
    void propagatesProjectionAndAggregationSchemas() {
        var plan = compiler.compile(source + """
                TRANSFORM p AS SELECT input COLUMNS country, amount * 2 + 5 AS net
                TRANSFORM g AS GROUP p BY country AGGREGATE SUM(net) AS revenue, COUNT(*) AS volume
                OUTPUT g TO CSV "out.csv"
                """);
        var schema = plan.outputs().getFirst().schema();
        assertEquals(List.of("country", "revenue", "volume"), schema.names());
        assertEquals(Type.DECIMAL, schema.field("revenue").type());
        assertEquals(Type.LONG, schema.field("volume").type());
        var projection = (Plan.Projection) plan.datasets().get(1);
        var addition = (Plan.Binary) projection.selections().get(1).expression();
        assertEquals("+", addition.operator());
        assertEquals("*", ((Plan.Binary) addition.left()).operator());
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
                SOURCE right FROM CSV "right.csv" SCHEMA (id LONG)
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
