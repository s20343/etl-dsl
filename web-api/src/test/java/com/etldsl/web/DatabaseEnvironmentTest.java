package com.etldsl.web;

import com.etldsl.backend.CredentialRedactor;
import com.etldsl.backend.PipelineApplication;
import com.etldsl.backend.RedactedOutput;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

final class DatabaseEnvironmentTest {
    @Test void exposesOnlyRoleQualifiedDatabaseConfigurationAndFiltersConsoleSecrets() {
        var credentials = new DatabaseEnvironment("PASSWORD=TEST_DB_SECRET", Map.of(
                "TEST_DB_SECRET", "test + secret", "UNRELATED_SECRET", "never exposed"));
        assertEquals(Map.of("TEST_DB_SECRET", "test + secret"), credentials.values());
        var program = """
                PIPELINE CheckedCredentials
                CONNECTION local POSTGRESQL HOST ENV "%s" PORT ENV "ETL_PG_PORT"
                    DATABASE ENV "ETL_PG_DATABASE" USER ENV "ETL_PG_USER" PASSWORD ENV "%s"
                SOURCE items FROM POSTGRESQL "items" CONNECTION local SCHEMA (id INTEGER)
                OUTPUT items TO CSV "items.csv"
                """;
        assertDoesNotThrow(() -> credentials.preflight(PipelineApplication.parse(program.formatted("ETL_PG_HOST", "TEST_DB_SECRET"))));
        assertThrows(ApiFailure.class, () -> credentials.preflight(PipelineApplication.parse(program.formatted("ETL_PG_HOST", "UNRELATED_SECRET"))));
        assertThrows(ApiFailure.class, () -> credentials.preflight(PipelineApplication.parse(program.formatted("TEST_DB_SECRET", "TEST_DB_SECRET"))));
        var redactor = new CredentialRedactor();
        credentials.addPasswordsTo(redactor);
        var bytes = new ByteArrayOutputStream();
        var console = new RedactedOutput(new PrintStream(bytes, true, StandardCharsets.UTF_8), redactor, false);
        console.stream().println("Engine reported test + secret");
        console.stream().println("URL reported test+%2B+secret");
        String output = bytes.toString(StandardCharsets.UTF_8);
        assertFalse(output.contains("test + secret"));
        assertFalse(output.contains("test+%2B+secret"));
        assertTrue(output.contains("[redacted]"));
    }
}
