package com.etldsl.cli;

import com.etldsl.backend.Backend.BackendCompatibilityException;
import com.etldsl.backend.PgSettings;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.types.TypeValues;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.util.Objects;
import picocli.CommandLine;

final class CliDiagnostics {
    private CliDiagnostics() {}

    static int report(Exception failure, PrintWriter error, boolean debug) {
        int status = 1;
        String heading, detail, suggestion = null;
        if (failure instanceof CompilationException compilation) {
            status = 2;
            var position = compilation.position();
            heading = compilation.stage() + " error";
            if (position != null) heading += " at line " + position.line() + ", column " + position.column();
            detail = compilation.detail();
            suggestion = compilation.suggestion();
        } else if (failure instanceof BackendCompatibilityException compatibility) {
            status = 2;
            heading = "Backend compatibility error";
            detail = message(compatibility);
            suggestion = compatibility.suggestion();
        } else if (failure instanceof CommandLine.ParameterException) {
            status = 2;
            heading = "Configuration error";
            detail = message(failure);
        } else {
            var configuration = cause(failure, PgSettings.ConfigurationException.class);
            var database = cause(failure, SQLException.class);
            var conversion = cause(failure, TypeValues.ConversionFailure.class);
            detail = message(failure);
            if (configuration != null) {
                heading = "Configuration error";
            } else if (database != null) {
                heading = "PostgreSQL error";
                var state = database.getSQLState();
                if (state != null && !detail.contains("SQLSTATE " + state)) detail += "\nSQLSTATE " + state;
                if ("42501".equals(state)) {
                    suggestion = "Check that the configured PostgreSQL role has permission for this operation.";
                }
            } else if (conversion != null) {
                heading = "Data conversion error";
            } else if (failure instanceof IOException || failure instanceof UncheckedIOException) {
                heading = "Input or output error";
            } else {
                heading = "Execution error";
            }
        }
        error.println(heading);
        error.println();
        error.println(detail);
        if (suggestion != null) error.println("\nSuggestion: " + suggestion);
        if (debug) {
            error.println("\nTechnical details");
            failure.printStackTrace(error);
        }
        error.flush();
        return status;
    }

    private static String message(Throwable failure) {
        var message = Objects.toString(failure.getMessage(), failure.getClass().getSimpleName());
        int trace = message.indexOf("\n\tat ");
        return trace < 0 ? message : message.substring(0, trace);
    }

    private static <T extends Throwable> T cause(Throwable failure, Class<T> type) {
        for (var current = failure; current != null; current = current.getCause()) {
            if (type.isInstance(current)) return type.cast(current);
        }
        return null;
    }
}
