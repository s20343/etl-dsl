package com.etldsl.web;

import com.etldsl.backend.Backend;
import com.etldsl.backend.ExecutionSummary;
import com.etldsl.backend.PgSettings;
import com.etldsl.backend.PipelineApplication;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.diagnostics.Position;
import com.etldsl.types.TypeValues;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import org.springframework.web.servlet.NoHandlerFoundException;
import static com.etldsl.backend.FailureDetails.cause;
import static com.etldsl.backend.FailureDetails.message;

@RestControllerAdvice
final class ApiErrors {
    private static final Pattern SQL_STATE = Pattern.compile("\\bSQLSTATE ([A-Z0-9]{5})\\b");
    private final Workspace workspace;
    private final DatabaseEnvironment database;

    ApiErrors(Workspace workspace, DatabaseEnvironment database) {
        this.workspace = workspace;
        this.database = database;
    }

    record Classified(int status, ApiModels.Diagnostic diagnostic) {}

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiModels.Failure> handle(Exception failure) {
        var classified = classify(failure, null);
        return ResponseEntity.status(classified.status()).body(new ApiModels.Failure(List.of(classified.diagnostic())));
    }

    Classified classify(Exception failure, ExecutionSummary summary) {
        if (failure instanceof ApiFailure api) return error(api.status, api.category, api.getMessage(), null, api.position, null);
        if (failure instanceof MissingServletRequestParameterException) {
            return error(400, "INVALID_REQUEST", "Supply the required query parameter.", null, null, null);
        }
        if (failure instanceof MethodArgumentNotValidException invalid) {
            String field = invalid.getBindingResult().getFieldErrors().stream().map(error -> error.getField()).findFirst().orElse("request");
            return error(400, "INVALID_REQUEST", "Check the '" + field + "' field.", null, null, null);
        }
        if (failure instanceof HttpMessageNotReadableException) {
            return error(400, "INVALID_REQUEST", "The JSON body is malformed or contains an unsupported field or value.", null, null, null);
        }
        if (failure instanceof NoResourceFoundException || failure instanceof NoHandlerFoundException) {
            return error(404, "NOT_FOUND", "This API route does not exist.", null, null, null);
        }
        if (failure instanceof HttpRequestMethodNotSupportedException) {
            return error(405, "INVALID_REQUEST", "The HTTP method is unavailable for this route.", null, null, null);
        }
        if (failure instanceof HttpMediaTypeNotAcceptableException) {
            return error(406, "INVALID_REQUEST", "The response media type is application/json.", null, null, null);
        }
        if (failure instanceof PipelineApplication.UnknownDataset) {
            return error(404, "UNKNOWN_DATASET", message(failure), "Choose a declared dataset.", null, null);
        }
        if (failure instanceof Backend.BackendCompatibilityException compatibility) {
            return error(422, "BACKEND_COMPATIBILITY", message(failure), compatibility.suggestion(), null, null);
        }

        Throwable detail = failure instanceof Backend.ExecutionFailure engine && engine.detail() != null
                ? engine.detail() : failure;
        if (failure instanceof Backend.ExecutionFailure) {
            var ruleFailure = runtimeRuleFailure(detail);
            if (ruleFailure != null) return ruleFailure;
        }
        var compilation = cause(detail, CompilationException.class);
        var sql = cause(detail, SQLException.class);
        var state = sql == null ? findState(detail) : sql.getSQLState();
        boolean failedDestination = summary != null && summary.destinations().stream()
                .anyMatch(destination -> destination.publication() == ExecutionSummary.Publication.FAILED);
        if (state != null) {
            boolean connection = state.startsWith("08") || state.startsWith("28");
            return error(connection ? 503 : 422,
                    connection ? "DATABASE_CONNECTION" : failedDestination ? "DESTINATION_FAILURE" : "DATABASE_ERROR",
                    connection ? "PostgreSQL connection or authentication failed." : "PostgreSQL rejected the operation.",
                    state.equals("42501") ? "Check the permissions of the configured database role."
                            : connection ? "Check the server-side PostgreSQL configuration." : null,
                    compilation == null ? null : compilation.position(), state);
        }
        if (cause(detail, PgSettings.ConfigurationException.class) != null) {
            return error(503, "DATABASE_CONFIGURATION", "The configured PostgreSQL connection is incomplete or invalid.",
                    "Check the server-side PostgreSQL variables.", compilation == null ? null : compilation.position(), null);
        }
        if (compilation != null) {
            var category = compilation.stage().equals("Syntax") ? "DSL_SYNTAX"
                    : compilation.stage().equals("Configuration") || compilation.detail().startsWith("Parameter '")
                    || compilation.detail().startsWith("Missing required parameter '")
                    || compilation.detail().startsWith("Default for parameter '") ? "INVALID_PARAMETER" : "DSL_SEMANTIC";
            var explanation = compilation.detail().replaceAll(" Use --param [^\\n]+", "");
            var suggestion = category.equals("INVALID_PARAMETER") ? "Check the pipeline parameter values in parameters."
                    : compilation.suggestion();
            return error(422, category, explanation, suggestion, compilation.position(), null);
        }
        if (failedDestination) {
            return error(422, "DESTINATION_FAILURE", "A destination could not be published.",
                    "Check the destination outcome and its write permissions or constraints.", null, null);
        }
        var threshold = messageContaining(detail, "exceeded MAX ERRORS");
        if (threshold != null) return error(422, "QUALITY_THRESHOLD", threshold, null, null, null);
        var conversion = cause(detail, TypeValues.ConversionFailure.class);
        var conversionDetail = messageContaining(detail, "Invalid text for ", "numeric overflow for ",
                "would lose ", "invalid BOOLEAN", "string truncation", "precision loss");
        if (conversion != null || conversionDetail != null) {
            return error(422, "DATA_CONVERSION", conversion != null ? message(conversion) : conversionDetail, null, null, null);
        }
        var validation = messageContaining(detail, "Validation '", "Validation rule '");
        if (validation != null) return error(422, "DATA_VALIDATION", validation, null, null, null);
        if (cause(detail, IOException.class) != null || cause(detail, UncheckedIOException.class) != null) {
            var collision = messageContaining(detail, "output would replace an input", "output matches an input selection",
                    "File outputs share the same path");
            if (collision != null) {
                return error(422, "DESTINATION_FAILURE", collision, "Choose a distinct output file.", null, null);
            }
            return error(422, "INPUT_OUTPUT", "A workspace file could not be read or written.",
                    "Check the input format, files and access permissions.", null, null);
        }
        if (failure instanceof Backend.ExecutionFailure) {
            return error(422, "EXECUTION_FAILURE", "The selected pipeline could not finish.", null, null, null);
        }
        org.slf4j.LoggerFactory.getLogger(ApiErrors.class).error("Unhandled pipeline API failure ({})", failure.getClass().getName());
        return error(500, "INTERNAL_ERROR", "The server could not complete this request.", null, null, null);
    }

    private Classified runtimeRuleFailure(Throwable detail) {
        for (var current = detail; current != null; current = current.getCause()) {
            String reason = message(current);
            // These are the DSL failure messages from Plan.Lookup and Plan.Validate.
            if (reason.startsWith("LOOKUP '")) return error(422, "LOOKUP_FAILURE", reason, null, null, null);
            if (reason.startsWith("VALIDATE '")) return error(422, "DATA_VALIDATION", reason, null, null, null);
        }
        return null;
    }

    private String findState(Throwable detail) {
        for (var current = detail; current != null; current = current.getCause()) {
            var state = SQL_STATE.matcher(message(current));
            if (state.find()) return state.group(1);
        }
        return null;
    }

    private String messageContaining(Throwable failure, String... fragments) {
        for (var current = failure; current != null; current = current.getCause()) {
            String detail = message(current);
            for (String line : detail.lines().toList()) {
                for (String fragment : fragments) if (line.contains(fragment)) return line;
            }
        }
        return null;
    }

    private Classified error(int status, String category, String message, String suggestion, Position position, String sqlState) {
        return new Classified(status, new ApiModels.Diagnostic(category, clean(message), clean(suggestion),
                position == null ? null : position.line(), position == null ? null : position.column(), sqlState));
    }

    String clean(String text) {
        if (text == null) return null;
        var redacted = database.redactor().redact(text.replace(workspace.root().toString(), "[workspace]")
                .replace(workspace.root().toString().replace('\\', '/'), "[workspace]"));
        return redacted.length() > 1500 ? redacted.substring(0, 1500) : redacted;
    }
}
