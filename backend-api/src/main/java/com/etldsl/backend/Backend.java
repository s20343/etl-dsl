package com.etldsl.backend;

import com.etldsl.ir.Plan;
import java.nio.file.Path;
import java.util.List;

public interface Backend {
    String name();
    void run(Plan plan, ExecutionContext context) throws Exception;

    default void run(Plan plan, ExecutionContext context, ExecutionSummary summary) throws Exception {
        run(plan, context);
    }

    List<Object[]> preview(Plan plan, ExecutionContext context, Plan.Dataset selected, int limit) throws Exception;

    /** Checks declared capabilities without starting a runtime or writing destinations. */
    default void validatePlan(Plan plan) {}

    default NativeCompiler nativeCompiler() {
        if (this instanceof NativeCompiler compiler) return compiler;
        throw new BackendCompatibilityException(name(), "native pipeline export",
                "Use --backend hop for compile, or use run with the selected backend.");
    }

    final class BackendCompatibilityException extends RuntimeException {
        private final String suggestion;

        public BackendCompatibilityException(String backend, String feature, String suggestion) {
            super("Backend '" + backend + "' does not support " + feature + ".");
            this.suggestion = suggestion;
        }

        public String suggestion() { return suggestion; }
    }

    /** Engine failure with diagnostic details captured from the active run. */
    final class ExecutionFailure extends IllegalStateException {
        private final Throwable detail;
        public ExecutionFailure(String message, Throwable detail) {
            super(message);
            this.detail = detail;
        }
        public Throwable detail() { return detail; }
    }

    interface NativeCompiler extends Backend {
        Path compile(Plan plan, ExecutionContext context) throws Exception;
    }
}
