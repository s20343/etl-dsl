package com.etldsl.cli;

import com.etldsl.backend.ExecutionSummary;
import com.etldsl.backend.PgSettings;
import com.etldsl.ir.Plan;
import java.io.PrintWriter;
import java.util.Locale;
import java.util.Map;

final class RunSummary {
    private RunSummary() {}

    static void print(PrintWriter out, Plan plan, String backend, ExecutionSummary summary, boolean success, long nanos) {
        out.println("Execution summary");
        out.println("Pipeline: " + plan.name());
        out.println("Backend: " + backend);
        out.println("Status: " + (success ? "SUCCESS" : "FAILED"));
        out.printf(Locale.ROOT, "Execution time: %.3f seconds%n", nanos / 1_000_000_000.0);
        counts(out, "Sources", summary.sources());
        counts(out, "Measured stages", summary.stages());
        if (!summary.quality().isEmpty()) {
            out.println("Data quality");
            summary.quality().forEach((name, quality) -> out.printf("  %s: %d accepted, %d rejected, %d skipped%n",
                    name, quality.accepted(), quality.rejected(), quality.skipped()));
        }
        out.println("Destinations");
        for (var destination : summary.destinations()) {
            var output = destination.output();
            var endpoint = output.endpoint();
            var label = endpoint.format() == Plan.Format.POSTGRESQL ? PgSettings.destinationLabel(output)
                    : endpoint.format() + " '" + endpoint.location() + "'";
            var records = destination.records();
            out.printf("  %s: %s%s%n", label, destination.publication(),
                    records == null ? "" : " (" + records + " records staged)");
        }
        out.flush();
    }

    private static void counts(PrintWriter out, String heading, Map<String, Long> counts) {
        if (counts.isEmpty()) return;
        out.println(heading);
        counts.forEach((name, records) -> out.printf("  %s: %d records%n", name, records));
    }
}
