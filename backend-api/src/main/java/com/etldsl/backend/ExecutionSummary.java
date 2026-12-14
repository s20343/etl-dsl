package com.etldsl.backend;

import com.etldsl.ir.Plan;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Counts recorded at execution boundaries that the backends already visit. */
public final class ExecutionSummary {
    public enum Publication { NOT_RUN, STAGING, NOT_PUBLISHED, FAILED, PUBLISHED, COMMITTED }

    public record Quality(long accepted, long rejected, long skipped) {}

    public static final class Destination {
        private final Plan.Output output;
        private Publication publication = Publication.NOT_RUN;
        private Long records;

        private Destination(Plan.Output output) { this.output = output; }

        public Plan.Output output() { return output; }
        public synchronized Publication publication() {
            return publication == Publication.STAGING ? Publication.NOT_PUBLISHED : publication;
        }
        public synchronized Long records() { return records; }
        public synchronized void started() { publication = Publication.STAGING; }
        public synchronized void added() { records = records == null ? 1L : records + 1; }
        public synchronized void staged(long count) { records = count; }
        public synchronized void published() {
            publication = output.endpoint().format() == Plan.Format.POSTGRESQL ? Publication.COMMITTED : Publication.PUBLISHED;
            if (records == null) records = 0L;
        }
        public synchronized void failed() {
            if (publication != Publication.COMMITTED && publication != Publication.PUBLISHED) publication = Publication.FAILED;
        }
    }

    private final Map<String, Long> sources = new LinkedHashMap<>();
    private final Map<String, Long> stages = new LinkedHashMap<>();
    private final Map<String, Quality> quality = new LinkedHashMap<>();
    private final List<Destination> destinations;

    public ExecutionSummary(Plan plan) {
        destinations = plan.outputs().stream().map(Destination::new).toList();
    }

    public void counted(Plan.Dataset dataset, long records) {
        if (dataset.name().startsWith("$")) return;
        var target = dataset instanceof Plan.Source ? sources : stages;
        target.put(dataset.name(), records);
    }

    public void classified(Plan.Recoverable stage, long total, long invalid) {
        if (stage instanceof Plan.Source) counted(stage, total);
        var action = stage.errors().action();
        quality.put(stage.name(), new Quality(total - invalid, action == Plan.ErrorAction.REJECT ? invalid : 0,
                action == Plan.ErrorAction.SKIP ? invalid : 0));
    }

    public Map<String, Long> sources() { return Collections.unmodifiableMap(sources); }
    public Map<String, Long> stages() { return Collections.unmodifiableMap(stages); }
    public Map<String, Quality> quality() { return Collections.unmodifiableMap(quality); }
    public List<Destination> destinations() { return destinations; }
    public Destination destination(int index) { return destinations.get(index); }
}
