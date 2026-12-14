package com.etldsl.hop;

import com.etldsl.backend.CsvRecords;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.FileRows;
import com.etldsl.backend.PgSettings;
import com.etldsl.backend.RowConversions;
import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.groupby.Aggregation;
import org.apache.hop.pipeline.transforms.groupby.GroupByMeta;
import org.apache.hop.pipeline.transforms.groupby.GroupingField;
import org.apache.hop.pipeline.transforms.javafilter.JavaFilterMeta;
import org.apache.hop.pipeline.transforms.mergejoin.MergeJoinMeta;
import org.apache.hop.pipeline.transforms.selectvalues.SelectField;
import org.apache.hop.pipeline.transforms.selectvalues.SelectOptions;
import org.apache.hop.pipeline.transforms.selectvalues.SelectValuesMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.apache.hop.pipeline.transforms.tableinput.TableInputField;
import org.apache.hop.pipeline.transforms.tableinput.TableInputMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.pipeline.transforms.userdefinedjavaclass.UserDefinedJavaClassDef;
import org.apache.hop.pipeline.transforms.userdefinedjavaclass.UserDefinedJavaClassMeta;

final class HopPipelineBuilder {
    private static final String LOOKUP_MATCHES = "__etl_lookup_matches_";
    private static final List<String> ROW_ERROR = List.of("__etl_error_item_", "__etl_error_category_", "__etl_error_reason_");
    private static final String QUALITY_TOTAL = "__etl_quality_total_";
    private static final String QUALITY_INVALID = "__etl_quality_invalid_";
    private final Plan plan;
    private final ExecutionContext context;
    private final Map<String, Plan.Dataset> datasets;
    private final Map<String, Classified> classifications = new HashMap<>();
    private final Map<String, Measurement> measurements = new LinkedHashMap<>();
    private final PipelineMeta pipeline = new PipelineMeta();
    private int stepNumber;
    private int destinationIndex;

    HopPipelineBuilder(Plan plan, ExecutionContext context) {
        this.plan = plan;
        this.context = context;
        this.datasets = plan.datasets().stream().collect(Collectors.toMap(Plan.Dataset::name, dataset -> dataset));
    }

    PipelineMeta build() {
        pipeline.setName(plan.name());
        for (var output : plan.outputs()) {
            // Independent branches avoid an upstream row buffer blocking both inputs of a merge.
            var input = dataset(output.dataset());
            switch (output.endpoint().format()) {
                case CSV -> csvOutput(input, output);
                case POSTGRESQL -> tableOutput(input, output);
                case JSON -> jsonOutput(input, output);
            }
        }
        pipeline.lookupReferencesAfterLoading();
        return pipeline;
    }

    record PreviewGraph(PipelineMeta pipeline, String sink) {}

    PreviewGraph buildPreview(Plan.Dataset selected) {
        pipeline.setName(plan.name());
        var input = dataset(selected.name());
        var sink = javaClass("Preview " + selected.name(), "PreviewSink", """
                public boolean processRow() throws HopException {
                    if (getRow() != null) return true;
                    setOutputDone();
                    return false;
                }
                """, List.of(), input);
        pipeline.lookupReferencesAfterLoading();
        return new PreviewGraph(pipeline, sink.getName());
    }

    private TransformMeta dataset(String name) {
        var dataset = datasets.get(name);
        if (dataset instanceof Plan.Recoverable stage && stage.errors().recovers()) return classifiedView(stage, stage);
        var transform = switch (dataset) {
            case Plan.Rejected rejected -> classifiedView((Plan.Recoverable) datasets.get(rejected.owner()), rejected);
            case Plan.Quality quality -> quality(quality);
            case Plan.Profile profile -> profile(profile);
            case Plan.Source source -> source.endpoint().format() == Plan.Format.JSON || source.endpoint().multipleFiles()
                    ? classifiedView(source, source) : source(source);
            case Plan.Filter filter -> filter(filter);
            case Plan.Validate validation -> validate(validation);
            case Plan.Projection projection -> projection(projection);
            case Plan.Distinct distinct -> distinct(distinct);
            case Plan.Deduplicate dedup -> deduplicate(dedup);
            case Plan.Union union -> union(union);
            case Plan.Sort sort -> ordered(sort);
            case Plan.Limit limit -> limit(limit);
            case Plan.Join join -> join(join);
            case Plan.Lookup lookup -> lookup(lookup);
            case Plan.Group group -> group(group);
        };
        measurements.putIfAbsent(name, new Measurement(dataset, transform, null));
        return transform;
    }

    record Measurement(Plan.Dataset dataset, TransformMeta transform, String reasonColumn) {}

    List<Measurement> measurements() { return List.copyOf(measurements.values()); }

    private record Classified(TransformMeta rows, List<String> original, List<String> valid) {}
    private record ConversionColumn(String value, RowConversions.Spec spec) {}

    private TransformMeta classifiedView(Plan.Recoverable stage, Plan.Dataset view) {
        var classified = classification(stage);
        var input = bufferedView(stage, view.name(), classified.rows());
        String condition = ROW_ERROR.getLast() + " == null";
        if (view instanceof Plan.Rejected) {
            var extra = new HopExpressions(List.of(), "__etl_rejected_");
            var source = stage instanceof Plan.Source ? stage.name() : stage.inputs().getFirst();
            var selected = new ArrayList<>(classified.original());
            selected.add(extra.add(Type.STRING, HopExpressions.string(source)));
            selected.add(extra.add(Type.STRING, HopExpressions.string(stage.name())));
            selected.addAll(ROW_ERROR);
            input = calculate("Rejection details " + view.name(), extra, input);
            input = filterRows(view.name(), input, "!(" + condition + ")", selected);
            return select("Rejected schema " + view.name(), input, selected, physical(view.schema()));
        }
        input = filterRows(view.name(), input, condition, classified.valid());
        return select("Accepted schema " + view.name(), input, classified.valid(), physical(view.schema()));
    }

    private boolean sharesClassification(Plan.Recoverable stage) {
        return stage.errors().threshold() != null || stage.errors().action() == Plan.ErrorAction.REJECT || plan.datasets().stream()
                .anyMatch(dataset -> dataset instanceof Plan.Quality quality && quality.owner().equals(stage.name()));
    }

    private Classified classification(Plan.Recoverable stage) {
        var classified = classifications.get(stage.name());
        if (classified == null) {
            classified = classify(stage);
            if (stage.errors().recovers()) {
                measurements.putIfAbsent(stage.name(), new Measurement(stage, classified.rows(), ROW_ERROR.getLast()));
            }
            var threshold = stage.errors().threshold();
            if (threshold != null) {
                var meta = new GroupByMeta();
                meta.setDefault();
                meta.setPassAllRows(true);
                meta.setAggregations(qualityCounts());
                var totals = add("Count errors " + stage.name(), meta, classified.rows());
                var formulas = new HopExpressions(List.of(), "__etl_threshold_");
                formulas.add(Type.BOOLEAN, "Boolean.valueOf(com.etldsl.backend.QualityMetrics.check("
                        + HopExpressions.string(stage.name()) + ", " + QUALITY_INVALID + ", " + QUALITY_TOTAL + ", "
                        + HopExpressions.string(threshold.limit().toPlainString()) + ", " + threshold.percent() + "))");
                classified = new Classified(calculate("Enforce MAX ERRORS " + stage.name(), formulas, totals),
                        classified.original(), classified.valid());
            }
            if (sharesClassification(stage)) {
                classified.rows().setDistributes(false);
                classifications.put(stage.name(), classified);
            }
        }
        return classified;
    }

    private TransformMeta bufferedView(Plan.Recoverable stage, String name, TransformMeta input) {
        // Drain each copy before emitting rows so blocking consumers cannot stall their siblings.
        return sharesClassification(stage) ? sort("Buffer " + name, input, List.of(ROW_ERROR.getLast())) : input;
    }

    private List<Aggregation> qualityCounts() {
        return List.of(aggregate(QUALITY_TOTAL, null, Aggregation.TYPE_GROUP_COUNT_ANY),
                aggregate(QUALITY_INVALID, ROW_ERROR.getLast(), Aggregation.TYPE_GROUP_COUNT_ALL));
    }

    private TransformMeta quality(Plan.Quality quality) {
        var stage = (Plan.Recoverable) datasets.get(quality.owner());
        var input = bufferedView(stage, quality.name(), classification(stage).rows());
        var formulas = new HopExpressions(List.of(), "__etl_quality_");
        var label = formulas.add(Type.STRING, HopExpressions.string(stage.name()));
        List<String> fields;
        if (quality.breakdown() == Plan.QualityBreakdown.SUMMARY) {
            input = groupRows(quality.name(), input, List.of(), qualityCounts());
            var accepted = formulas.add(Type.LONG, "Long.valueOf(" + QUALITY_TOTAL + " - " + QUALITY_INVALID + ")");
            boolean skip = stage.errors().action() == Plan.ErrorAction.SKIP;
            var skipped = formulas.add(Type.LONG, skip ? QUALITY_INVALID : "0L");
            var rejected = formulas.add(Type.LONG, skip ? "0L" : QUALITY_INVALID);
            var helper = "com.etldsl.backend.QualityMetrics.percent";
            var acceptance = formulas.add(Plan.PERCENTAGE, helper + "(" + accepted + ", " + QUALITY_TOTAL + ")");
            var errors = formulas.add(Plan.PERCENTAGE, helper + "(" + QUALITY_INVALID + ", " + QUALITY_TOTAL + ")");
            fields = List.of(label, QUALITY_TOTAL, accepted, QUALITY_INVALID, skipped, rejected, acceptance, errors);
        } else {
            var key = ROW_ERROR.get(quality.breakdown() == Plan.QualityBreakdown.RULE ? 0 : 1);
            input = filterRows(quality.name(), input, key + " != null", List.of(key));
            input = groupRows(quality.name(), sort(quality.name(), input, List.of(key)), List.of(key),
                    List.of(aggregate(QUALITY_INVALID, null, Aggregation.TYPE_GROUP_COUNT_ANY)));
            fields = List.of(label, key, QUALITY_INVALID);
        }
        return select("Quality schema " + quality.name(), calculate("Metrics " + quality.name(), formulas, input),
                fields, physical(quality.schema()));
    }

    private Classified classify(Plan.Recoverable stage) {
        return switch (stage) {
            case Plan.Source source -> {
                if (source.endpoint().format() == Plan.Format.JSON || source.endpoint().multipleFiles()) {
                    yield classifiedFileInput(source);
                }
                boolean includeRaw = !source.endpoint().csv().nullValues().isEmpty();
                var fields = physical(source.schema());
                var from = new ArrayList<>(source.schema().names());
                var to = new ArrayList<>(fields);
                if (includeRaw) {
                    var normalized = names(fields.size(), CsvRecords::normalizedColumn);
                    from.addAll(normalized);
                    to.addAll(normalized);
                }
                var raw = select("Raw " + source.name(), csvInput(source, includeRaw), from, to);
                var columns = IntStream.range(0, fields.size()).mapToObj(index -> {
                    var field = source.schema().fields().get(index);
                    var operand = includeRaw ? CsvRecords.normalizedColumn(index) : fields.get(index);
                    return new ConversionColumn(operand, RowConversions.sourceSpec(source, field));
                }).toList();
                yield classifyConversions(source.name(), raw, fields, columns);
            }
            case Plan.Projection projection -> {
                var input = dataset(projection.input());
                var schema = datasets.get(projection.input()).schema();
                var formulas = new HopExpressions(schema.names());
                var columns = projection.selections().stream().map(selection -> {
                    if (selection.expression() instanceof Plan.Cast cast && cast.conversion() != Plan.Conversion.IMPLICIT) {
                        var text = formulas.cast(formulas.expression(cast.operand()), cast.operand().type(), Type.STRING);
                        return new ConversionColumn(text, new RowConversions.Spec(selection.name(), cast.operand().type(), cast.type(),
                                cast.conversion() == Plan.Conversion.TRUNCATE, cast.format(), cast.label()));
                    }
                    var expression = selection.expression();
                    return new ConversionColumn(formulas.add(expression.type(), formulas.expression(expression)), null);
                }).toList();
                yield classifyConversions(projection.name(), calculate("Conversion inputs " + projection.name(), formulas, input),
                        physical(schema), columns);
            }
            case Plan.Validate validation -> classifyValidation(validation);
        };
    }

    private Classified classifyConversions(String name, TransformMeta input, List<String> original, List<ConversionColumn> columns) {
        var conversions = columns.stream().filter(column -> column.spec() != null).toList();
        var specs = conversions.stream().map(column -> conversionSpec(column.spec())).collect(Collectors.joining(", "));
        var operands = conversions.stream().map(column -> HopExpressions.string(column.value())).collect(Collectors.joining(", "));
        var valid = new ArrayList<String>();
        var fields = new ArrayList<UserDefinedJavaClassMeta.FieldInfo>();
        for (var column : columns) {
            if (column.spec() == null) {
                valid.add(column.value());
            } else {
                var field = "__etl_converted_" + fields.size() + "_";
                valid.add(field);
                fields.add(javaField(field, column.spec().to()));
            }
        }
        ROW_ERROR.forEach(field -> fields.add(javaField(field, Type.STRING)));
        var code = """
                private final com.etldsl.backend.RowConversions.Spec[] conversions = {%s};
                private final String[] operands = {%s};
                private int[] indexes;
                public boolean processRow() throws HopException {
                    Object[] row = getRow();
                    if (row == null) {
                        setOutputDone();
                        return false;
                    }
                    if (indexes == null) {
                        indexes = new int[operands.length];
                        for (int i = 0; i < operands.length; i++) indexes[i] = getInputRowMeta().indexOfValue(operands[i]);
                    }
                    String[] values = new String[operands.length];
                    for (int i = 0; i < operands.length; i++) values[i] = (String) row[indexes[i]];
                    Object[] result = com.etldsl.backend.RowConversions.classify(values, conversions);
                    int size = getInputRowMeta().size();
                    Object[] output = createOutputRow(row, size + result.length);
                    System.arraycopy(result, 0, output, size, result.length);
                    putRow(data.outputRowMeta, output);
                    return true;
                }
                """.formatted(specs, operands);
        return new Classified(javaClass("Classify " + name, "ClassifyConversions", code, fields, input), original, valid);
    }

    private String conversionSpec(RowConversions.Spec spec) {
        String format = spec.format() == null ? "null" : HopExpressions.string(spec.format().spec());
        return "com.etldsl.backend.RowConversions.spec(" + HopExpressions.string(spec.item()) + ", "
                + javaType(spec.from()) + ", " + javaType(spec.to()) + ", " + spec.truncate() + ", "
                + format + ", " + HopExpressions.string(spec.label()) + ")";
    }

    private String javaType(Type type) {
        return "new com.etldsl.types.Type(com.etldsl.types.Type.Kind." + type.kind()
                + ", " + type.precision() + ", " + type.scale() + ", " + type.length() + ")";
    }

    private Classified classifyValidation(Plan.Validate validation) {
        var original = physical(validation.schema());
        var init = new HopExpressions(List.of());
        var from = new ArrayList<>(original);
        var fields = new ArrayList<>(original);
        ROW_ERROR.forEach(field -> from.add(init.add(Type.STRING, "(String) null")));
        fields.addAll(ROW_ERROR);
        var input = select("Validation state " + validation.name(),
                calculate("Begin " + validation.name(), init, dataset(validation.input())), from, fields);
        for (var rule : validation.rules()) {
            if (rule instanceof Plan.Unique unique) {
                input = classifyUnique(validation, unique, input, original);
            } else {
                var formulas = new HopExpressions(validation.schema().names());
                var selected = new ArrayList<>(original);
                selected.addAll(formulas.firstDiagnostic(rule, ROW_ERROR));
                input = select("Rule result " + rule.name(), calculate("Check " + rule.name(), formulas, input), selected, fields);
            }
        }
        return new Classified(input, original, original);
    }

    private TransformMeta classifyUnique(Plan.Validate validation, Plan.Unique rule, TransformMeta input, List<String> original) {
        var indexes = rule.keys().stream().map(key -> validation.schema().names().indexOf(key)).toList();
        var sorted = sort("Validation keys " + rule.name(), input, indexes.stream().map(original::get).toList());
        var code = """
                private final int[] keys = %s;
                private final int item = %d;
                private Object[] previous;
                private boolean wasDuplicate;
                public boolean processRow() throws HopException {
                    if (previous == null) previous = getRow();
                    if (previous == null) {
                        setOutputDone();
                        return false;
                    }
                    Object[] next = getRow();
                    boolean duplicatesNext = next != null && getInputRowMeta().compare(previous, next, keys) == 0;
                    if ((wasDuplicate || duplicatesNext) && previous[item + 2] == null) {
                        previous[item] = %s;
                        previous[item + 1] = "DUPLICATE_KEY";
                        previous[item + 2] = %s;
                    }
                    putRow(data.outputRowMeta, previous);
                    wasDuplicate = duplicatesNext;
                    previous = next;
                    if (next != null) return true;
                    setOutputDone();
                    return false;
                }
                """.formatted("new int[]{" + indexes.stream().map(String::valueOf).collect(Collectors.joining(",")) + "}",
                original.size(), HopExpressions.string(rule.name()), HopExpressions.string(rule.explain(rule.reason())));
        return javaClass("Check " + rule.name(), "ClassifyUnique", code, List.of(), sorted);
    }

    private UserDefinedJavaClassMeta.FieldInfo javaField(String name, Type type) {
        return new UserDefinedJavaClassMeta.FieldInfo(name, HopExpressions.valueType(type), -1, -1);
    }

    private TransformMeta javaClass(String label, String name, String code,
                                    List<UserDefinedJavaClassMeta.FieldInfo> fields, TransformMeta... inputs) {
        var meta = new UserDefinedJavaClassMeta();
        meta.setDefault();
        meta.replaceDefinitions(List.of(new UserDefinedJavaClassDef(UserDefinedJavaClassDef.ClassType.TRANSFORM_CLASS, name, code)));
        meta.setFieldInfo(fields);
        return add(label, meta, inputs);
    }

    static String field(int index) {
        return "__etl_field_" + index + "_";
    }

    private TransformMeta source(Plan.Source source) {
        boolean csv = source.endpoint().format() == Plan.Format.CSV;
        var raw = csv ? csvInput(source, false) : tableInput(source);
        var rawNames = names(source.schema().fields().size(), index -> "__etl_raw_" + index + "_");
        raw = select("Read fields " + source.name(), raw, source.schema().names(), rawNames);
        var formulas = new HopExpressions(List.of());
        var outputNames = new ArrayList<String>();
        for (int i = 0; i < rawNames.size(); i++) {
            var column = source.schema().fields().get(i);
            var type = column.type();
            String input = rawNames.get(i);
            if (csv || PgSettings.readsAsText(type)) {
                input = formulas.cast(input, Type.STRING, type, false, source.formats().get(column.name()),
                        source.name() + "." + column.name());
            }
            outputNames.add(input);
        }
        var typed = calculate("Normalize " + source.name(), formulas, raw);
        return select("Schema " + source.name(), typed, outputNames, physical(source.schema()));
    }

    private TransformMeta csvInput(Plan.Source source, boolean includeRaw) {
        var meta = new UserDefinedJavaClassMeta();
        meta.setDefault();
        var header = source.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var path = HopExpressions.string(context.filePath(source.endpoint()).toString());
        var code = """
                private com.etldsl.backend.CsvRecords records;

                public boolean processRow() throws HopException {
                    try {
                        if (records == null) {
                            if (!"Y".equalsIgnoreCase(System.getProperty("HOP_EMPTY_STRING_DIFFERS_FROM_NULL"))) {
                                throw new HopException("Start Hop with -DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y.");
                            }
                            records = new com.etldsl.backend.CsvRecords(java.nio.file.Paths.get(%s),
                                java.util.Arrays.asList(new String[]{%s}), %s);
                        }
                        if (!records.hasNext()) {
                            setOutputDone();
                            return false;
                        }
                        Object[] row = records.%s();
                        incrementLinesInput();
                        putRow(data.outputRowMeta, row);
                        return true;
                    } catch (java.io.IOException failure) {
                        throw new HopException(failure.getMessage(), failure);
                    } catch (java.io.UncheckedIOException failure) {
                        throw new HopException(failure.getMessage(), failure);
                    }
                }

                public void dispose() {
                    try {
                        if (records != null) records.close();
                    } catch (java.io.IOException failure) {
                        logError("Closing CSV input failed.", failure);
                    } finally {
                        super.dispose();
                    }
                }
                """.formatted(path, header, csvOptions(source.endpoint().csv()), includeRaw ? "nextWithRaw" : "next");
        meta.replaceDefinitions(List.of(new UserDefinedJavaClassDef(
                UserDefinedJavaClassDef.ClassType.TRANSFORM_CLASS, "ReadCsv", code)));
        var fields = new ArrayList<>(source.schema().names());
        if (includeRaw) fields.addAll(names(fields.size(), CsvRecords::normalizedColumn));
        meta.setFieldInfo(fields.stream().map(name -> javaField(name, Type.STRING)).toList());
        return add("CSV " + source.name(), meta);
    }

    private Classified classifiedFileInput(Plan.Source source) {
        var original = physical(source.schema());
        var valid = names(original.size(), FileRows::convertedColumn);
        var fields = new ArrayList<UserDefinedJavaClassMeta.FieldInfo>();
        original.forEach(name -> fields.add(javaField(name, Type.STRING)));
        for (int i = 0; i < valid.size(); i++) {
            fields.add(javaField(valid.get(i), source.schema().fields().get(i).type()));
        }
        ROW_ERROR.forEach(name -> fields.add(javaField(name, Type.STRING)));
        var specs = source.schema().fields().stream().map(field -> conversionSpec(RowConversions.sourceSpec(source, field)))
                .collect(Collectors.joining(", "));
        var paths = context.inputPaths(source.endpoint()).stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var pathList = "java.util.Arrays.asList(new String[]{" + paths + "})";
        var conversions = "new com.etldsl.backend.RowConversions.Spec[]{" + specs + "}";
        var endpoint = source.endpoint();
        var arguments = endpoint.format() == Plan.Format.JSON
                ? "json(" + pathList + ", " + endpoint.multipleFiles() + ", " + conversions
                : "csv(" + pathList + ", " + conversions + ", " + csvOptions(endpoint.csv());
        var code = """
                private com.etldsl.backend.FileRows records;
                public boolean processRow() throws HopException {
                    try {
                        if (records == null) {
                            if (!"Y".equalsIgnoreCase(System.getProperty("HOP_EMPTY_STRING_DIFFERS_FROM_NULL"))) {
                                throw new HopException("Start Hop with -DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y.");
                            }
                            records = com.etldsl.backend.FileRows.%s, %s);
                        }
                        if (!records.hasNext()) {
                            setOutputDone();
                            return false;
                        }
                        incrementLinesInput();
                        putRow(data.outputRowMeta, records.next());
                        return true;
                    } catch (Exception failure) {
                        throw new HopException(failure.getMessage(), failure);
                    }
                }
                public void dispose() {
                    try {
                        if (records != null) records.close();
                    } catch (java.io.IOException failure) {
                        logError("Closing file input failed.", failure);
                    } finally {
                        super.dispose();
                    }
                }
                """.formatted(arguments, !source.errors().recovers());
        return new Classified(javaClass(endpoint.format() + " " + source.name(), "ReadFiles", code, fields), original, valid);
    }

    private String csvOptions(CsvOptions options) {
        var markers = options.nullValues().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        return "new com.etldsl.ir.CsvOptions(" + HopExpressions.string(options.delimiter()) + ", " + options.header()
                + ", " + HopExpressions.string(options.encoding()) + ", java.util.Arrays.asList(new String[]{" + markers + "}))";
    }

    private TransformMeta tableInput(Plan.Source source) {
        if (source.endpoint().query() || source.endpoint().connection() != null) return jdbcInput(source);
        var meta = new TableInputMeta();
        meta.setDefault();
        meta.setConnection(HopBackend.CONNECTION);
        meta.setUseNamedParameters(false);
        meta.setSql(PgSettings.readQuery(source));
        meta.setSpecifyFields(true);
        meta.setFields(source.schema().fields().stream().map(column -> {
            var field = new TableInputField();
            field.setName(column.name());
            field.setType(PgSettings.readsAsText(column.type()) ? IValueMeta.TYPE_STRING : HopExpressions.valueType(column.type()));
            field.setLength(-1);
            field.setPrecision(-1);
            return field;
        }).toList());
        return add("PostgreSQL " + source.name(), meta);
    }

    private TransformMeta jdbcInput(Plan.Source source) {
        var names = source.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var types = source.schema().fields().stream().map(field -> javaType(field.type())).collect(Collectors.joining(", "));
        var code = """
                private com.etldsl.backend.PgRead rows;
                %s
                public boolean processRow() throws HopException {
                    try {
                        if (rows == null) rows = com.etldsl.backend.PgRead.%s(%s, %s,
                            new String[]{%s}, new com.etldsl.types.Type[]{%s});
                        Object[] row = rows.next();
                        if (row == null) {
                            setOutputDone();
                            return false;
                        }
                        incrementLinesInput();
                        putRow(data.outputRowMeta, row);
                        return true;
                    } catch (Exception failure) {
                        throw new HopException(failure.getMessage(), failure);
                    }
                }
                public void dispose() {
                    try {
                        if (rows != null) rows.close();
                    } catch (java.sql.SQLException failure) {
                        logError("Closing PostgreSQL source failed.", failure);
                    } finally {
                        super.dispose();
                    }
                }
                """.formatted(source.endpoint().connection() == null ? "" : namedPostgres(source.endpoint().connection()),
                source.endpoint().query() ? "openQuery" : "open",
                source.endpoint().connection() == null ? "com.etldsl.backend.PgSettings.fromEnvironment(System.getenv())" : "namedPostgres()",
                (source.endpoint().query() ? HopExpressions.string(source.name()) + ", " : "")
                        + HopExpressions.string(source.endpoint().location()), names, types);
        var fields = source.schema().fields().stream().map(field -> javaField(field.name(),
                PgSettings.readsAsText(field.type()) ? Type.STRING : field.type())).toList();
        return javaClass("PostgreSQL " + source.name(), "ReadPostgres", code, fields);
    }

    private String namedPostgres(Plan.PgConnection reference) {
        return """
                private com.etldsl.backend.PgSettings namedPostgres() throws Exception {
                    org.apache.hop.core.database.DatabaseMeta connection = (org.apache.hop.core.database.DatabaseMeta)
                        getPipeline().getMetadataProvider().getSerializer(org.apache.hop.core.database.DatabaseMeta.class).load(%s);
                    if (connection == null) throw new HopException("Named PostgreSQL connection metadata is missing.");
                    return com.etldsl.backend.PgSettings.fromEnvironment(System.getenv(), new com.etldsl.ir.Plan.PgConnection(
                        %s, environmentName(connection.getHostname()), environmentName(connection.getPort()),
                        environmentName(connection.getDatabaseName()), environmentName(connection.getUsername()),
                        environmentName(connection.getPassword())));
                }
                private String environmentName(String reference) throws HopException {
                    if (reference == null || !reference.startsWith("${") || !reference.endsWith("}")) {
                        throw new HopException("Named PostgreSQL metadata must contain environment-variable references.");
                    }
                    return reference.substring(2, reference.length() - 1);
                }
                """.formatted(HopExpressions.string(HopBackend.connectionName(reference)), HopExpressions.string(reference.name()));
    }

    private TransformMeta validate(Plan.Validate validation) {
        var input = dataset(validation.input());
        var fields = physical(validation.schema());
        for (var rule : validation.rules()) {
            input = switch (rule) {
                case Plan.Check check -> {
                    var formulas = new HopExpressions(validation.schema().names());
                    formulas.checkRule(validation, check);
                    var checked = calculate("Validate " + check.name(), formulas, input);
                    yield select("Validated " + check.name(), checked, fields, fields);
                }
                case Plan.Required required -> {
                    var formulas = new HopExpressions(validation.schema().names());
                    formulas.checkRequired(validation, required);
                    var checked = calculate("Validate " + required.name(), formulas, input);
                    yield select("Validated " + required.name(), checked, fields, fields);
                }
                case Plan.Unique unique -> unique(validation, unique, input, fields);
            };
        }
        return input;
    }

    private TransformMeta unique(Plan.Validate validation, Plan.Unique rule, TransformMeta input, List<String> fields) {
        var indexes = rule.keys().stream().map(key -> validation.schema().names().indexOf(key)).toList();
        var ordered = sort("Validation keys " + rule.name(), input, indexes.stream().map(fields::get).toList());
        var code = """
                private final int[] keys = %s;
                private Object[] previous;
                public boolean processRow() throws HopException {
                    Object[] row = getRow();
                    if (row == null) {
                        setOutputDone();
                        return false;
                    }
                    if (previous != null && getInputRowMeta().compare(previous, row, keys) == 0) {
                        throw new HopException(%s);
                    }
                    previous = (Object[]) row.clone();
                    putRow(data.outputRowMeta, row);
                    return true;
                }
                """.formatted("new int[]{" + indexes.stream().map(String::valueOf).collect(Collectors.joining(",")) + "}",
                HopExpressions.string(validation.failure(rule, rule.reason())));
        var meta = new UserDefinedJavaClassMeta();
        meta.setDefault();
        meta.replaceDefinitions(List.of(new UserDefinedJavaClassDef(
                UserDefinedJavaClassDef.ClassType.TRANSFORM_CLASS, "ValidateUnique", code)));
        return add("Validate " + rule.name(), meta, ordered);
    }

    private TransformMeta filter(Plan.Filter filter) {
        var previous = dataset(filter.input());
        var formulas = new HopExpressions(filter.schema().names());
        var condition = formulas.expression(filter.predicate());
        var calculated = calculate("Predicate " + filter.name(), formulas, previous);
        return filterRows(filter.name(), calculated, "Boolean.TRUE.equals(" + condition + ")", physical(filter.schema()));
    }

    private TransformMeta filterRows(String label, TransformMeta previous, String condition, List<String> fields) {
        var meta = new JavaFilterMeta();
        meta.setDefault();
        meta.setCondition(condition);
        var filtered = add("Filter " + label, meta, previous);
        var selected = select("Filtered " + label, filtered, fields, fields);
        meta.setTrueTransform(selected.getName());
        return selected;
    }

    private TransformMeta projection(Plan.Projection projection) {
        var previous = dataset(projection.input());
        var formulas = new HopExpressions(datasets.get(projection.input()).schema().names());
        var columns = projection.selections().stream().map(selection -> {
            var expression = selection.expression();
            return formulas.add(expression.type(), formulas.expression(expression));
        }).toList();
        var computed = calculate("Calculate " + projection.name(), formulas, previous);
        return select("Project " + projection.name(), computed, columns, physical(projection.schema()));
    }

    private TransformMeta distinct(Plan.Distinct distinct) {
        return distinctRows(distinct.name(), dataset(distinct.input()), physical(distinct.schema()));
    }

    private TransformMeta distinctRows(String label, TransformMeta input, List<String> fields) {
        var sorted = sort(label, input, fields);
        var meta = new UniqueRowsMeta();
        meta.setDefault();
        meta.setCompareFields(fields.stream().map(field -> new UniqueField(field, false)).toList());
        return add("Distinct " + label, meta, sorted);
    }

    private TransformMeta union(Plan.Union union) {
        var fields = physical(union.schema());
        var merged = select("Union " + union.name(), List.of(dataset(union.left()), dataset(union.right())), fields, fields);
        return union.all() ? merged : distinctRows(union.name(), merged, fields);
    }

    private TransformMeta ordered(Plan.Sort sort) {
        var fields = physical(sort.schema());
        var order = sort.order().stream().map(key -> new Plan.OrderKey(
                fields.get(sort.schema().names().indexOf(key.column())), key.descending())).toList();
        return select("Sorted schema " + sort.name(), orderedRows(sort.name(), dataset(sort.input()), List.of(), order),
                fields, fields);
    }

    private TransformMeta limit(Plan.Limit limit) {
        var meta = new UserDefinedJavaClassMeta();
        meta.setDefault();
        var code = """
                private int remaining = %d;
                public boolean processRow() throws HopException {
                    Object[] row = getRow();
                    if (row == null) {
                        setOutputDone();
                        return false;
                    }
                    if (remaining > 0) {
                        putRow(data.outputRowMeta, row);
                        remaining--;
                    }
                    return true;
                }
                """.formatted(limit.count());
        meta.replaceDefinitions(List.of(new UserDefinedJavaClassDef(
                UserDefinedJavaClassDef.ClassType.TRANSFORM_CLASS, "LimitRows", code)));
        return add("Limit " + limit.name(), meta, dataset(limit.input()));
    }

    private TransformMeta deduplicate(Plan.Deduplicate dedup) {
        var fields = physical(dedup.schema());
        var keys = dedup.keys().stream().map(key -> fields.get(dedup.schema().names().indexOf(key))).toList();
        var order = dedup.order().stream().map(key -> new Plan.OrderKey(
                fields.get(dedup.schema().names().indexOf(key.column())), key.descending())).toList();
        var grouping = java.util.stream.Stream.concat(keys.stream(), order.stream().map(Plan.OrderKey::column))
                .distinct().toList();
        var unique = distinctRows(dedup.name(), dataset(dedup.input()), fields);
        var values = names(fields.size(), index -> "__etl_dedup_value_" + index + "_");
        var specs = new ArrayList<Aggregation>();
        String count = "__etl_dedup_matches_";
        specs.add(aggregate(count, null, Aggregation.TYPE_GROUP_COUNT_ANY));
        for (int i = 0; i < fields.size(); i++) {
            specs.add(aggregate(values.get(i), fields.get(i), Aggregation.TYPE_GROUP_FIRST_INCL_NULL));
        }
        var ranked = groupRows("Order ties " + dedup.name(), sort(dedup.name() + " ranks", unique, grouping), grouping, specs);
        var best = bestRank(dedup.name(), ranked, keys, order, count, values);
        var validation = new HopExpressions(List.of());
        validation.checkTie(count, dedup.tieError());
        return select("Deduplicated " + dedup.name(), calculate("Check ties " + dedup.name(), validation, best), values, fields);
    }

    private TransformMeta join(Plan.Join join) {
        var left = datasets.get(join.left()).schema();
        var right = datasets.get(join.right()).schema();
        var leftFields = physical(left);
        var rightFields = names(right.fields().size(), index -> field(index + left.fields().size()));
        var leftInput = dataset(join.left());
        var rightInput = select("Right columns " + join.name(), dataset(join.right()), physical(right), rightFields);
        boolean keepUnmatched = join.kind() == Plan.JoinKind.LEFT;
        var leftKeys = joinInput(join.name() + " left", join.keys(), leftInput, left, leftFields, true, !keepUnmatched);
        var rightKeys = joinInput(join.name() + " right", join.keys(), rightInput, right, rightFields, false, true);
        var merged = mergeJoin(join.name(), sort(join.name() + " left", leftKeys.transform(), leftKeys.keys()), leftKeys.keys(),
                sort(join.name() + " right", rightKeys.transform(), rightKeys.keys()), rightKeys.keys(), keepUnmatched);
        if (leftKeys.fields().size() == leftFields.size() && rightKeys.fields().size() == rightFields.size()) return merged;
        var result = physical(join.schema());
        return select("Join schema " + join.name(), merged, result, result);
    }

    private TransformMeta mergeJoin(String label, TransformMeta left, List<String> leftKeys,
                                    TransformMeta right, List<String> rightKeys, boolean keepUnmatched) {
        var merge = new MergeJoinMeta();
        merge.setDefault();
        merge.setJoinType(keepUnmatched ? "LEFT OUTER" : "INNER");
        merge.setLeftTransformName(left.getName());
        merge.setRightTransformName(right.getName());
        merge.setKeyFields1(leftKeys);
        merge.setKeyFields2(rightKeys);
        return add(merge.getJoinType() + " join " + label, merge, left, right);
    }

    private record JoinInput(TransformMeta transform, List<String> keys, List<String> fields) {}

    private JoinInput joinInput(String label, List<Plan.JoinKey> joinKeys, TransformMeta input, Schema schema,
                                List<String> visibleFields, boolean left, boolean discardNullKeys) {
        String side = left ? "left" : "right";
        var conversions = new HopExpressions(List.of(), "__etl_" + side + "_key_");
        var available = new ArrayList<>(visibleFields);
        var keys = new ArrayList<String>();
        for (var key : joinKeys) {
            String name = left ? key.left() : key.right();
            String value = visibleFields.get(schema.names().indexOf(name));
            String normalized = conversions.cast(value, schema.field(name).type(), key.type());
            if (!available.contains(normalized)) available.add(normalized);
            keys.add(normalized);
        }
        var normalized = calculate("Widen join keys " + label, conversions, input);
        var filtered = discardNullKeys ? filterRows(label + " non-null keys", normalized, nonNull(keys), available) : normalized;
        return new JoinInput(filtered, keys, available);
    }

    private TransformMeta lookup(Plan.Lookup lookup) {
        var source = datasets.get(lookup.input()).schema();
        var reference = datasets.get(lookup.reference()).schema();
        var sourceFields = physical(source);
        var referenceFields = names(reference.fields().size(), index -> field(index + sourceFields.size()));
        boolean keepUnmatched = lookup.unmatched() != Plan.Unmatched.DROP;
        var left = joinInput(lookup.name() + " source", lookup.keys(), dataset(lookup.input()), source,
                sourceFields, true, !keepUnmatched);
        var rightInput = select("Reference columns " + lookup.name(), dataset(lookup.reference()),
                physical(reference), referenceFields);
        var right = joinInput(lookup.name() + " reference", lookup.keys(), rightInput, reference,
                referenceFields, false, true);
        var values = names(lookup.columns().size(), index -> "__etl_lookup_value_" + index + "_");
        var candidates = lookupCandidates(lookup, right, reference, referenceFields, values);
        var merged = mergeJoin(lookup.name(), sort(lookup.name() + " source", left.transform(), left.keys()), left.keys(),
                candidates, right.keys(), keepUnmatched);
        var validation = new HopExpressions(List.of());
        validation.checkLookup(lookup, LOOKUP_MATCHES);
        var checked = calculate("Check lookup " + lookup.name(), validation, merged);
        var selected = new ArrayList<>(sourceFields);
        selected.addAll(values);
        return select("Lookup schema " + lookup.name(), checked, selected, physical(lookup.schema()));
    }

    private TransformMeta lookupCandidates(Plan.Lookup lookup, JoinInput right, Schema reference,
                                           List<String> fields, List<String> values) {
        var keys = right.keys().stream().distinct().toList();
        var groupKeys = new ArrayList<>(keys);
        String orderField = lookup.order() == null ? null : fields.get(reference.names().indexOf(lookup.order().column()));
        if (orderField != null && !groupKeys.contains(orderField)) groupKeys.add(orderField);
        var specs = new ArrayList<Aggregation>();
        specs.add(aggregate(LOOKUP_MATCHES, null, Aggregation.TYPE_GROUP_COUNT_ANY));
        for (int i = 0; i < values.size(); i++) {
            var subject = fields.get(reference.names().indexOf(lookup.columns().get(i).column()));
            specs.add(aggregate(values.get(i), subject, Aggregation.TYPE_GROUP_FIRST_INCL_NULL));
        }
        var grouped = groupRows("Reference matches " + lookup.name(),
                sort(lookup.name() + " reference", right.transform(), groupKeys), groupKeys, specs);
        if (orderField == null) return grouped;

        return bestRank(lookup.name(), grouped, keys, List.of(new Plan.OrderKey(orderField, lookup.order().descending())),
                LOOKUP_MATCHES, values);
    }

    private TransformMeta bestRank(String label, TransformMeta grouped, List<String> keys,
                                   List<Plan.OrderKey> order, String count, List<String> values) {
        // The winning group's count records how many rows had the same order.
        var ranked = orderedRows(label, grouped, keys, order);
        var winner = new ArrayList<Aggregation>();
        winner.add(aggregate(count, count, Aggregation.TYPE_GROUP_FIRST_INCL_NULL));
        values.forEach(value -> winner.add(aggregate(value, value, Aggregation.TYPE_GROUP_FIRST_INCL_NULL)));
        return groupRows("Best rank " + label, ranked, keys, winner);
    }

    private TransformMeta orderedRows(String label, TransformMeta input, List<String> keys, List<Plan.OrderKey> order) {
        var flags = new HopExpressions(List.of(), "__etl_null_rank_");
        var ordering = new ArrayList<>(keys.stream().map(key -> sortField(key, true)).toList());
        for (var item : order) {
            var nullRank = flags.add(Type.BOOLEAN, item.column() + " == null");
            ordering.add(sortField(nullRank, true));
            ordering.add(sortField(item.column(), !item.descending()));
        }
        return sortBy(label, calculate("Order nulls " + label, flags, input), ordering);
    }

    private String nonNull(List<String> fields) {
        return fields.stream().map(field -> field + " != null").collect(Collectors.joining(" && "));
    }

    private TransformMeta group(Plan.Group group) {
        var inputSchema = datasets.get(group.input()).schema();
        var keys = group.keys().stream().map(key -> field(inputSchema.names().indexOf(key))).toList();
        var input = dataset(group.input());
        var prepare = new HopExpressions(inputSchema.names());
        var finish = new HopExpressions(List.of());
        var aggregations = new ArrayList<Aggregation>();
        var fields = new ArrayList<>(keys);
        for (var aggregate : group.aggregates()) {
            var column = aggregate.column() == null ? null : field(inputSchema.names().indexOf(aggregate.column()));
            String name = "__etl_agg_" + aggregations.size() + "_";
            if (aggregate.function() == Plan.Function.COUNT) {
                aggregations.add(aggregate(name, column,
                        column == null ? Aggregation.TYPE_GROUP_COUNT_ANY : Aggregation.TYPE_GROUP_COUNT_ALL));
                fields.add(name);
            } else if (aggregate.function() == Plan.Function.MIN || aggregate.function() == Plan.Function.MAX) {
                aggregations.add(aggregate(name, column, aggregate.function() == Plan.Function.MIN
                        ? Aggregation.TYPE_GROUP_MIN : Aggregation.TYPE_GROUP_MAX));
                fields.add(name);
            } else {
                var inputType = inputSchema.field(aggregate.column()).type();
                var value = prepare.cast(column, inputType, inputType.asDecimal());
                aggregations.add(aggregate(name, value, Aggregation.TYPE_GROUP_SUM));
                if (aggregate.function() == Plan.Function.SUM) {
                    fields.add(finish.decimal(name, aggregate.type(), "SUM " + aggregate.alias()));
                } else {
                    String count = name + "count";
                    aggregations.add(aggregate(count, value, Aggregation.TYPE_GROUP_COUNT_ALL));
                    fields.add(finish.divide(name, count, aggregate.type(), "AVG " + aggregate.alias()));
                }
            }
        }
        input = calculate("Prepare aggregates " + group.name(), prepare, input);
        if (!keys.isEmpty()) input = sort(group.name(), input, keys);
        var aggregated = groupRows(group.name(), input, keys, aggregations);
        var normalized = calculate("Normalize aggregates " + group.name(), finish, aggregated);
        return select("Aggregate schema " + group.name(), normalized, fields, physical(group.schema()));
    }

    private TransformMeta profile(Plan.Profile profile) {
        var inputSchema = datasets.get(profile.input()).schema();
        var prepare = new HopExpressions(inputSchema.names());
        var finish = new HopExpressions(List.of());
        var aggregates = new ArrayList<Aggregation>();
        var packed = new ArrayList<String>();
        var total = "__etl_profile_total_";
        aggregates.add(aggregate(total, null, Aggregation.TYPE_GROUP_COUNT_ANY));
        for (var column : profile.columns()) {
            var value = field(inputSchema.names().indexOf(column.name()));
            var type = column.type();
            var prefix = "__etl_profile_" + aggregates.size() + "_";
            var nonNull = prefix + "present";
            var distinct = prefix + "distinct";
            aggregates.add(aggregate(nonNull, value, Aggregation.TYPE_GROUP_COUNT_ALL));
            aggregates.add(aggregate(distinct, value, Aggregation.TYPE_GROUP_COUNT_DISTINCT));
            var missing = finish.add(Type.LONG, "Long.valueOf(" + total + " - " + nonNull + ")");
            var missingPercent = finish.add(Plan.PERCENTAGE,
                    "com.etldsl.backend.QualityMetrics.percent(" + missing + ", " + total + ")");
            String empty;
            String whitespace;
            if (type.isString()) {
                var emptyMarker = prepare.add(Type.LONG, value + " != null && " + value + ".isEmpty() ? Long.valueOf(1L) : null");
                var whitespaceMarker = prepare.add(Type.LONG, value + " != null && !" + value + ".isEmpty() && "
                        + value + ".replaceAll(" + HopExpressions.string(TypeValues.EDGE_WHITESPACE)
                        + ", \"\").isEmpty() ? Long.valueOf(1L) : null");
                empty = prefix + "empty";
                whitespace = prefix + "whitespace";
                aggregates.add(aggregate(empty, emptyMarker, Aggregation.TYPE_GROUP_COUNT_ALL));
                aggregates.add(aggregate(whitespace, whitespaceMarker, Aggregation.TYPE_GROUP_COUNT_ALL));
            } else {
                empty = finish.add(Type.LONG, "(Long) null");
                whitespace = finish.add(Type.LONG, "(Long) null");
            }
            String minimum;
            String maximum;
            String average;
            if (type.numeric() || type.temporal()) {
                aggregates.add(aggregate(prefix + "min", value, Aggregation.TYPE_GROUP_MIN));
                aggregates.add(aggregate(prefix + "max", value, Aggregation.TYPE_GROUP_MAX));
                minimum = finish.cast(prefix + "min", type, Type.STRING);
                maximum = finish.cast(prefix + "max", type, Type.STRING);
            } else {
                minimum = finish.add(Type.STRING, "(String) null");
                maximum = finish.add(Type.STRING, "(String) null");
            }
            if (type.numeric()) {
                var mean = type.averageType();
                var amount = prepare.cast(value, type, type.asDecimal());
                aggregates.add(aggregate(prefix + "sum", amount, Aggregation.TYPE_GROUP_SUM));
                average = finish.cast(finish.divide(prefix + "sum", nonNull, mean, "AVG " + column.name()), mean, Type.STRING);
            } else {
                average = finish.add(Type.STRING, "(String) null");
            }
            packed.addAll(List.of(finish.add(Type.STRING, HopExpressions.string(column.name())),
                    finish.add(Type.STRING, HopExpressions.string(type.toString())), finish.add(Type.LONG, total),
                    nonNull, missing, missingPercent, finish.add(Type.LONG, distinct + " == null ? 0L : " + distinct),
                    empty, whitespace, minimum, maximum, average));
        }
        var label = profile.name();
        var input = calculate("Profile inputs " + label, prepare, dataset(profile.input()));
        var stats = calculate("Profile metrics " + label, finish, groupRows(label, input, List.of(), aggregates));
        var wide = select("Pack profile " + label, stats, packed, names(packed.size(), i -> "__etl_stat_" + i + "_"));
        var outputFields = physical(profile.schema());
        var metadata = IntStream.range(0, outputFields.size()).mapToObj(i ->
                javaField(outputFields.get(i), profile.schema().fields().get(i).type())).toList();
        var code = """
                public boolean processRow() throws HopException {
                    Object[] row = getRow();
                    if (row == null) {
                        setOutputDone();
                        return false;
                    }
                    int width = %d;
                    int size = getInputRowMeta().size();
                    for (int offset = 0; offset < size; offset += width) {
                        Object[] output = java.util.Arrays.copyOf(row, size + width);
                        System.arraycopy(row, offset, output, size, width);
                        putRow(data.outputRowMeta, output);
                    }
                    return true;
                }
                """.formatted(outputFields.size());
        var unpacked = javaClass("Unpack profile " + label, "UnpackProfile", code, metadata, wide);
        return select("Profile schema " + label, unpacked, outputFields, outputFields);
    }

    private TransformMeta groupRows(String label, TransformMeta input, List<String> keys, List<Aggregation> specs) {
        var meta = new GroupByMeta();
        meta.setDefault();
        meta.setAlwaysGivingBackOneRow(keys.isEmpty());
        meta.setGroupingFields(keys.stream().map(GroupingField::new).toList());
        meta.setAggregations(specs);
        return add("Group " + label, meta, input);
    }

    private Aggregation aggregate(String name, String subject, int type) {
        var aggregate = new Aggregation();
        aggregate.setField(name);
        aggregate.setSubject(subject);
        aggregate.setTypeLabel(Aggregation.getTypeLabelFromCode(type));
        return aggregate;
    }

    private TransformMeta sort(String label, TransformMeta input, List<String> columns) {
        return sortBy(label, input, columns.stream().map(field -> sortField(field, true)).toList());
    }

    private SortRowsField sortField(String field, boolean ascending) {
        return new SortRowsField(field, ascending, true, false, 0, false);
    }

    private TransformMeta sortBy(String label, TransformMeta input, List<SortRowsField> columns) {
        var meta = new SortRowsMeta();
        meta.setDefault();
        meta.setSortFields(columns);
        return add("Sort " + label, meta, input);
    }

    private void csvOutput(TransformMeta input, Plan.Output output) {
        var expressions = new HopExpressions(output.schema().names());
        var fields = IntStream.range(0, output.schema().fields().size()).mapToObj(index -> {
            var type = output.schema().fields().get(index).type();
            return expressions.csvCell(expressions.cast(field(index), type, Type.STRING));
        }).toList();
        var formatted = calculate("CSV formatting " + output.dataset(), expressions, input);
        var selected = select("CSV columns " + output.dataset(), formatted, fields, output.schema().names());
        String path = context.filePath(output.endpoint()).toString();
        var header = output.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var stage = "new com.etldsl.backend.StagedCsv(" + HopExpressions.string(path) + ", "
                + csvOptions(output.endpoint().csv()) + ", java.util.Arrays.asList(new String[]{" + header + "}))";
        stageOutput("CSV destination '" + path + "'", stage, "", selected);
    }

    private void jsonOutput(TransformMeta input, Plan.Output output) {
        var path = context.filePath(output.endpoint()).toString();
        var names = output.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var types = output.schema().fields().stream().map(field -> javaType(field.type())).collect(Collectors.joining(", "));
        var stage = "new com.etldsl.backend.StagedJson(" + HopExpressions.string(path) + ", new String[]{" + names
                + "}, new com.etldsl.types.Type[]{" + types + "})";
        stageOutput("JSON destination '" + path + "'", stage, "",
                select("JSON columns " + output.dataset(), input, physical(output.schema()), output.schema().names()));
    }

    private void tableOutput(TransformMeta input, Plan.Output output) {
        var names = output.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var types = output.schema().fields().stream().map(field -> javaType(field.type())).collect(Collectors.joining(", "));
        var keys = output.keys().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var reference = output.endpoint().connection();
        var stage = "com.etldsl.backend.PgLoad.open(" + (reference == null ? "postgresVariables()" : "namedPostgres()") + ", "
                + HopExpressions.string(output.endpoint().location()) + ", " + HopExpressions.string(output.mode().name())
                + ", new String[]{" + names + "}, new com.etldsl.types.Type[]{" + types + "}, new String[]{" + keys + "}, "
                + output.createIfMissing() + ", " + output.batchSize() + ")";
        var variables = """
                private java.util.Map postgresVariables() {
                    java.util.Map variables = new java.util.HashMap(System.getenv());
                    String[] keys = {"ETL_PG_HOST", "ETL_PG_PORT", "ETL_PG_DATABASE", "ETL_PG_USER", "ETL_PG_PASSWORD"};
                    for (int i = 0; i < keys.length; i++) {
                        String value = getVariable(keys[i]);
                        if (value != null) variables.put(keys[i], value);
                    }
                    return variables;
                }
                """;
        var fields = physical(output.schema());
        // Keep the destination names visible in the native Select Values metadata.
        // The stage receives the values in explicit destination column order.
        stageOutput(PgSettings.destinationLabel(output), stage, reference == null ? variables : namedPostgres(reference),
                select("Map PostgreSQL " + output.dataset(), input, fields, output.schema().names()));
    }

    private void stageOutput(String label, String constructor, String helpers, TransformMeta input) {
        var code = """
                private com.etldsl.backend.DestinationStage staged;
                private com.etldsl.backend.ExecutionSummary.Destination metric;
                private boolean ready;
                %s
                public boolean processRow() throws HopException {
                    try {
                        Object[] row = getRow();
                        if (staged == null) {
                            if (getPipeline().isStopped()) {
                                setOutputDone();
                                return false;
                            }
                            com.etldsl.backend.ExecutionSummary summary = (com.etldsl.backend.ExecutionSummary)
                                getPipeline().getExtensionDataMap().get(%s);
                            if (summary != null) {
                                metric = summary.destination(%d);
                                metric.started();
                            }
                            staged = %s;
                            getPipeline().addExecutionFinishedListener(new org.apache.hop.pipeline.IExecutionFinishedListener() {
                                public void finished(Object subject) throws HopException {
                                    publishIfSuccessful((org.apache.hop.pipeline.engine.IPipelineEngine) subject);
                                }
                            });
                        }
                        if (row == null) {
                            ready = staged != null && !getPipeline().isStopped();
                            setOutputDone();
                            return false;
                        }
                        staged.add(java.util.Arrays.copyOf(row, getInputRowMeta().size()));
                        if (metric != null) metric.added();
                        return true;
                    } catch (Exception failure) {
                        if (metric != null) metric.failed();
                        throw outputFailure(failure);
                    }
                }

                private void publishIfSuccessful(org.apache.hop.pipeline.engine.IPipelineEngine engine) throws HopException {
                    try {
                        staged.complete(ready && engine.getErrors() == 0 && !engine.isStopped(), metric);
                    } catch (Exception failure) {
                        if (metric != null) metric.failed();
                        HopException reported = outputFailure(failure);
                        logError(reported.getMessage(), reported);
                        setErrors(1);
                        throw reported;
                    }
                }

                private HopException outputFailure(Exception failure) {
                    return new HopException(%s + ": " + failure.getMessage(), failure);
                }
                """.formatted(helpers, HopExpressions.string(HopBackend.EXECUTION_SUMMARY), destinationIndex++,
                constructor, HopExpressions.string(label));
        javaClass("Stage " + label, "StageDestination", code, List.of(), input);
    }

    private List<String> physical(Schema schema) {
        return names(schema.fields().size(), HopPipelineBuilder::field);
    }

    private List<String> names(int count, IntFunction<String> name) {
        return IntStream.range(0, count).mapToObj(name).toList();
    }

    private TransformMeta calculate(String label, HopExpressions expressions, TransformMeta input) {
        var meta = expressions.metadata();
        return meta.getFunctions().isEmpty() ? input : add(label, meta, input);
    }

    private TransformMeta select(String label, TransformMeta input, List<String> from, List<String> to) {
        return select(label, List.of(input), from, to);
    }

    private TransformMeta select(String label, List<TransformMeta> inputs, List<String> from, List<String> to) {
        var options = new SelectOptions();
        options.setSelectingAndSortingUnspecifiedFields(false);
        options.setSelectFields(IntStream.range(0, from.size()).mapToObj(index -> {
            var field = new SelectField();
            field.setName(from.get(index));
            field.setRename(to.get(index));
            field.setLength(-1);
            field.setPrecision(-1);
            return field;
        }).toList());
        var meta = new SelectValuesMeta();
        meta.setSelectOption(options);
        return add(label, meta, inputs.toArray(TransformMeta[]::new));
    }

    private TransformMeta add(String label, ITransformMeta meta, TransformMeta... inputs) {
        int step = ++stepNumber;
        var transform = new TransformMeta(step + " " + label, meta);
        transform.setLocation(100 + (step - 1) % 6 * 175, 100 + (step - 1) / 6 * 125);
        pipeline.addTransform(transform);
        for (var input : inputs) pipeline.addPipelineHop(new PipelineHopMeta(input, transform));
        return transform;
    }
}
