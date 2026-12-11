package com.etldsl.hop;

import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.PgSettings;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;

import java.util.ArrayList;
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
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputField;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputMeta;
import org.apache.hop.pipeline.transforms.textfileoutput.TextFileOutputMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.pipeline.transforms.userdefinedjavaclass.UserDefinedJavaClassDef;
import org.apache.hop.pipeline.transforms.userdefinedjavaclass.UserDefinedJavaClassMeta;

final class HopPipelineBuilder {
    private static final String LOOKUP_MATCHES = "__etl_lookup_matches_";
    private final Plan plan;
    private final ExecutionContext context;
    private final Map<String, Map<String, PgSettings.Checks>> postgresChecks;
    private final Map<String, Plan.Dataset> datasets;
    private final PipelineMeta pipeline = new PipelineMeta();
    private int stepNumber;

    HopPipelineBuilder(Plan plan, ExecutionContext context, Map<String, Map<String, PgSettings.Checks>> postgresChecks) {
        this.plan = plan;
        this.context = context;
        this.postgresChecks = postgresChecks;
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
            }
        }
        pipeline.lookupReferencesAfterLoading();
        return pipeline;
    }

    private TransformMeta dataset(String name) {
        return switch (datasets.get(name)) {
            case Plan.Source source -> source(source);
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
    }

    static String field(int index) {
        return "__etl_field_" + index + "_";
    }

    private TransformMeta source(Plan.Source source) {
        boolean csv = source.endpoint().format() == Plan.Format.CSV;
        var raw = csv ? csvInput(source) : tableInput(source);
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

    private TransformMeta csvInput(Plan.Source source) {
        var meta = new UserDefinedJavaClassMeta();
        meta.setDefault();
        var header = source.schema().names().stream().map(HopExpressions::string).collect(Collectors.joining(", "));
        var path = HopExpressions.string(context.csvPath(source.endpoint()).toString());
        var code = """
                private com.etldsl.backend.CsvRecords records;

                public boolean processRow() throws HopException {
                    try {
                        if (records == null) {
                            if (!"Y".equalsIgnoreCase(System.getProperty("HOP_EMPTY_STRING_DIFFERS_FROM_NULL"))) {
                                throw new HopException("Start Hop with -DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y.");
                            }
                            records = new com.etldsl.backend.CsvRecords(java.nio.file.Paths.get(%s),
                                java.util.Arrays.asList(new String[]{%s}));
                        }
                        if (!records.hasNext()) {
                            setOutputDone();
                            return false;
                        }
                        Object[] row = records.next();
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
                """.formatted(path, header);
        meta.replaceDefinitions(List.of(new UserDefinedJavaClassDef(
                UserDefinedJavaClassDef.ClassType.TRANSFORM_CLASS, "ReadCsv", code)));
        meta.setFieldInfo(source.schema().names().stream().map(name ->
                new UserDefinedJavaClassMeta.FieldInfo(name, IValueMeta.TYPE_STRING, -1, -1)).toList());
        return add("CSV " + source.name(), meta);
    }

    private TransformMeta tableInput(Plan.Source source) {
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
        var meta = new TextFileOutputMeta();
        meta.setDefault();
        meta.getFileSettings().setFileName(context.csvPath(output.endpoint()).toString());
        meta.getFileSettings().setExtension("");
        meta.getFileSettings().setDoNotOpenNewFileInit(false);
        meta.setEncoding("UTF-8");
        meta.setSeparator(",");
        meta.setEnclosure("\"");
        meta.setEnclosureFixDisabled(true);
        meta.setHeaderEnabled(true);
        add("Write CSV " + output.dataset(), meta, selected);
    }

    private void tableOutput(TransformMeta input, Plan.Output output) {
        var meta = new TableOutputMeta();
        meta.setDefault();
        var table = output.endpoint().location().split("\\.", 2);
        meta.setConnection(HopBackend.CONNECTION);
        meta.setSchemaName(table[0]);
        meta.setTableName(table[1]);
        meta.setSpecifyFields(true);
        meta.setTruncateTable(false);
        meta.setAutoUpdateTableStructure(false);
        meta.setCommitSize("0");
        var checks = postgresChecks.getOrDefault(output.endpoint().location(), Map.of());
        var formulas = new HopExpressions(output.schema().names());
        meta.setFields(IntStream.range(0, output.schema().fields().size()).mapToObj(index -> {
            var column = output.schema().fields().get(index);
            String streamField = field(index);
            var check = checks.get(column.name());
            var bound = check == null ? null : check.bounds();
            var label = output.endpoint().location() + "." + column.name();
            if (check != null && check.notNull()) streamField = formulas.notNull(streamField, column.type(), label);
            if (check != null && check.smallInt()) streamField = formulas.smallInt(streamField, label);
            if (bound != null) {
                streamField = switch (column.type().kind()) {
                    case STRING -> formulas.boundedString(streamField, bound.size(), label);
                    case DECIMAL -> formulas.decimal(streamField, bound.size(), bound.scale(), label, false);
                    case TIMESTAMP -> formulas.timestampScale(streamField, bound.scale(), label);
                    default -> throw new IllegalStateException("Unexpected PostgreSQL bound for " + label);
                };
            }
            var mapping = new TableOutputField();
            mapping.setFieldDatabase(column.name());
            mapping.setFieldStream(streamField);
            return mapping;
        }).toList());
        add("Write PostgreSQL " + output.dataset(), meta, calculate("Check PostgreSQL values " + output.dataset(), formulas, input));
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
