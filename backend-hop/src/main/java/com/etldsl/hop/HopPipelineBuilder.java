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
import org.apache.hop.pipeline.transforms.csvinput.CsvInputField;
import org.apache.hop.pipeline.transforms.csvinput.CsvInputMeta;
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

final class HopPipelineBuilder {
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
            case Plan.Projection projection -> projection(projection);
            case Plan.Distinct distinct -> distinct(distinct);
            case Plan.Join join -> join(join);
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
                input = formulas.add(Type.STRING, input + " == null || " + input + ".isEmpty() ? null : " + input);
                input = formulas.cast(input, Type.STRING, type, false, source.formats().get(column.name()),
                        source.name() + "." + column.name());
            }
            outputNames.add(input);
        }
        var typed = calculate("Normalize " + source.name(), formulas, raw);
        return select("Schema " + source.name(), typed, outputNames, physical(source.schema()));
    }

    private TransformMeta csvInput(Plan.Source source) {
        var meta = new CsvInputMeta();
        meta.setDefault();
        meta.setFilename(context.csvPath(source.endpoint()).toString());
        meta.setDelimiter(",");
        meta.setEnclosure("\"");
        meta.setEncoding("UTF-8");
        meta.setHeaderPresent(true);
        meta.setNewlinePossibleInFields(true);
        meta.setLazyConversionActive(false);
        meta.setFields(source.schema().names().stream().map(name -> {
            var field = new CsvInputField();
            field.setName(name);
            field.setType(IValueMeta.TYPE_STRING);
            return field;
        }).toArray(CsvInputField[]::new));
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
        var fields = physical(distinct.schema());
        var sorted = sort(distinct.name(), dataset(distinct.input()), fields);
        var meta = new UniqueRowsMeta();
        meta.setDefault();
        meta.setCompareFields(fields.stream().map(field -> new UniqueField(field, false)).toList());
        return add("Distinct " + distinct.name(), meta, sorted);
    }

    private TransformMeta join(Plan.Join join) {
        var left = datasets.get(join.left()).schema();
        var right = datasets.get(join.right()).schema();
        var leftFields = physical(left);
        var rightFields = names(right.fields().size(), index -> field(index + left.fields().size()));
        var leftInput = dataset(join.left());
        var rightInput = select("Right columns " + join.name(), dataset(join.right()), physical(right), rightFields);
        var leftSorted = joinInput(join, leftInput, left, leftFields, true);
        var rightSorted = joinInput(join, rightInput, right, rightFields, false);
        var merge = new MergeJoinMeta();
        merge.setDefault();
        merge.setJoinType("INNER");
        merge.setLeftTransformName(leftSorted.transform().getName());
        merge.setRightTransformName(rightSorted.transform().getName());
        merge.setKeyFields1(leftSorted.keys());
        merge.setKeyFields2(rightSorted.keys());
        var merged = add("Inner join " + join.name(), merge, leftSorted.transform(), rightSorted.transform());
        if (!leftSorted.augmented() && !rightSorted.augmented()) return merged;
        var result = physical(join.schema());
        return select("Join schema " + join.name(), merged, result, result);
    }

    private record JoinInput(TransformMeta transform, List<String> keys, boolean augmented) {}

    private JoinInput joinInput(Plan.Join join, TransformMeta input, Schema schema, List<String> visibleFields, boolean left) {
        String side = left ? "left" : "right";
        String label = join.name() + " " + side;
        var conversions = new HopExpressions(List.of(), "__etl_" + side + "_key_");
        var available = new ArrayList<>(visibleFields);
        var keys = new ArrayList<String>();
        for (var key : join.keys()) {
            String name = left ? key.left() : key.right();
            String value = visibleFields.get(schema.names().indexOf(name));
            String normalized = conversions.cast(value, schema.field(name).type(), key.type());
            if (!available.contains(normalized)) available.add(normalized);
            keys.add(normalized);
        }
        var normalized = calculate("Widen join keys " + label, conversions, input);
        var filtered = filterRows(label + " non-null keys", normalized, nonNull(keys), available);
        return new JoinInput(sort(label, filtered, keys), keys, available.size() > visibleFields.size());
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
        var meta = new GroupByMeta();
        meta.setDefault();
        meta.setAlwaysGivingBackOneRow(keys.isEmpty());
        meta.setGroupingFields(keys.stream().map(GroupingField::new).toList());
        meta.setAggregations(aggregations);
        var aggregated = add("Group " + group.name(), meta, input);
        var normalized = calculate("Normalize aggregates " + group.name(), finish, aggregated);
        return select("Aggregate schema " + group.name(), normalized, fields, physical(group.schema()));
    }

    private Aggregation aggregate(String name, String subject, int type) {
        var aggregate = new Aggregation();
        aggregate.setField(name);
        aggregate.setSubject(subject);
        aggregate.setTypeLabel(Aggregation.getTypeLabelFromCode(type));
        return aggregate;
    }

    private TransformMeta sort(String label, TransformMeta input, List<String> columns) {
        var meta = new SortRowsMeta();
        meta.setDefault();
        meta.setSortFields(columns.stream().map(field -> new SortRowsField(field, true, true, false, 0, false)).toList());
        return add("Sort " + label, meta, input);
    }

    private void csvOutput(TransformMeta input, Plan.Output output) {
        var expressions = new HopExpressions(output.schema().names());
        var fields = IntStream.range(0, output.schema().fields().size()).mapToObj(index -> {
            var type = output.schema().fields().get(index).type();
            return expressions.cast(field(index), type, Type.STRING);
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
        return add(label, meta, input);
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
