package com.etldsl.spark;

import static org.apache.spark.sql.functions.*;

import com.etldsl.backend.Backend;
import com.etldsl.backend.CsvRecords;
import com.etldsl.backend.DestinationStage;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.ExecutionSummary;
import com.etldsl.backend.FailureDetails;
import com.etldsl.backend.FileRows;
import com.etldsl.backend.PgRead;
import com.etldsl.backend.PgSettings;
import com.etldsl.backend.PgLoad;
import com.etldsl.backend.QualityMetrics;
import com.etldsl.backend.RowConversions;
import com.etldsl.backend.ScalarValues;
import com.etldsl.backend.StagedCsv;
import com.etldsl.backend.StagedJson;
import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Predicate;
import org.apache.spark.SparkThrowable;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Observation;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.util.TaskCompletionListener;

public final class SparkBackend implements Backend {
    private static final BigInteger SUM_BASE = BigInteger.TEN.pow(19);
    private static final String ERROR = "$row_error";
    private static final String CONVERTED = "$converted";
    private static final List<String> ERROR_FIELDS = List.of("item", "category", "reason");

    @Override public String name() { return "spark"; }

    @Override
    public void run(Plan plan, ExecutionContext context) throws Exception {
        run(plan, context, null);
    }

    @Override public void run(Plan plan, ExecutionContext context, ExecutionSummary summary) throws Exception {
        execute(plan, context, null, 0, summary);
    }

    @Override public List<Object[]> preview(Plan plan, ExecutionContext context, Plan.Dataset selected, int limit) throws Exception {
        return execute(ExecutionContext.forPreview(plan, selected), context, selected, limit, null);
    }

    private List<Object[]> execute(Plan plan, ExecutionContext context, Plan.Dataset preview, int limit,
                                   ExecutionSummary summary) throws Exception {
        context.checkFiles(plan, true);
        var prepared = context.preparePostgres(plan);
        var credentialNames = java.util.stream.Stream.concat(
                ExecutionContext.requiredDatasets(prepared).stream().filter(Plan.Source.class::isInstance)
                        .map(Plan.Source.class::cast).map(Plan.Source::endpoint),
                prepared.outputs().stream().map(Plan.Output::endpoint))
                .map(Plan.Endpoint::connection).filter(java.util.Objects::nonNull)
                .map(connection -> java.util.regex.Pattern.quote(connection.password())).distinct().toList();
        var builder = SparkSession.builder().appName(plan.name()).master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.redaction.regex", "(?i)secret|password|token|access[.]?key|credential"
                        + (credentialNames.isEmpty() ? "" : "|" + String.join("|", credentialNames)))
                .config("spark.sql.redaction.options.regex", "(?i)url|password")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.sql.ansi.enabled", "true")
                .config("spark.sql.caseSensitive", "true")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.sql.decimalOperations.allowPrecisionLoss", "false");
        if (System.getProperty("os.name").startsWith("Windows")) {
            builder.config("spark.hadoop.fs.file.impl", WindowsLocalFileSystem.class.getName());
        }
        try (var spark = builder.getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            var datasets = new HashMap<String, Dataset<Row>>();
            var rejectedRows = new HashMap<String, Dataset<Row>>();
            var qualityInputs = new HashMap<String, Dataset<Row>>();
            var qualityCounts = new HashMap<String, Dataset<Row>>();
            var policies = new HashMap<String, Plan.ErrorPolicy>();
            for (var dataset : ExecutionContext.requiredDatasets(prepared)) {
                if (dataset instanceof Plan.Rejected rejected) {
                    datasets.put(rejected.name(), rejectedRows.get(rejected.owner()));
                    continue;
                }
                if (dataset instanceof Plan.Quality report) {
                    var rows = qualityInputs.get(report.owner());
                    var counts = report.breakdown() == Plan.QualityBreakdown.SUMMARY
                            ? qualityCounts.computeIfAbsent(report.owner(), ignored -> qualityCounts(rows)) : null;
                    datasets.put(report.name(), quality(report, policies.get(report.owner()), rows, counts));
                    continue;
                }
                boolean fileClassified = dataset instanceof Plan.Source source
                        && (source.endpoint().format() == Plan.Format.JSON || source.endpoint().multipleFiles());
                if (dataset instanceof Plan.Recoverable stage && (stage.errors().recovers() || fileClassified)) {
                    Dataset<Row> input = stage instanceof Plan.Source source
                            ? (fileClassified ? fileRows(source, spark, context) : csvRows(source, spark, context))
                            : datasets.get(stage.inputs().getFirst());
                    if (!fileClassified) materialize(input);
                    var classified = classify(stage, input);
                    var threshold = stage.errors().threshold();
                    if (threshold != null || summary != null && stage.errors().recovers()) {
                        // The aggregate both fills the classification cache and provides the threshold and report counts.
                        classified.rows().persist(StorageLevel.MEMORY_AND_DISK());
                        var counts = qualityCounts(classified.rows()).persist(StorageLevel.MEMORY_AND_DISK());
                        var totals = counts.first();
                        if (summary != null) summary.classified(stage, totals.getLong(0), totals.getLong(1));
                        if (threshold != null) QualityMetrics.check(stage.name(), totals.getLong(1), totals.getLong(0),
                                threshold.limit().toPlainString(), threshold.percent());
                        qualityCounts.put(stage.name(), counts);
                    } else {
                        long total = materialize(classified.rows());
                        if (summary != null && total >= 0) summary.counted(stage, total);
                    }
                    qualityInputs.put(stage.name(), classified.rows());
                    policies.put(stage.name(), stage.errors());
                    var failed = col(ERROR).getField("reason").isNotNull();
                    datasets.put(stage.name(), classified.rows().filter(not(failed)).select(classified.valid()));
                    if (stage.errors().action() == Plan.ErrorAction.REJECT) {
                        var rawColumns = stage instanceof Plan.Source ? stage.schema().names() : Arrays.asList(input.columns());
                        var fields = new ArrayList<>(rawColumns.stream().map(org.apache.spark.sql.functions::col).toList());
                        var names = Plan.ERROR_COLUMNS;
                        fields.add(lit(stage instanceof Plan.Source ? stage.name() : stage.inputs().getFirst()).alias(names.get(0)));
                        fields.add(lit(stage.name()).alias(names.get(1)));
                        for (int i = 0; i < ERROR_FIELDS.size(); i++) {
                            fields.add(col(ERROR).getField(ERROR_FIELDS.get(i)).alias(names.get(i + 2)));
                        }
                        rejectedRows.put(stage.name(), classified.rows().filter(failed).select(fields.toArray(Column[]::new)));
                    }
                    continue;
                }
                boolean checkedExpression = switch (dataset) {
                    case Plan.Validate ignored -> true;
                    case Plan.Filter filter -> hasCheckedExpression(filter.predicate());
                    case Plan.Projection projection -> projection.selections().stream()
                            .anyMatch(selection -> hasCheckedExpression(selection.expression()));
                    default -> false;
                };
                // Earlier stages decide which rows reach a checked operation. Caching the
                // boundary keeps Catalyst from combining or pushing down those predicates.
                if (checkedExpression) materialize(datasets.get(dataset.inputs().getFirst()));
                var translated = translate(dataset, datasets, spark, context);
                // Force the checks on declared inputs and calculated columns before Catalyst
                // can discard them in a downstream projection or filter.
                if (checkedExpression || dataset instanceof Plan.Source || dataset instanceof Plan.Group
                        || dataset instanceof Plan.Lookup || dataset instanceof Plan.Deduplicate
                        || dataset instanceof Plan.Projection p && p.selections().stream()
                                .anyMatch(selection -> !(selection.expression() instanceof Plan.Column))) {
                    long total = materialize(translated);
                    if (summary != null && total >= 0) summary.counted(dataset, total);
                }
                datasets.put(dataset.name(), translated);
            }
            if (preview != null) {
                // Materialization and threshold checks above run before this terminal sample.
                return datasets.get(preview.name()).takeAsList(limit).stream().map(row -> {
                    var values = new Object[row.size()];
                    for (int i = 0; i < values.length; i++) values[i] = row.get(i);
                    return values;
                }).toList();
            }
            for (int index = 0; index < prepared.outputs().size(); index++) {
                var output = prepared.outputs().get(index);
                var metric = summary == null ? null : summary.destination(index);
                if (metric != null) metric.started();
                try {
                    var data = outputColumns(datasets.get(output.dataset()), output);
                    switch (output.endpoint().format()) {
                        case CSV -> writeCsv(data, context.filePath(output.endpoint()), output.endpoint().csv(), metric);
                        case POSTGRESQL -> writePostgres(data, output, context.postgres(output.endpoint()), metric);
                        case JSON -> writeJson(data, output, context.filePath(output.endpoint()), metric);
                    }
                } catch (Exception failure) {
                    if (metric != null) metric.failed();
                    throw failure;
                }
            }
        } catch (Exception failure) {
            for (Throwable current = failure; current != null; current = current.getCause()) {
                if (current instanceof SparkThrowable raised && "USER_RAISED_EXCEPTION".equals(raised.getCondition())) {
                    // raise_error puts the DSL text in the parameter, separate from Spark's error class and SQLSTATE.
                    String reason = raised.getMessageParameters().get("errorMessage");
                    if (reason != null) {
                        throw new Backend.ExecutionFailure(FailureDetails.message(failure),
                                new IllegalArgumentException(reason, failure));
                    }
                }
            }
            throw failure;
        }
        return List.of();
    }

    private long materialize(Dataset<Row> data) {
        if (data.storageLevel().equals(StorageLevel.NONE())) {
            return data.persist(StorageLevel.MEMORY_AND_DISK()).count();
        }
        return -1;
    }

    private Dataset<Row> qualityCounts(Dataset<Row> rows) {
        return rows.agg(count(lit(1)).alias("total_records"), count(col(ERROR).getField("reason")).alias("invalid_records"));
    }

    private Dataset<Row> quality(Plan.Quality report, Plan.ErrorPolicy policy, Dataset<Row> rows, Dataset<Row> counts) {
        var stage = lit(report.owner()).alias("stage");
        if (counts == null) {
            boolean rule = report.breakdown() == Plan.QualityBreakdown.RULE;
            var key = col(ERROR).getField(rule ? "item" : "category");
            var name = rule ? "rule" : "category";
            return rows.filter(key.isNotNull()).groupBy(key.alias(name)).agg(count(lit(1)).alias("invalid_records"))
                    .select(stage, col(name), col("invalid_records"));
        }
        var total = col("total_records");
        var invalid = col("invalid_records");
        var accepted = total.minus(invalid);
        var percent = udf((UDF2<Long, Long, BigDecimal>) QualityMetrics::percent, type(Plan.PERCENTAGE));
        boolean skip = policy.action() == Plan.ErrorAction.SKIP;
        return counts.select(stage, total, accepted.alias("accepted_records"), invalid,
                (skip ? invalid : lit(0L)).alias("skipped_records"), (skip ? lit(0L) : invalid).alias("rejected_records"),
                percent.apply(accepted, total).alias("acceptance_percent"), percent.apply(invalid, total).alias("error_percent"));
    }

    private boolean hasCheckedExpression(Plan.Expr expression) {
        return contains(expression, this::requiresCheck);
    }

    private boolean requiresCheck(Plan.Expr expression) {
        return expression instanceof Plan.Cast cast && cast.conversion() != Plan.Conversion.IMPLICIT
                || expression instanceof Plan.Advanced;
    }

    private boolean contains(Plan.Expr expression, Predicate<Plan.Expr> matches) {
        if (matches.test(expression)) return true;
        return switch (expression) {
            case Plan.Cast cast -> contains(cast.operand(), matches);
            case Plan.Binary binary -> contains(binary.left(), matches) || contains(binary.right(), matches);
            case Plan.Unary unary -> contains(unary.operand(), matches);
            case Plan.Call call -> call.arguments().stream().anyMatch(argument -> contains(argument, matches));
            case Plan.Advanced call -> call.arguments().stream().anyMatch(argument -> contains(argument, matches));
            case Plan.Case conditional -> contains(conditional.otherwise(), matches) || conditional.branches().stream()
                    .anyMatch(branch -> contains(branch.condition(), matches) || contains(branch.value(), matches));
            default -> false;
        };
    }

    private Dataset<Row> translate(Plan.Dataset dataset, Map<String, Dataset<Row>> datasets,
                                   SparkSession spark, ExecutionContext context) {
        return switch (dataset) {
            case Plan.Rejected ignored -> throw new IllegalStateException("Rejected rows require a classified stage.");
            case Plan.Quality ignored -> throw new IllegalStateException("Quality reports require a classified stage.");
            case Plan.Profile profile -> profile(profile, datasets.get(profile.input()));
            case Plan.Source source -> read(source, spark, context);
            case Plan.Filter filter -> datasets.get(filter.input()).filter(expression(filter.predicate()));
            case Plan.Validate validation -> validate(validation, datasets.get(validation.input()));
            case Plan.Projection projection -> datasets.get(projection.input()).select(
                    projection.selections().stream().map(s -> expression(s.expression()).alias(s.name()))
                            .toArray(Column[]::new));
            case Plan.Distinct distinct -> datasets.get(distinct.input()).distinct();
            case Plan.Deduplicate dedup -> deduplicate(dedup, datasets.get(dedup.input()));
            case Plan.Union union -> {
                var rows = datasets.get(union.left()).union(datasets.get(union.right()));
                yield union.all() ? rows : rows.distinct();
            }
            case Plan.Sort sort -> datasets.get(sort.input()).coalesce(1).sortWithinPartitions(sort.order().stream()
                    .map(key -> orderColumn(col(key.column()), sort.schema().field(key.column()).type(), key.descending()))
                    .toArray(Column[]::new));
            case Plan.Limit limit -> datasets.get(limit.input()).limit(limit.count());
            case Plan.Join join -> join(join, datasets.get(join.left()), datasets.get(join.right()));
            case Plan.Lookup lookup -> lookup(lookup, datasets.get(lookup.input()), datasets.get(lookup.reference()));
            case Plan.Group group -> group(group, datasets.get(group.input()));
        };
    }

    private Dataset<Row> read(Plan.Source source, SparkSession spark, ExecutionContext context) {
        if (source.endpoint().format() == Plan.Format.CSV) {
            var raw = csvRows(source, spark, context);
            return raw.select(source.schema().fields().stream().map(f ->
                    cast(col(f.name()), Type.STRING, f.type(), false,
                            source.formats().get(f.name()), source.name() + "." + f.name())
                            .alias(f.name())).toArray(Column[]::new));
        }
        Dataset<Row> raw;
        if (source.endpoint().query()) {
            raw = queryRows(source, spark);
        } else {
            var settings = context.postgres(source.endpoint());
            raw = spark.read().jdbc(settings.jdbcUrl(),
                    "(" + PgSettings.readQuery(source) + ") etl_source", settings.jdbcProperties());
        }
        return raw.select(source.schema().fields().stream().map(f -> {
            var value = col(f.name());
            if (PgSettings.readsAsText(f.type())) {
                value = cast(value, Type.STRING, f.type(), false, null, source.name() + "." + f.name());
            } else {
                value = value.cast(type(f.type()));
            }
            return value.alias(f.name());
        }).toArray(Column[]::new));
    }

    private Dataset<Row> queryRows(Plan.Source source, SparkSession spark) {
        var fields = source.schema().fields().stream().map(field -> {
            var rawType = PgSettings.readsAsText(field.type()) ? DataTypes.StringType
                    : field.type().equals(Type.INTEGER) ? DataTypes.LongType : type(field.type());
            return DataTypes.createStructField(field.name(), rawType, true);
        }).toList();
        var names = source.schema().names().toArray(String[]::new);
        var types = source.schema().fields().stream().map(field -> field.type()).toArray(Type[]::new);
        var connection = source.endpoint().connection();
        var name = source.name();
        var queries = JavaSparkContext.fromSparkContext(spark.sparkContext())
                .parallelize(List.of(source.endpoint().location()), 1);
        var rows = queries.mapPartitions(partition -> readQueryRows(partition.next(), connection, name, names, types));
        return spark.createDataFrame(rows, DataTypes.createStructType(fields));
    }

    private static Iterator<Row> readQueryRows(String sql, Plan.PgConnection connection, String name,
                                               String[] names, Type[] types) throws SQLException {
        var reader = PgRead.openQuery(PgSettings.fromEnvironment(System.getenv(), connection), name, sql, names, types);
        TaskContext.get().addTaskCompletionListener((TaskCompletionListener) context -> {
            try {
                reader.close();
            } catch (SQLException failure) {
                throw new IllegalStateException(failure.getMessage(), failure);
            }
        });
        return new Iterator<>() {
            private Object[] pending;
            private boolean exhausted;

            @Override public boolean hasNext() {
                if (pending == null && !exhausted) {
                    try {
                        pending = reader.next();
                        exhausted = pending == null;
                    } catch (SQLException failure) {
                        throw new IllegalStateException(failure.getMessage(), failure);
                    }
                }
                return !exhausted;
            }

            @Override public Row next() {
                if (!hasNext()) throw new NoSuchElementException();
                var row = RowFactory.create(pending);
                pending = null;
                return row;
            }
        };
    }

    private Dataset<Row> csvRows(Plan.Source source, SparkSession spark, ExecutionContext context) {
        var fields = new ArrayList<>(source.schema().fields().stream()
                .map(f -> DataTypes.createStructField(f.name(), DataTypes.StringType, true)).toList());
        var options = source.endpoint().csv();
        boolean includeRaw = usesRawCsvColumns(source);
        if (includeRaw) {
            for (int i = 0; i < source.schema().fields().size(); i++) {
                fields.add(DataTypes.createStructField(CsvRecords.normalizedColumn(i), DataTypes.StringType, true));
            }
        }
        var header = source.schema().names();
        var paths = JavaSparkContext.fromSparkContext(spark.sparkContext())
                .parallelize(List.of(context.filePath(source.endpoint()).toString()), 1);
        var rows = paths.mapPartitions(pathsInPartition -> readCsvRows(pathsInPartition.next(), header, options, includeRaw));
        return spark.createDataFrame(rows, DataTypes.createStructType(fields));
    }

    private boolean usesRawCsvColumns(Plan.Source source) {
        return source.errors().recovers() && !source.endpoint().csv().nullValues().isEmpty();
    }

    private Dataset<Row> fileRows(Plan.Source source, SparkSession spark, ExecutionContext context) {
        var fields = new ArrayList<>(source.schema().fields().stream()
                .map(field -> DataTypes.createStructField(field.name(), DataTypes.StringType, true)).toList());
        for (int i = 0; i < source.schema().fields().size(); i++) {
            var target = source.schema().fields().get(i).type();
            fields.add(DataTypes.createStructField(FileRows.convertedColumn(i), convertedType(target), true));
        }
        ERROR_FIELDS.forEach(field -> fields.add(DataTypes.createStructField(fileError(field), DataTypes.StringType, true)));
        var specs = source.schema().fields().stream().map(field -> RowConversions.sourceSpec(source, field))
                .toArray(RowConversions.Spec[]::new);
        boolean failOnConversion = !source.errors().recovers();
        boolean multiple = source.endpoint().multipleFiles();
        var csv = source.endpoint().format() == Plan.Format.CSV ? source.endpoint().csv() : null;
        var selections = JavaSparkContext.fromSparkContext(spark.sparkContext())
                .parallelize(List.of(context.inputPaths(source.endpoint())), 1);
        var rows = selections.mapPartitions(partition -> readFileRows(partition.next(), multiple, specs, csv, failOnConversion));
        return spark.createDataFrame(rows, DataTypes.createStructType(fields));
    }

    private static String fileError(String field) { return "$file_error_" + field; }

    private record Classified(Dataset<Row> rows, Column[] valid) {}
    private record ConversionColumn(String name, Column value, RowConversions.Spec spec) {}

    private Classified classify(Plan.Recoverable stage, Dataset<Row> input) {
        return switch (stage) {
            case Plan.Validate validation -> new Classified(classifyValidation(validation, input),
                    Arrays.stream(input.columns()).map(org.apache.spark.sql.functions::col).toArray(Column[]::new));
            case Plan.Source source -> {
                var indexes = java.util.stream.IntStream.range(0, source.schema().fields().size());
                if (source.endpoint().format() == Plan.Format.JSON || source.endpoint().multipleFiles()) {
                    var diagnostics = ERROR_FIELDS.stream().map(field -> col(fileError(field)).alias(field)).toArray(Column[]::new);
                    var valid = indexes.mapToObj(index -> {
                        var field = source.schema().fields().get(index);
                        return col(FileRows.convertedColumn(index)).cast(type(field.type())).alias(field.name());
                    }).toArray(Column[]::new);
                    yield new Classified(input.withColumn(ERROR, struct(diagnostics)), valid);
                }
                yield classifyConversions(input, indexes.mapToObj(index -> {
                    var field = source.schema().fields().get(index);
                    var operand = usesRawCsvColumns(source) ? CsvRecords.normalizedColumn(index) : field.name();
                    return new ConversionColumn(field.name(), col(operand), RowConversions.sourceSpec(source, field));
                }).toList());
            }
            case Plan.Projection projection -> classifyConversions(input, projection.selections().stream().map(selection -> {
                if (selection.expression() instanceof Plan.Cast cast && cast.conversion() != Plan.Conversion.IMPLICIT) {
                    return new ConversionColumn(selection.name(), formatText(expression(cast.operand()), cast.operand().type()),
                            new RowConversions.Spec(selection.name(), cast.operand().type(), cast.type(),
                                    cast.conversion() == Plan.Conversion.TRUNCATE, cast.format(), cast.label()));
                }
                return new ConversionColumn(selection.name(), expression(selection.expression()), null);
            }).toList());
        };
    }

    private Classified classifyConversions(Dataset<Row> input, List<ConversionColumn> columns) {
        var selected = new ArrayList<Column>();
        selected.add(col("*"));
        var operands = new ArrayList<Column>();
        var specs = new ArrayList<RowConversions.Spec>();
        var fields = new ArrayList<org.apache.spark.sql.types.StructField>();
        var valid = new Column[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            var column = columns.get(i);
            var name = "$result" + i;
            if (column.spec() == null) {
                selected.add(column.value().alias(name));
                valid[i] = col(name).alias(column.name());
            } else {
                var target = column.spec().to();
                fields.add(DataTypes.createStructField(name, convertedType(target), true));
                specs.add(column.spec());
                operands.add(column.value().alias(name));
                valid[i] = col(CONVERTED).getField(name).cast(type(target)).alias(column.name());
            }
        }
        ERROR_FIELDS.forEach(field -> fields.add(DataTypes.createStructField(field, DataTypes.StringType, true)));
        var conversions = specs.toArray(RowConversions.Spec[]::new);
        var evaluate = udf((UDF1<Row, Row>) row -> {
            var values = new String[conversions.length];
            for (int i = 0; i < values.length; i++) values[i] = row.getString(i);
            return RowFactory.create(RowConversions.classify(values, conversions));
        }, DataTypes.createStructType(fields));
        selected.add(evaluate.apply(struct(operands.toArray(Column[]::new))).alias(CONVERTED));
        var rows = input.select(selected.toArray(Column[]::new)).withColumn(ERROR,
                struct(ERROR_FIELDS.stream().map(field -> col(CONVERTED).getField(field).alias(field)).toArray(Column[]::new)));
        return new Classified(rows, valid);
    }

    private DataType convertedType(Type type) {
        return type.temporal() ? DataTypes.StringType : type.equals(Type.INTEGER) ? DataTypes.LongType : type(type);
    }

    private Dataset<Row> classifyValidation(Plan.Validate validation, Dataset<Row> input) {
        var rows = input.withColumn(ERROR, lit(null).cast("struct<item:string,category:string,reason:string>"));
        for (var rule : validation.rules()) {
            Column failure;
            switch (rule) {
                case Plan.Check check -> {
                    var predicate = whenCondition(check.predicate());
                    failure = when(predicate.isNull(), diagnostic(check, Plan.ErrorCategory.CHECK_NULL, check.reason(true)))
                            .when(not(predicate), diagnostic(check, Plan.ErrorCategory.CHECK_FALSE, check.reason(false)));
                }
                case Plan.Required required -> {
                    var value = expression(required.column());
                    failure = when(value.isNull(), diagnostic(required, Plan.ErrorCategory.REQUIRED, required.reason("NULL")));
                    if (required.column().type().isString()) {
                        failure = failure.when(value.equalTo(""),
                                        diagnostic(required, Plan.ErrorCategory.REQUIRED, required.reason("empty")))
                                .when(regexp_replace(value, TypeValues.EDGE_WHITESPACE, "").equalTo(""),
                                        diagnostic(required, Plan.ErrorCategory.REQUIRED, required.reason("whitespace-only")));
                    }
                }
                case Plan.Unique unique -> {
                    var keys = unique.keys().stream().map(org.apache.spark.sql.functions::col).toArray(Column[]::new);
                    var matches = count(lit(1)).over(Window.partitionBy(keys));
                    failure = when(matches.gt(1), diagnostic(unique, Plan.ErrorCategory.DUPLICATE_KEY, unique.reason()));
                }
            }
            rows = rows.withColumn(ERROR, when(col(ERROR).isNull(), failure).otherwise(col(ERROR)));
        }
        return rows;
    }

    private Column diagnostic(Plan.ValidationRule rule, Plan.ErrorCategory category, String reason) {
        return struct(lit(rule.name()).alias("item"), lit(category.name()).alias("category"), lit(rule.explain(reason)).alias("reason"));
    }

    private static Iterator<Row> readCsvRows(String path, List<String> header, CsvOptions options, boolean includeRaw)
            throws IOException {
        var records = new CsvRecords(Path.of(path), header, options);
        TaskContext.get().addTaskCompletionListener((TaskCompletionListener) context -> {
            try {
                records.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
        return new Iterator<>() {
            @Override public boolean hasNext() { return records.hasNext(); }
            @Override public Row next() { return RowFactory.create((Object[]) (includeRaw ? records.nextWithRaw() : records.next())); }
        };
    }

    private static Iterator<Row> readFileRows(List<String> paths, boolean multiple, RowConversions.Spec[] specs,
                                              CsvOptions csv, boolean failOnConversion) {
        var records = csv == null ? FileRows.json(paths, multiple, specs, failOnConversion)
                : FileRows.csv(paths, specs, csv, failOnConversion);
        TaskContext.get().addTaskCompletionListener((TaskCompletionListener) context -> {
            try {
                records.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
        return new Iterator<>() {
            @Override public boolean hasNext() { return records.hasNext(); }
            @Override public Row next() { return RowFactory.create(records.next()); }
        };
    }

    private Dataset<Row> join(Plan.Join join, Dataset<Row> left, Dataset<Row> right) {
        var selected = new Column[join.schema().fields().size()];
        int index = 0;
        for (var field : left.columns()) selected[index] = col("left_input." + field).alias(join.schema().fields().get(index++).name());
        for (var field : right.columns()) selected[index] = col("right_input." + field).alias(join.schema().fields().get(index++).name());
        return joinRows(left, right, join.keys(), join.kind() == Plan.JoinKind.LEFT).select(selected);
    }

    private Dataset<Row> deduplicate(Plan.Deduplicate dedup, Dataset<Row> input) {
        var names = dedup.schema().names();
        var values = java.util.stream.IntStream.range(0, names.size()).mapToObj(index -> "value_" + index).toList();
        var data = input.toDF(values.toArray(String[]::new)).distinct();
        var partition = dedup.keys().stream().map(key -> col(values.get(names.indexOf(key)))).toArray(Column[]::new);
        var grouping = java.util.stream.Stream.concat(dedup.keys().stream(), dedup.order().stream().map(Plan.OrderKey::column))
                .distinct().map(key -> col(values.get(names.indexOf(key)))).toArray(Column[]::new);
        var order = dedup.order().stream().map(key -> orderColumn(col(values.get(names.indexOf(key.column()))),
                dedup.schema().field(key.column()).type(), key.descending())).toArray(Column[]::new);
        var candidates = data.groupBy(grouping).agg(count(lit(1)).alias("dedup_matches"),
                first(struct(values.stream().map(org.apache.spark.sql.functions::col).toArray(Column[]::new))).alias("dedup_row"));
        var best = bestRank(candidates, partition, order, "dedup_rank");
        var valid = when(col("dedup_matches").gt(1), raise_error(lit(dedup.tieError())).cast(DataTypes.BooleanType))
                .otherwise(true);
        var selected = java.util.stream.IntStream.range(0, names.size())
                .mapToObj(index -> col("dedup_row." + values.get(index)).alias(names.get(index))).toArray(Column[]::new);
        return best.filter(observablePredicate(valid)).select(selected);
    }

    private Column orderColumn(Column value, Type type, boolean descending) {
        // Hop compares Java strings by UTF-16 code units. Use the same binary order in Spark.
        if (type.isString()) value = hex(encode(value, "UTF-16BE"));
        return descending ? value.desc_nulls_last() : value.asc_nulls_last();
    }

    private Dataset<Row> bestRank(Dataset<Row> candidates, Column[] keys, Column[] order, String rank) {
        var ranking = Window.partitionBy(keys).orderBy(order);
        return candidates.withColumn(rank, row_number().over(ranking)).filter(col(rank).equalTo(1));
    }

    private Dataset<Row> joinRows(Dataset<Row> left, Dataset<Row> right, List<Plan.JoinKey> keys, boolean keepUnmatched) {
        Column condition = lit(true);
        for (var key : keys) {
            DataType keyType = type(key.type());
            condition = condition.and(col("left_input." + key.left()).cast(keyType)
                    .equalTo(col("right_input." + key.right()).cast(keyType)));
        }
        return left.alias("left_input").join(right.alias("right_input"), condition, keepUnmatched ? "left_outer" : "inner");
    }

    private Dataset<Row> lookup(Plan.Lookup lookup, Dataset<Row> source, Dataset<Row> reference) {
        var keys = new ArrayList<Plan.JoinKey>();
        var keyColumns = new ArrayList<Column>();
        var normalized = new ArrayList<Column>();
        Column nonNullKeys = lit(true);
        for (var key : lookup.keys()) {
            String name = "lookup_key_" + keys.size();
            keys.add(new Plan.JoinKey(key.left(), name, key.type()));
            keyColumns.add(col(name));
            normalized.add(col(key.right()).cast(type(key.type())).alias(name));
            nonNullKeys = nonNullKeys.and(col(name).isNotNull());
        }
        var specs = new ArrayList<Column>();
        specs.add(count(lit(1)).alias("lookup_matches"));
        var selected = new ArrayList<Column>();
        for (var field : source.columns()) selected.add(col("left_input." + field));
        for (int i = 0; i < lookup.columns().size(); i++) {
            var column = lookup.columns().get(i);
            String name = "lookup_value_" + i;
            normalized.add(col(column.column()).alias(name));
            specs.add(first(col(name), false).alias(name));
            selected.add(col("right_input." + name).alias(column.alias()));
        }
        var grouping = new ArrayList<>(keyColumns);
        if (lookup.order() != null) {
            normalized.add(col(lookup.order().column()).alias("lookup_order"));
            grouping.add(col("lookup_order"));
        }
        var candidates = reference.select(normalized.toArray(Column[]::new)).filter(nonNullKeys)
                .groupBy(grouping.toArray(Column[]::new))
                .agg(specs.getFirst(), specs.subList(1, specs.size()).toArray(Column[]::new));
        if (lookup.order() != null) {
            var order = col("lookup_order");
            candidates = bestRank(candidates, keyColumns.toArray(Column[]::new),
                    new Column[]{lookup.order().descending() ? order.desc_nulls_last() : order.asc_nulls_last()}, "lookup_rank");
        }
        var joined = joinRows(source, candidates, keys, lookup.unmatched() != Plan.Unmatched.DROP);
        var matches = col("right_input.lookup_matches");
        var valid = when(matches.gt(1), raise_error(lit(lookup.duplicateError())).cast(DataTypes.BooleanType));
        if (lookup.unmatched() == Plan.Unmatched.FAIL) {
            valid = valid.when(matches.isNull(), raise_error(lit(lookup.unmatchedError())).cast(DataTypes.BooleanType));
        }
        // Check only joined rows. Catalyst can otherwise push the duplicate check into the reference input.
        return joined.filter(observablePredicate(valid.otherwise(true))).select(selected.toArray(Column[]::new));
    }

    private Dataset<Row> validate(Plan.Validate validation, Dataset<Row> input) {
        for (var rule : validation.rules()) {
            input = switch (rule) {
                case Plan.Check check -> {
                    var predicate = expression(check.predicate());
                    var valid = when(predicate, lit(true)).when(predicate.isNull(),
                            validationFailure(validation, check, "CHECK evaluated to NULL."))
                            .otherwise(validationFailure(validation, check, "CHECK evaluated to FALSE."));
                    yield input.filter(observablePredicate(valid));
                }
                case Plan.Required required -> {
                    var value = expression(required.column());
                    var valid = when(value.isNull(), validationFailure(validation, required, required.reason("NULL")));
                    if (required.column().type().isString()) {
                        valid = valid.when(value.equalTo(""), validationFailure(validation, required, required.reason("empty")))
                                .when(regexp_replace(value, TypeValues.EDGE_WHITESPACE, "").equalTo(""),
                                        validationFailure(validation, required, required.reason("whitespace-only")));
                    }
                    yield input.filter(observablePredicate(valid.otherwise(true)));
                }
                case Plan.Unique unique -> {
                    var keys = unique.keys().stream().map(org.apache.spark.sql.functions::col).toArray(Column[]::new);
                    String countName = "$validation_count";
                    var counted = input.withColumn(countName, count(lit(1)).over(Window.partitionBy(keys)));
                    var valid = when(col(countName).gt(1), validationFailure(validation, unique, unique.reason()))
                            .otherwise(true);
                    yield counted.filter(observablePredicate(valid)).drop(countName);
                }
            };
        }
        return input;
    }

    private Column validationFailure(Plan.Validate validation, Plan.ValidationRule rule, String reason) {
        return raise_error(lit(validation.failure(rule, reason))).cast(DataTypes.BooleanType);
    }

    private Dataset<Row> group(Plan.Group group, Dataset<Row> input) {
        var grouped = input.groupBy(group.keys().stream().map(org.apache.spark.sql.functions::col).toArray(Column[]::new));
        var aggregates = group.aggregates().stream().map(aggregate -> {
            var value = switch (aggregate.function()) {
                case COUNT -> count(aggregate.column() == null ? lit(1) : col(aggregate.column()));
                case SUM, AVG -> decimalAggregate(aggregate, input);
                case MIN -> min(col(aggregate.column()));
                case MAX -> max(col(aggregate.column()));
            };
            return value.alias(aggregate.alias());
        }).toArray(Column[]::new);
        return grouped.agg(aggregates[0], Arrays.copyOfRange(aggregates, 1, aggregates.length));
    }

    private Dataset<Row> profile(Plan.Profile profile, Dataset<Row> input) {
        var total = count(lit(1));
        var percent = udf((UDF2<Long, Long, BigDecimal>) QualityMetrics::percent, type(Plan.PERCENTAGE));
        var records = profile.columns().stream().map(column -> {
            var value = col(column.name());
            var metricType = column.type();
            var nonNull = count(value);
            var missing = total.minus(nonNull);
            var empty = lit(null).cast(DataTypes.LongType);
            var whitespace = empty;
            if (metricType.isString()) {
                var blank = regexp_replace(value, TypeValues.EDGE_WHITESPACE, "").equalTo("");
                empty = count(when(value.equalTo(""), lit(1)));
                whitespace = count(when(value.notEqual("").and(blank), lit(1)));
            }
            var minimum = lit(null).cast(DataTypes.StringType);
            var maximum = minimum;
            var average = minimum;
            if (metricType.numeric() || metricType.temporal()) {
                minimum = formatText(min(value), metricType);
                maximum = formatText(max(value), metricType);
            }
            if (metricType.numeric()) {
                var meanType = metricType.averageType();
                var aggregate = new Plan.Aggregate(Plan.Function.AVG, column.name(), column.name(), meanType);
                average = formatText(decimalAggregate(aggregate, input), meanType);
            }
            var metrics = new Column[]{lit(column.name()), lit(metricType.toString()), total, nonNull, missing,
                    percent.apply(missing, total), countDistinct(value), empty, whitespace, minimum, maximum, average};
            return struct(java.util.stream.IntStream.range(0, metrics.length)
                    .mapToObj(index -> metrics[index].alias(profile.schema().fields().get(index).name()))
                    .toArray(Column[]::new));
        }).toArray(Column[]::new);
        return input.agg(array(records).alias("$profile_results"))
                .select(explode(col("$profile_results")).alias("$metric")).select("$metric.*");
    }

    private Column decimalAggregate(Plan.Aggregate aggregate, Dataset<Row> input) {
        Column argument = col(aggregate.column());
        var inputType = input.schema().apply(aggregate.column()).dataType();
        int scale = inputType instanceof DecimalType decimal ? decimal.scale() : 0;
        if (!(inputType instanceof DecimalType)) argument = argument.cast(type(Type.LONG.asDecimal()));
        var total = exactSum(argument, scale);
        Type result = aggregate.type();
        String label = aggregate.function() + " " + aggregate.alias();
        if (aggregate.function() == Plan.Function.SUM) {
            return udf((UDF1<String, BigDecimal>) text -> text == null ? null
                    : exact(new BigDecimal(text), result, label), type(result)).apply(total);
        }
        return udf((UDF2<String, Long, BigDecimal>) (text, count) -> text == null || count == 0 ? null
                : quotient(new BigDecimal(text), BigDecimal.valueOf(count), result, label), type(result))
                .apply(total, count(argument));
    }

    private Column exactSum(Column value, int scale) {
        // Two base-10^19 parts let native SUM accumulate up to Long.MAX_VALUE rows
        // within Spark's 38-digit limit, even when large intermediate totals cancel.
        var partType = DataTypes.createDecimalType(28, 0);
        var high = udf((UDF1<BigDecimal, BigDecimal>) n -> n == null ? null
                : new BigDecimal(n.setScale(scale).unscaledValue().divide(SUM_BASE)), partType);
        var low = udf((UDF1<BigDecimal, BigDecimal>) n -> n == null ? null
                : new BigDecimal(n.setScale(scale).unscaledValue().remainder(SUM_BASE)), partType);
        return udf((UDF2<BigDecimal, BigDecimal, String>) (upper, lower) -> upper == null ? null
                : new BigDecimal(upper.toBigIntegerExact().multiply(SUM_BASE).add(lower.toBigIntegerExact()), scale)
                        .toPlainString(), DataTypes.StringType)
                .apply(sum(high.apply(value)), sum(low.apply(value)));
    }

    private Column expression(Plan.Expr expr) {
        return switch (expr) {
            case Plan.Column column -> col(column.name());
            case Plan.Literal literal -> lit(literal.value()).cast(type(literal.type()));
            case Plan.Cast cast -> {
                var input = expression(cast.operand());
                yield cast.conversion() == Plan.Conversion.IMPLICIT ? input.cast(type(cast.type()))
                        : cast(input, cast.operand().type(), cast.type(), cast.conversion() == Plan.Conversion.TRUNCATE,
                                cast.format(), cast.label());
            }
            case Plan.Unary unary -> {
                var value = expression(unary.operand());
                yield switch (unary.operator()) {
                    case "IS NULL" -> value.isNull();
                    case "IS NOT NULL" -> value.isNotNull();
                    case "NOT" -> not(value);
                    case "+" -> value.cast(type(unary.type()));
                    case "-" -> negate(value.cast(type(unary.type())));
                    default -> throw new IllegalStateException(unary.operator());
                };
            }
            case Plan.Binary binary -> binary(binary);
            case Plan.Call call -> call(call);
            case Plan.Advanced advanced -> advanced(advanced);
            case Plan.Case conditional -> conditional(conditional);
        };
    }

    private Column advanced(Plan.Advanced call) {
        var first = expression(call.arguments().getFirst());
        String function = call.function().name();
        String label = call.label();
        Type result = call.type();
        if (call.function().numeric()) {
            if (result.isDecimal()) {
                return udf((UDF1<BigDecimal, BigDecimal>) value ->
                        exact(ScalarValues.decimal(function, value, result.scale()), result, label), type(result)).apply(first);
            }
            return udf((UDF1<Long, Long>) value -> ScalarValues.integral(function, value, result.equals(Type.INTEGER), label),
                    DataTypes.LongType).apply(first.cast(DataTypes.LongType)).cast(type(result));
        }
        var text = formatText(first, call.arguments().getFirst().type());
        return switch (call.function()) {
            case SECOND -> udf((UDF1<String, BigDecimal>) ScalarValues::second, type(result)).apply(text);
            case YEAR, MONTH, DAY, HOUR, MINUTE -> udf((UDF1<String, Long>) value -> ScalarValues.extract(function, value),
                    DataTypes.LongType).apply(text).cast(type(result));
            case DATE_DIFF, TIMESTAMP_DIFF -> {
                var second = call.arguments().get(1);
                String unit = call.unit().name();
                boolean date = call.function() == Plan.AdvancedFunction.DATE_DIFF;
                yield udf((UDF2<String, String, Long>) (start, end) -> ScalarValues.difference(start, end, unit, date),
                        DataTypes.LongType).apply(text, formatText(expression(second), second.type()));
            }
            default -> {
                String unit = call.unit().name();
                boolean date = result.equals(Type.DATE);
                boolean subtract = function.endsWith("_SUB");
                yield udf((UDF2<String, Long, String>) (value, amount) ->
                                ScalarValues.shift(value, amount, unit, date, subtract, label), DataTypes.StringType)
                        .apply(text, expression(call.arguments().get(1))).cast(type(result));
            }
        };
    }

    private Column conditional(Plan.Case conditional) {
        var first = conditional.branches().getFirst();
        var result = when(whenCondition(first.condition()), expression(first.value()));
        for (var branch : conditional.branches().subList(1, conditional.branches().size())) {
            result = result.when(whenCondition(branch.condition()), expression(branch.value()));
        }
        return result.otherwise(expression(conditional.otherwise()));
    }

    private Column whenCondition(Plan.Expr condition) {
        var predicate = expression(condition);
        boolean checked = contains(condition, part -> requiresCheck(part)
                || part instanceof Plan.Binary binary && binary.type().numeric()
                || part instanceof Plan.Unary unary && unary.operator().equals("-") && unary.type().equals(Type.LONG));
        if (!checked) return predicate;
        // Catalyst may discard a deterministic WHEN whose result equals the fallback.
        // Keep checked conditions observable while leaving branch selection to Spark.
        return observablePredicate(predicate);
    }

    private Column observablePredicate(Column predicate) {
        return udf((UDF1<Boolean, Boolean>) value -> value, DataTypes.BooleanType)
                .asNondeterministic().apply(predicate);
    }

    private Column call(Plan.Call call) {
        var arguments = call.arguments().stream().map(this::expression).toArray(Column[]::new);
        if (call.function() == Plan.ScalarFunction.COALESCE) return coalesce(arguments);
        return switch (call.function()) {
            case TRIM -> regexp_replace(arguments[0], TypeValues.EDGE_WHITESPACE, "");
            case REPLACE -> replace(arguments[0], arguments[1], arguments[2]);
            case UPPER -> udf((UDF1<String, String>) text -> text == null ? null : text.toUpperCase(Locale.ROOT),
                    DataTypes.StringType).apply(arguments[0]);
            case LOWER -> udf((UDF1<String, String>) text -> text == null ? null : text.toLowerCase(Locale.ROOT),
                    DataTypes.StringType).apply(arguments[0]);
            default -> throw new IllegalStateException("Unexpected string function " + call.function());
        };
    }

    private Column binary(Plan.Binary binary) {
        var left = expression(binary.left());
        var right = expression(binary.right());
        Type result = binary.type();
        String operator = binary.operator();
        if (result.isDecimal()) {
            String label = "Arithmetic '" + operator + "'";
            return udf((UDF2<BigDecimal, BigDecimal, BigDecimal>) (a, b) -> {
                if (a == null || b == null) return null;
                return switch (operator) {
                    case "+" -> exact(a.add(b), result, label);
                    case "-" -> exact(a.subtract(b), result, label);
                    case "*" -> exact(a.multiply(b), result, label);
                    case "/" -> quotient(a, b, result, label);
                    default -> throw new IllegalStateException(operator);
                };
            }, type(result)).apply(decimalOperand(left, binary.left().type()), decimalOperand(right, binary.right().type()));
        }
        if (result.equals(Type.LONG)) {
            left = left.cast(DataTypes.LongType);
            right = right.cast(DataTypes.LongType);
            return switch (operator) {
                case "+" -> left.plus(right);
                case "-" -> left.minus(right);
                case "*" -> left.multiply(right);
                default -> throw new IllegalStateException(operator);
            };
        }
        if (binary.left().type().isDecimal() || binary.right().type().isDecimal()) {
            var ordering = udf((UDF2<BigDecimal, BigDecimal, Integer>) (a, b) ->
                    a == null || b == null ? null : a.compareTo(b), DataTypes.IntegerType)
                    .apply(decimalOperand(left, binary.left().type()), decimalOperand(right, binary.right().type()));
            return comparison(operator, ordering, lit(0));
        }
        if ((operator.equals("AND") || operator.equals("OR")) && hasCheckedExpression(binary)) {
            // Both inputs to this scalar expression are evaluated for each row.
            boolean and = operator.equals("AND");
            return udf((UDF2<Boolean, Boolean, Boolean>) (a, b) -> {
                Boolean decisive = !and;
                if (decisive.equals(a) || decisive.equals(b)) return decisive;
                if (a == null || b == null) return null;
                return and;
            }, DataTypes.BooleanType).apply(left, right);
        }
        return switch (operator) {
            case "AND" -> left.and(right);
            case "OR" -> left.or(right);
            default -> comparison(operator, left, right);
        };
    }

    private Column comparison(String operator, Column left, Column right) {
        return switch (operator) {
            case "=" -> left.equalTo(right);
            case "<>", "!=" -> left.notEqual(right);
            case "<" -> left.lt(right);
            case "<=" -> left.leq(right);
            case ">" -> left.gt(right);
            case ">=" -> left.geq(right);
            default -> throw new IllegalStateException(operator);
        };
    }

    private Column decimalOperand(Column value, Type from) {
        return from.isDecimal() ? value : value.cast(type(from.asDecimal()));
    }

    private static BigDecimal exact(BigDecimal value, Type type, String label) {
        return TypeValues.exactDecimal(value, type.precision(), type.scale(), label);
    }

    private static BigDecimal quotient(BigDecimal numerator, BigDecimal denominator, Type type, String label) {
        return exact(numerator.divide(denominator, type.scale(), RoundingMode.HALF_UP), type, label);
    }

    private Column cast(Column value, Type from, Type to, boolean truncate, TextFormat format, String label) {
        if (from.equals(to)) return value;
        if (to.temporal()) {
            if (from.equals(Type.DATE)) return value.cast(type(to));
            if (from.equals(Type.TIMESTAMP)) {
                return udf((UDF1<String, String>) text -> TypeValues.timestampToDate(text, truncate, label),
                        DataTypes.StringType).apply(formatText(value, from)).cast(type(to));
            }
            var temporal = (TextFormat.Temporal) format;
            UDF1<String, String> parse = to.equals(Type.DATE)
                    ? text -> TypeValues.date(text, temporal, label) : text -> TypeValues.timestamp(text, temporal, label);
            return udf(parse, DataTypes.StringType).apply(value).cast(type(to));
        }
        if (to.isString()) {
            var text = formatText(value, from);
            if (format != null) {
                text = udf((UDF1<String, String>) canonical -> TypeValues.format(canonical, from, format, label),
                        DataTypes.StringType).apply(text);
            }
            return to.length() == 0 ? text : boundedString(text, to.length(), label);
        }
        if (to.isDecimal()) {
            if (from.isString()) {
                return udf((UDF1<String, BigDecimal>) text ->
                        exact(TypeValues.parseNumber(text, to, (TextFormat.Number) format, label), to, label),
                        type(to)).apply(value);
            }
            return udf((UDF1<BigDecimal, BigDecimal>) n -> exact(n, to, label), type(to))
                    .apply(decimalOperand(value, from));
        }
        if (to.equals(Type.BOOLEAN)) {
            return udf((UDF1<String, Boolean>) text -> TypeValues.parseBoolean(text, label), DataTypes.BooleanType)
                    .apply(value);
        }
        if (from.isString()) {
            return udf((UDF1<String, Long>) text ->
                    TypeValues.integral(TypeValues.parseNumber(text, to, (TextFormat.Number) format, label), to, false, label),
                    DataTypes.LongType).apply(value).cast(type(to));
        }
        return udf((UDF1<BigDecimal, Long>) number -> TypeValues.integral(number, to, truncate, label),
                DataTypes.LongType).apply(decimalOperand(value, from)).cast(type(to));
    }

    private Column formatText(Column value, Type from) {
        return switch (from.kind()) {
            case STRING -> value;
            case DECIMAL -> udf((UDF1<BigDecimal, String>) n -> n == null ? null : n.toPlainString(),
                    DataTypes.StringType).apply(value);
            case TIMESTAMP -> date_format(value, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
            default -> value.cast(DataTypes.StringType);
        };
    }

    private Column boundedString(Column value, int length, String label) {
        return udf((UDF1<String, String>) text -> TypeValues.boundedString(text, length, label), DataTypes.StringType)
                .apply(value);
    }

    private Dataset<Row> outputColumns(Dataset<Row> data, Plan.Output output) {
        return data.select(output.schema().fields().stream().map(field -> {
            var value = col(field.name());
            var type = field.type();
            if (type.temporal() || type.isDecimal() && output.endpoint().format() == Plan.Format.CSV) {
                value = formatText(value, type);
            }
            return value.alias(field.name());
        }).toArray(Column[]::new));
    }

    private void writeRows(Dataset<Row> data, DestinationStage stage, int width, ExecutionSummary.Destination metric)
            throws Exception {
        var rows = data.toLocalIterator();
        var values = new Object[width];
        while (rows.hasNext()) {
            var row = rows.next();
            for (int i = 0; i < width; i++) values[i] = row.get(i);
            stage.add(values);
            if (metric != null) metric.added();
        }
        stage.publish();
        if (metric != null) metric.published();
    }

    private void writeJson(Dataset<Row> data, Plan.Output output, Path destination, ExecutionSummary.Destination metric)
            throws IOException {
        try (var stage = new StagedJson(destination, output.schema())) {
            writeRows(data, stage, output.schema().fields().size(), metric);
        } catch (Exception failure) {
            throw new IOException("JSON destination '" + destination + "': " + failure.getMessage(), failure);
        }
    }

    private void writePostgres(Dataset<Row> data, Plan.Output output, PgSettings settings, ExecutionSummary.Destination metric)
            throws IOException {
        try (var load = new PgLoad(settings, output)) {
            writeRows(data, load, output.schema().fields().size(), metric);
        } catch (Exception failure) {
            throw new IOException(PgSettings.destinationLabel(output) + ": " + failure.getMessage(), failure);
        }
    }

    private DataType type(Type type) {
        return switch (type.kind()) {
            case STRING -> DataTypes.StringType;
            case INTEGER -> DataTypes.IntegerType;
            case LONG -> DataTypes.LongType;
            case DECIMAL -> DataTypes.createDecimalType(type.precision(), type.scale());
            case BOOLEAN -> DataTypes.BooleanType;
            case DATE -> DataTypes.DateType;
            case TIMESTAMP -> DataTypes.TimestampNTZType;
        };
    }

    private void writeCsv(Dataset<Row> data, Path destination, CsvOptions options, ExecutionSummary.Destination metric)
            throws IOException {
        try {
            stageCsv(data, destination, options, metric);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IOException("CSV destination '" + destination + "': interrupted while reading the write count.", stopped);
        } catch (IOException | RuntimeException failure) {
            throw new IOException("CSV destination '" + destination + "': " + failure.getMessage(), failure);
        }
    }

    private void stageCsv(Dataset<Row> data, Path destination, CsvOptions options, ExecutionSummary.Destination metric)
            throws IOException, InterruptedException {
        Files.createDirectories(destination.getParent());
        var work = Files.createTempDirectory(destination.getParent(), ".etl-spark-");
        try {
            var parts = work.resolve("parts");
            // Spark's CSV writer can normalize line breaks inside a field and drop a single NULL cell.
            // Emit complete records through the text writer, including a blank record for a one-column NULL.
            var cells = Arrays.stream(data.columns()).map(name -> {
                var value = col(name).cast(DataTypes.StringType);
                return when(value.isNull(), lit(""))
                        .otherwise(concat(lit("\""), replace(value, lit("\""), lit("\"\"")), lit("\"")));
            }).toArray(Column[]::new);
            var formatted = data.select(concat_ws(options.delimiter(), cells)).coalesce(1);
            var observation = metric == null ? null : Observation.apply();
            if (observation != null) formatted = formatted.observe(observation, count(lit(1)).alias("records"));
            // Hadoop's Path string constructor escapes the path itself, including spaces and percent signs.
            formatted.write().option("lineSep", "\n").text(parts.toString());
            try (var files = Files.list(parts)) {
                var part = files.filter(path -> path.getFileName().toString().startsWith("part-"))
                        .findFirst().orElseThrow(() -> new IOException("Spark produced no CSV rows file."));
                try (var records = Files.newBufferedReader(part, StandardCharsets.UTF_8);
                     var output = new StagedCsv(destination.toString(), options, Arrays.asList(data.columns()))) {
                    output.copyRecords(records);
                    if (observation != null) metric.staged(((Number) observation.getAsJava().get("records")).longValue());
                    output.publish();
                    if (metric != null) metric.published();
                }
            }
        } finally {
            try (var files = Files.walk(work)) {
                for (var path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }
}
