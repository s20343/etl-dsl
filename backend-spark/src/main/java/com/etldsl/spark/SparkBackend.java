package com.etldsl.spark;

import static org.apache.spark.sql.functions.*;

import com.etldsl.backend.Backend;
import com.etldsl.backend.ExecutionContext;
import com.etldsl.backend.PgSettings;
import com.etldsl.ir.Plan;
import com.etldsl.types.Type;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;

public final class SparkBackend implements Backend {
    private static final DataType DECIMAL = DataTypes.createDecimalType(Type.DECIMAL_PRECISION, Type.DECIMAL_SCALE);
    // Compute the quotient at the DSL scale in one rounding step. Spark's native
    // decimal division and AVG use intermediate scales before the final cast.
    private static final UDF2<BigDecimal, BigDecimal, BigDecimal> QUOTIENT = SparkBackend::decimalQuotient;
    private static final UDF2<BigDecimal, Long, BigDecimal> MEAN =
            (total, count) -> count == null || count == 0 ? null : decimalQuotient(total, BigDecimal.valueOf(count));

    @Override public String name() { return "spark"; }

    @Override
    public void run(Plan plan, ExecutionContext context) throws Exception {
        context.checkFiles(plan, true);
        context.postgres().checkSchemas(plan);
        var builder = SparkSession.builder().appName(plan.name()).master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.sql.ansi.enabled", "true")
                .config("spark.sql.caseSensitive", "true")
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.sql.decimalOperations.allowPrecisionLoss", "false")
                .config("spark.sql.csv.parser.columnPruning.enabled", "false");
        if (System.getProperty("os.name").startsWith("Windows")) {
            builder.config("spark.hadoop.fs.file.impl", WindowsLocalFileSystem.class.getName());
        }
        try (var spark = builder.getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            var datasets = new HashMap<String, Dataset<Row>>();
            for (var dataset : ExecutionContext.requiredDatasets(plan)) {
                datasets.put(dataset.name(), translate(dataset, datasets, spark, context));
            }
            for (var output : plan.outputs()) {
                var data = datasets.get(output.dataset());
                switch (output.endpoint().format()) {
                    case CSV -> writeCsv(data, context.csvPath(output.endpoint()));
                    case POSTGRESQL -> data.coalesce(1).write().mode(SaveMode.Append)
                            .jdbc(context.postgres().jdbcUrl(), PgSettings.quotedTable(output.endpoint().location()),
                                    context.postgres().jdbcProperties());
                }
            }
        }
    }

    private Dataset<Row> translate(Plan.Dataset dataset, Map<String, Dataset<Row>> datasets,
                                   SparkSession spark, ExecutionContext context) {
        return switch (dataset) {
            case Plan.Source source -> read(source, spark, context);
            case Plan.Filter filter -> datasets.get(filter.input()).filter(expression(filter.predicate()));
            case Plan.Projection projection -> datasets.get(projection.input()).select(
                    projection.selections().stream().map(s -> expression(s.expression()).alias(s.name()))
                            .toArray(Column[]::new));
            case Plan.Distinct distinct -> datasets.get(distinct.input()).distinct();
            case Plan.Join join -> join(join, datasets.get(join.left()), datasets.get(join.right()));
            case Plan.Group group -> group(group, datasets.get(group.input()));
        };
    }

    private Dataset<Row> read(Plan.Source source, SparkSession spark, ExecutionContext context) {
        if (source.endpoint().format() == Plan.Format.CSV) {
            var fields = source.schema().fields().stream()
                    .map(f -> DataTypes.createStructField(f.name(), DataTypes.StringType, true)).toList();
            var raw = spark.read().schema(DataTypes.createStructType(fields))
                    .option("header", true).option("enforceSchema", false).option("mode", "FAILFAST")
                    .option("encoding", "UTF-8").option("quote", "\"").option("escape", "\"")
                    .option("multiLine", true).option("unescapedQuoteHandling", "RAISE_ERROR")
                    .csv(context.csvPath(source.endpoint()).toUri().toString());
            return raw.select(source.schema().fields().stream().map(f ->
                    cast(nullif(col(f.name()), lit("")), Type.STRING, f.type()).alias(f.name())).toArray(Column[]::new));
        }
        var raw = spark.read().jdbc(context.postgres().jdbcUrl(),
                "(" + PgSettings.readQuery(source) + ") etl_source", context.postgres().jdbcProperties());
        return raw.select(source.schema().fields().stream().map(f -> {
            var value = col(f.name());
            return (f.type() == Type.STRING ? nullif(value, lit("")) : value.cast(type(f.type()))).alias(f.name());
        }).toArray(Column[]::new));
    }

    private Dataset<Row> join(Plan.Join join, Dataset<Row> left, Dataset<Row> right) {
        left = left.alias("left_input");
        right = right.alias("right_input");
        Column condition = lit(true);
        for (var key : join.keys()) {
            condition = condition.and(left.col(key.left()).equalTo(right.col(key.right())));
        }
        var selected = new Column[join.schema().fields().size()];
        int index = 0;
        for (var field : left.columns()) selected[index] = left.col(field).alias(join.schema().fields().get(index++).name());
        for (var field : right.columns()) selected[index] = right.col(field).alias(join.schema().fields().get(index++).name());
        return left.join(right, condition, "inner").select(selected);
    }

    private Dataset<Row> group(Plan.Group group, Dataset<Row> input) {
        var grouped = input.groupBy(group.keys().stream().map(org.apache.spark.sql.functions::col).toArray(Column[]::new));
        var aggregates = group.aggregates().stream().map(aggregate -> {
            var value = switch (aggregate.function()) {
                case COUNT -> count(aggregate.column() == null ? lit(1) : col(aggregate.column()));
                case SUM -> sum(col(aggregate.column()).cast(DECIMAL)).cast(DECIMAL);
                case AVG -> {
                    var column = col(aggregate.column()).cast(DECIMAL);
                    yield udf(MEAN, DECIMAL).apply(sum(column), count(column));
                }
            };
            return value.alias(aggregate.alias());
        }).toArray(Column[]::new);
        return grouped.agg(aggregates[0], Arrays.copyOfRange(aggregates, 1, aggregates.length));
    }

    private Column expression(Plan.Expr expr) {
        return switch (expr) {
            case Plan.Column column -> col(column.name());
            case Plan.Literal literal -> lit(literal.value()).cast(type(literal.type()));
            case Plan.Cast cast -> cast(expression(cast.operand()), cast.operand().type(), cast.type());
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
        };
    }

    private Column binary(Plan.Binary binary) {
        var left = expression(binary.left());
        var right = expression(binary.right());
        if (binary.type().numeric()) {
            var operandType = type(binary.type());
            left = left.cast(operandType);
            right = right.cast(operandType);
            var result = switch (binary.operator()) {
                case "+" -> left.plus(right);
                case "-" -> left.minus(right);
                case "*" -> left.multiply(right);
                case "/" -> udf(QUOTIENT, DECIMAL).apply(left, right);
                default -> throw new IllegalStateException(binary.operator());
            };
            return result.cast(operandType);
        }
        return switch (binary.operator()) {
            case "=" -> left.equalTo(right);
            case "<>", "!=" -> left.notEqual(right);
            case "<" -> left.lt(right);
            case "<=" -> left.leq(right);
            case ">" -> left.gt(right);
            case ">=" -> left.geq(right);
            case "AND" -> left.and(right);
            case "OR" -> left.or(right);
            default -> throw new IllegalStateException(binary.operator());
        };
    }

    private static BigDecimal decimalQuotient(BigDecimal numerator, BigDecimal denominator) {
        if (numerator == null || denominator == null) return null;
        var result = numerator.divide(denominator, Type.DECIMAL_SCALE, RoundingMode.HALF_UP);
        if (result.precision() > Type.DECIMAL_PRECISION) throw new ArithmeticException("DECIMAL overflow");
        return result;
    }

    private Column cast(Column value, Type from, Type to) {
        if (from == to) return value;
        if (from == Type.DECIMAL && to == Type.STRING) {
            return regexp_replace(format_number(value, Type.DECIMAL_SCALE), ",", "");
        }
        if (from == Type.STRING && to != Type.STRING) {
            var trimmed = regexp_replace(value, "^[\\x00-\\x20]+|[\\x00-\\x20]+$", "");
            return switch (to) {
                case BOOLEAN -> when(lower(trimmed).equalTo("true"), lit(true))
                        .when(lower(trimmed).equalTo("false"), lit(false))
                        .when(trimmed.isNull(), lit(null).cast(DataTypes.BooleanType))
                        .otherwise(raise_error(lit("Expected true or false for BOOLEAN.")).cast(DataTypes.BooleanType));
                case INTEGER, LONG -> checkedStringCast(trimmed, "[+-]?[0-9]+", to);
                case DECIMAL -> checkedStringCast(trimmed, "[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?", to);
                case STRING -> value;
            };
        }
        return value.cast(type(to));
    }

    private Column checkedStringCast(Column value, String pattern, Type type) {
        var target = type(type);
        return when(value.isNull().or(value.rlike("\\A" + pattern + "\\z")), value.cast(target))
                .otherwise(raise_error(lit("Invalid text for " + type + ".")).cast(target));
    }

    private DataType type(Type type) {
        return switch (type) {
            case STRING -> DataTypes.StringType;
            case INTEGER -> DataTypes.IntegerType;
            case LONG -> DataTypes.LongType;
            case DECIMAL -> DECIMAL;
            case BOOLEAN -> DataTypes.BooleanType;
        };
    }

    private void writeCsv(Dataset<Row> data, Path destination) throws IOException {
        Files.createDirectories(destination.getParent());
        var work = Files.createTempDirectory(destination.getParent(), ".etl-spark-");
        try {
            var parts = work.resolve("parts");
            data.coalesce(1).write().option("header", true).option("encoding", "UTF-8")
                    .option("escape", "\"").option("emptyValue", "").option("nullValue", "")
                    .option("ignoreLeadingWhiteSpace", false).option("ignoreTrailingWhiteSpace", false)
                    .csv(parts.toUri().toString());
            try (var files = Files.list(parts)) {
                var part = files.filter(path -> path.getFileName().toString().startsWith("part-"))
                        .findFirst().orElseThrow(() -> new IOException("Spark produced no CSV part file."));
                Files.move(part, destination, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            try (var files = Files.walk(work)) {
                for (var path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }
}
