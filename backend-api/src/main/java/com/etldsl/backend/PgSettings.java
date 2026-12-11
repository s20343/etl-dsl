package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeConversions;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

public final class PgSettings {
    private final Map<String, String> variables;

    private PgSettings(Map<String, String> variables) {
        this.variables = Map.copyOf(variables);
    }

    public static PgSettings fromEnvironment(Map<String, String> environment) {
        return new PgSettings(Map.of(
                "ETL_PG_HOST", environment.getOrDefault("ETL_PG_HOST", "127.0.0.1"),
                "ETL_PG_PORT", environment.getOrDefault("ETL_PG_PORT", "5433"),
                "ETL_PG_DATABASE", environment.getOrDefault("ETL_PG_DATABASE", "etl"),
                "ETL_PG_USER", environment.getOrDefault("ETL_PG_USER", "etl"),
                "ETL_PG_PASSWORD", environment.getOrDefault("ETL_PG_PASSWORD", "")));
    }

    public Map<String, String> variables() { return variables; }

    public String jdbcUrl() {
        var host = variables.get("ETL_PG_HOST");
        var port = variables.get("ETL_PG_PORT");
        var database = variables.get("ETL_PG_DATABASE");
        if (!host.matches("[A-Za-z0-9.-]+") || !port.matches("[0-9]{1,5}")
                || Integer.parseInt(port) < 1 || Integer.parseInt(port) > 65535
                || !database.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid PostgreSQL host, port or database environment variable.");
        }
        return "jdbc:postgresql://" + host + ":" + port + "/" + database;
    }

    public Properties jdbcProperties() {
        var password = variables.get("ETL_PG_PASSWORD");
        if (password.isEmpty()) throw new IllegalArgumentException("Set ETL_PG_PASSWORD for PostgreSQL execution.");
        var properties = new Properties();
        properties.setProperty("user", variables.get("ETL_PG_USER"));
        properties.setProperty("password", password);
        properties.setProperty("driver", "org.postgresql.Driver");
        properties.setProperty("stringtype", "unspecified");
        return properties;
    }

    public static String quotedTable(String canonical) {
        var parts = canonical.split("\\.", 2);
        return quote(parts[0]) + "." + quote(parts[1]);
    }

    public static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    public static String readQuery(Plan.Source source) {
        var columns = source.schema().fields().stream().map(PgSettings::readColumn).collect(Collectors.joining(", "));
        return "SELECT " + columns + " FROM " + quotedTable(source.endpoint().location());
    }

    private static String readColumn(Schema.Field field) {
        var name = quote(field.name());
        return switch (field.type().kind()) {
            case DECIMAL -> "CAST(" + name + " AS text) AS " + name;
            case DATE, TIMESTAMP -> {
                boolean date = field.type().equals(Type.DATE);
                String sqlType = date ? "DATE" : "TIMESTAMP";
                String end = date ? "9999-12-31" : "9999-12-31 23:59:59.999999";
                String format = date ? "YYYY-MM-DD" : "YYYY-MM-DD\"T\"HH24:MI:SS.US";
                String timestamp = date ? "CAST(" + name + " AS timestamp without time zone)" : name;
                yield "CASE WHEN " + name + " IS NULL THEN NULL WHEN " + name + " BETWEEN "
                        + sqlType + " '0001-01-01' AND " + sqlType + " '" + end + "'"
                        + " THEN to_char(" + timestamp + ", '" + format + "')"
                        + " ELSE 'outside supported range' END AS " + name;
            }
            default -> name;
        };
    }

    public static boolean readsAsText(Type type) {
        return type.isDecimal() || type.temporal() || type.isString();
    }

    public Schema inferSchema(String table, Map<String, Type> overrides) throws IOException {
        try (var connection = DriverManager.getConnection(jdbcUrl(), jdbcProperties())) {
            var fields = new ArrayList<Schema.Field>();
            for (var entry : columns(connection, table).entrySet()) {
                var name = entry.getKey();
                var column = entry.getValue();
                var type = overrides.get(name);
                if (type != null && !matches(type, column)) {
                    throw new IOException("Override '" + name + "' in " + table + " must match PostgreSQL type "
                            + column.typeName() + ".");
                }
                if (type == null) type = inferredType(column);
                if (type == null) {
                    throw new IOException("Cannot infer '" + name + "' in " + table + " from PostgreSQL type "
                            + column.typeName() + ". Supply an OVERRIDE for NUMERIC or select supported columns in an explicit schema.");
                }
                fields.add(new Schema.Field(name, type));
            }
            return new Schema(fields);
        } catch (SQLException failure) {
            throw new IOException("Reading PostgreSQL schema for " + table + " failed. " + failure.getMessage(), failure);
        }
    }

    private Type inferredType(Column column) {
        return switch (column.jdbc()) {
            case Types.SMALLINT, Types.INTEGER -> Type.INTEGER;
            case Types.BIGINT -> Type.LONG;
            case Types.VARCHAR, Types.CHAR, Types.LONGVARCHAR -> column.size() > 0 && column.size() < Integer.MAX_VALUE
                    ? Type.string(column.size()) : Type.STRING;
            case Types.BOOLEAN, Types.BIT -> column.typeName().equals("bool") ? Type.BOOLEAN : null;
            case Types.DATE -> column.typeName().equals("date") ? Type.DATE : null;
            case Types.TIMESTAMP -> column.typeName().equals("timestamp") ? Type.TIMESTAMP : null;
            case Types.NUMERIC, Types.DECIMAL -> column.size() > 0 && column.size() <= Type.MAX_PRECISION
                    && column.scale() != null && column.scale() >= 0 && column.scale() <= column.size()
                    ? Type.decimal(column.size(), column.scale()) : null;
            default -> null;
        };
    }

    /** Typmods that can change the value during a PostgreSQL INSERT. */
    public record Bounds(int size, int scale) {}

    public record Checks(Bounds bounds, boolean notNull, boolean smallInt) {}

    record OutputMapping(List<Schema.Field> fields, Map<String, Checks> checks) {}

    public static String destinationLabel(Plan.Output output) {
        return "PostgreSQL destination '" + output.endpoint().location() + "' (" + output.mode() + ")";
    }

    /** Resolves live destination constraints and lowers safe widening to typed projections. */
    public Plan prepare(Plan plan) throws SQLException {
        var inputs = ExecutionContext.requiredDatasets(plan).stream()
                .filter(Plan.Source.class::isInstance).map(Plan.Source.class::cast)
                .filter(s -> s.endpoint().format() == Plan.Format.POSTGRESQL).toList();
        if (inputs.isEmpty() && plan.outputs().stream().noneMatch(o -> o.endpoint().format() == Plan.Format.POSTGRESQL)) {
            return plan;
        }
        var datasets = new ArrayList<>(plan.datasets());
        var outputs = new ArrayList<Plan.Output>();
        try (var connection = connectForPlan(plan)) {
            for (var input : inputs) checkInput(connection, input);
            for (var output : plan.outputs()) {
                if (output.endpoint().format() == Plan.Format.POSTGRESQL) {
                    output = prepareOutput(connection, output, datasets, outputs.size() + 1);
                }
                outputs.add(output);
            }
        }
        return new Plan(plan.name(), datasets, outputs);
    }

    private Connection connectForPlan(Plan plan) throws SQLException {
        try {
            return DriverManager.getConnection(jdbcUrl(), jdbcProperties());
        } catch (SQLException | IllegalArgumentException failure) {
            var destinations = plan.outputs().stream().filter(output -> output.endpoint().format() == Plan.Format.POSTGRESQL)
                    .map(PgSettings::destinationLabel).collect(Collectors.joining(", "));
            var location = destinations.isEmpty() ? "PostgreSQL source" : destinations;
            throw new SQLException(location + ": connection failed. " + failure.getMessage(), failure);
        }
    }

    private record Column(int jdbc, String typeName, int size, Integer scale) {}

    private Map<String, Column> columns(Connection connection, String table) throws SQLException {
        var parts = table.split("\\.", 2);
        var metadata = connection.getMetaData();
        var escape = metadata.getSearchStringEscape();
        var columns = new LinkedHashMap<String, Column>();
        try (var rows = metadata.getColumns(null, pattern(parts[0], escape), pattern(parts[1], escape), null)) {
            while (rows.next()) {
                int scale = rows.getInt("DECIMAL_DIGITS");
                Integer scaleOrNull = rows.wasNull() ? null : scale;
                columns.put(rows.getString("COLUMN_NAME"), new Column(rows.getInt("DATA_TYPE"),
                        rows.getString("TYPE_NAME"), rows.getInt("COLUMN_SIZE"), scaleOrNull));
            }
        }
        if (columns.isEmpty()) throw new SQLException("PostgreSQL table or view does not exist: " + table);
        return columns;
    }

    private void checkInput(Connection connection, Plan.Source source) throws SQLException {
        var table = source.endpoint().location();
        var columns = columns(connection, table);
        for (var field : source.schema().fields()) {
            var column = columns.get(field.name());
            if (column == null) throw new SQLException("Missing PostgreSQL column '" + field.name() + "' in " + table);
            if (!matches(field.type(), column)) {
                throw new SQLException("Column '" + field.name() + "' in " + table + " must match "
                        + field.type() + " for PostgreSQL input, found " + column.typeName() + ".");
            }
        }
    }

    private Plan.Output prepareOutput(Connection connection, Plan.Output output, List<Plan.Dataset> datasets,
                                      int outputNumber) throws SQLException {
        var mapping = outputMapping(connection, output);
        if (mapping.fields().equals(output.schema().fields())) return output;
        var selections = new ArrayList<Plan.Selection>();
        for (int i = 0; i < mapping.fields().size(); i++) {
            var source = output.schema().fields().get(i);
            var target = mapping.fields().get(i);
            Plan.Expr value = new Plan.Column(source.name(), source.type());
            if (!target.type().equals(source.type())) {
                value = new Plan.Cast(value, target.type(), Plan.Conversion.IMPLICIT, null, output.position());
            }
            selections.add(new Plan.Selection(source.name(), value));
        }
        var projection = new Plan.Projection("$destination" + outputNumber, new Schema(mapping.fields()),
                output.dataset(), selections, output.position());
        datasets.add(projection);
        return new Plan.Output(projection.name(), projection.schema(), output.endpoint(), output.mode(), output.position());
    }

    OutputMapping outputMapping(Connection connection, Plan.Output output) throws SQLException {
        try {
            return readOutputMapping(connection, output);
        } catch (SQLException failure) {
            throw new SQLException(destinationLabel(output) + ": " + failure.getMessage(), failure);
        }
    }

    private OutputMapping readOutputMapping(Connection connection, Plan.Output output) throws SQLException {
        var table = output.endpoint().location();
        var columns = columns(connection, table);
        var definitions = destinationColumns(connection, table);
        var checks = new LinkedHashMap<String, Checks>();
        var fields = new ArrayList<Schema.Field>();
        for (var field : output.schema().fields()) {
            var column = columns.get(field.name());
            var definition = definitions.get(field.name());
            if (column == null || definition == null) {
                throw new SQLException("Missing PostgreSQL column '" + field.name() + "' in " + table
                        + ". Check the output names or supply OUTPUT MAP.");
            }
            if (definition.generated() || definition.alwaysIdentity()) {
                throw new SQLException("PostgreSQL column '" + field.name() + "' in " + table
                        + " is generated and must be omitted from the output mapping.");
            }
            var type = destinationType(field.type(), column, definition);
            if (type == null) {
                throw new SQLException("Column '" + field.name() + "' in " + table + " must match "
                        + field.type() + " or accept it losslessly for PostgreSQL output, found "
                        + column.typeName() + ". Use an explicit CAST to a compatible type.");
            }
            fields.add(new Schema.Field(field.name(), type));
            checks.put(field.name(), new Checks(definition.bounds(type), definition.notNull(),
                    column.jdbc() == Types.SMALLINT));
        }
        for (var entry : definitions.entrySet()) {
            if (entry.getValue().required() && !checks.containsKey(entry.getKey())) {
                throw new SQLException("Required PostgreSQL column '" + entry.getKey() + "' in " + table + " must be mapped.");
            }
        }
        return new OutputMapping(List.copyOf(fields), Map.copyOf(checks));
    }

    private Type destinationType(Type source, Column column, DestinationColumn definition) {
        if (source.equals(Type.BOOLEAN) && !column.typeName().equals("bool") && column.jdbc() == Types.BIT) return null;
        if (matches(source, column)) return source;
        if (source.numeric() && (column.jdbc() == Types.NUMERIC || column.jdbc() == Types.DECIMAL)) {
            var decimal = source.asDecimal();
            if (definition.precision() == null || definition.numericScale() != null && definition.numericScale() >= 0
                    && definition.precision() - definition.numericScale() >= decimal.precision()) {
                return decimal;
            }
            return null;
        }
        Type target = inferredType(column);
        return target != null && target.equals(TypeConversions.common(source, target)) ? target : null;
    }

    private record DestinationColumn(boolean notNull, boolean hasDefault, boolean identity, boolean alwaysIdentity,
                                     boolean generated, Integer width, Integer precision, Integer numericScale,
                                     Integer timestampScale) {
        boolean required() {
            return notNull && !hasDefault && !identity && !generated;
        }

        Bounds bounds(Type type) {
            return switch (type.kind()) {
                case STRING -> width == null ? null : new Bounds(width, 0);
                case DECIMAL -> precision == null || numericScale == null ? null : new Bounds(precision, numericScale);
                case TIMESTAMP -> timestampScale == null || timestampScale >= Type.TIMESTAMP_SCALE
                        ? null : new Bounds(0, timestampScale);
                default -> null;
            };
        }
    }

    private Map<String, DestinationColumn> destinationColumns(Connection connection, String table) throws SQLException {
        var parts = table.split("\\.", 2);
        var metadata = new LinkedHashMap<String, DestinationColumn>();
        try (var statement = connection.prepareStatement("""
                SELECT c.column_name, c.is_nullable = 'NO', c.column_default IS NOT NULL,
                    c.is_identity = 'YES', c.identity_generation = 'ALWAYS', c.is_generated <> 'NEVER',
                    c.character_maximum_length, c.numeric_precision, c.numeric_scale, c.datetime_precision,
                    t.is_insertable_into = 'YES'
                FROM information_schema.columns c
                JOIN information_schema.tables t USING (table_catalog, table_schema, table_name)
                WHERE c.table_schema = ? AND c.table_name = ?
                ORDER BY c.ordinal_position
                """)) {
            statement.setString(1, parts[0]);
            statement.setString(2, parts[1]);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    if (!rows.getBoolean(11)) throw new SQLException("PostgreSQL destination " + table + " does not accept INSERT.");
                    metadata.put(rows.getString(1), new DestinationColumn(rows.getBoolean(2), rows.getBoolean(3),
                            rows.getBoolean(4), rows.getBoolean(5), rows.getBoolean(6), nullableInt(rows, 7),
                            nullableInt(rows, 8), nullableInt(rows, 9), nullableInt(rows, 10)));
                }
            }
        }
        if (metadata.isEmpty()) throw new SQLException("PostgreSQL destination " + table + " is unavailable for INSERT.");
        return metadata;
    }

    private Integer nullableInt(ResultSet rows, int index) throws SQLException {
        int value = rows.getInt(index);
        return rows.wasNull() ? null : value;
    }

    private String pattern(String value, String escape) {
        return value.replace("_", escape + "_");
    }

    private boolean matches(Type type, Column column) {
        int jdbc = column.jdbc();
        return switch (type.kind()) {
            case STRING -> jdbc == Types.VARCHAR || jdbc == Types.CHAR || jdbc == Types.LONGVARCHAR;
            case INTEGER -> jdbc == Types.INTEGER || jdbc == Types.SMALLINT;
            case LONG -> jdbc == Types.BIGINT;
            case DECIMAL -> jdbc == Types.NUMERIC || jdbc == Types.DECIMAL;
            case BOOLEAN -> jdbc == Types.BOOLEAN || jdbc == Types.BIT;
            case DATE -> jdbc == Types.DATE && column.typeName().equals("date");
            case TIMESTAMP -> jdbc == Types.TIMESTAMP && column.typeName().equals("timestamp");
        };
    }
}
