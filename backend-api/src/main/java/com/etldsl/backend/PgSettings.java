package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.semantic.PostgresQuery;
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
import java.util.Set;
import java.util.stream.Collectors;

public final class PgSettings {
    public static final class ConfigurationException extends IllegalArgumentException {
        ConfigurationException(String message) { super(message); }
    }

    private static final Set<String> SYSTEM_COLUMNS = Set.of("ctid", "tableoid", "xmin", "cmin", "xmax", "cmax");
    private final Map<String, String> variables;
    private final Plan.PgConnection reference;
    private final CredentialRedactor credentials = new CredentialRedactor();

    private PgSettings(Map<String, String> variables, Plan.PgConnection reference) {
        this.variables = Map.copyOf(variables);
        this.reference = reference;
        credentials.include(variables.get("ETL_PG_PASSWORD"));
    }

    public static PgSettings fromEnvironment(Map<String, String> environment) {
        return new PgSettings(Map.of(
                "ETL_PG_HOST", environment.getOrDefault("ETL_PG_HOST", "127.0.0.1"),
                "ETL_PG_PORT", environment.getOrDefault("ETL_PG_PORT", "5433"),
                "ETL_PG_DATABASE", environment.getOrDefault("ETL_PG_DATABASE", "etl"),
                "ETL_PG_USER", environment.getOrDefault("ETL_PG_USER", "etl"),
                "ETL_PG_PASSWORD", environment.getOrDefault("ETL_PG_PASSWORD", "")), null);
    }

    public static PgSettings fromEnvironment(Map<String, String> environment, Plan.PgConnection reference) {
        if (reference == null) return fromEnvironment(environment);
        var host = required(environment, reference, "HOST", reference.host());
        var port = required(environment, reference, "PORT", reference.port());
        var database = required(environment, reference, "DATABASE", reference.database());
        var user = required(environment, reference, "USER", reference.user());
        var password = required(environment, reference, "PASSWORD", reference.password());
        if (!validHostname(host)) throw invalid(reference, "HOST", reference.host(), "use a hostname or IPv4 address");
        if (!validPort(port)) throw invalid(reference, "PORT", reference.port(), "use an integer from 1 to 65535");
        if (!database.matches("[A-Za-z0-9_-]+")) {
            throw invalid(reference, "DATABASE", reference.database(), "use letters, digits, underscores or hyphens");
        }
        if (user.isBlank() || user.codePoints().anyMatch(Character::isISOControl)) {
            throw invalid(reference, "USER", reference.user(), "use a nonblank role name without control characters");
        }
        return new PgSettings(Map.of("ETL_PG_HOST", host, "ETL_PG_PORT", port, "ETL_PG_DATABASE", database,
                "ETL_PG_USER", user, "ETL_PG_PASSWORD", password), reference);
    }

    private static String required(Map<String, String> environment, Plan.PgConnection reference, String property, String name) {
        var value = environment.get(name);
        if (value == null || value.isEmpty()) throw invalid(reference, property, name, "set a nonempty environment variable");
        return value;
    }

    private static ConfigurationException invalid(Plan.PgConnection reference, String property, String name, String reason) {
        return new ConfigurationException("PostgreSQL connection '" + reference.name() + "' " + property
                + " ENV '" + name + "' is invalid. " + reason + ".");
    }

    private static boolean validHostname(String host) {
        return host.matches("[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
                + "(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)*\\.?");
    }

    private static boolean validPort(String port) {
        return port.matches("[0-9]{1,5}") && Integer.parseInt(port) >= 1 && Integer.parseInt(port) <= 65535;
    }

    Plan.PgConnection reference() { return reference; }

    public Map<String, String> variables() { return variables; }

    public String jdbcUrl() {
        var host = variables.get("ETL_PG_HOST");
        var port = variables.get("ETL_PG_PORT");
        var database = variables.get("ETL_PG_DATABASE");
        if (!host.matches("[A-Za-z0-9.-]+") || !validPort(port)
                || !database.matches("[A-Za-z0-9_-]+")) {
            throw new ConfigurationException("Check ETL_PG_HOST, ETL_PG_PORT and ETL_PG_DATABASE. "
                    + "Use a hostname or IPv4 address, a port from 1 to 65535, and a database name.");
        }
        return "jdbc:postgresql://" + host + ":" + port + "/" + database;
    }

    public Properties jdbcProperties() {
        var password = variables.get("ETL_PG_PASSWORD");
        if (password.isEmpty()) throw new ConfigurationException("Set ETL_PG_PASSWORD for PostgreSQL execution.");
        var properties = new Properties();
        properties.setProperty("user", variables.get("ETL_PG_USER"));
        properties.setProperty("password", password);
        properties.setProperty("driver", "org.postgresql.Driver");
        properties.setProperty("stringtype", "unspecified");
        properties.setProperty("logServerErrorDetail", "false");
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
        var endpoint = source.endpoint();
        return "SELECT " + columns + " FROM "
                + (endpoint.query() ? queryRelation(endpoint.location()) : quotedTable(endpoint.location()));
    }

    private static String queryRelation(String sql) {
        PostgresQuery.validate(sql);
        return "(\n" + sql + "\n) AS \"__etl_query\"";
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
        try (var connection = connect("PostgreSQL source '" + table + "'" + connectionLabel(reference))) {
            return infer(columns(connection, table), table, overrides);
        } catch (SQLException failure) {
            throw new IOException("Reading PostgreSQL schema for " + table + " failed. "
                    + sqlFailure(null, failure).getMessage());
        }
    }

    Schema inferQuery(String sql, Map<String, Type> overrides) throws IOException {
        var label = "PostgreSQL query" + connectionLabel(reference);
        try (var connection = connectQuery()) {
            PgRead.beginQueryTransaction(connection);
            return infer(queryColumns(connection, sql), label, overrides);
        } catch (SQLException failure) {
            throw new IOException(sqlFailure(label, failure).getMessage());
        }
    }

    private Schema infer(Map<String, Column> columns, String relation, Map<String, Type> overrides) throws IOException {
        var fields = new ArrayList<Schema.Field>();
        for (var entry : columns.entrySet()) {
                var name = entry.getKey();
                var column = entry.getValue();
                var type = overrides.get(name);
                if (type != null && !matches(type, column)) {
                    throw new IOException("Override '" + name + "' in " + relation + " must match PostgreSQL type "
                            + column.typeName() + ".");
                }
                if (type == null) type = inferredType(column);
                if (type == null) {
                    throw new IOException("Cannot infer '" + name + "' in " + relation + " from PostgreSQL type "
                            + column.typeName() + ". Supply an OVERRIDE for NUMERIC or select supported columns in an explicit schema.");
                }
                fields.add(new Schema.Field(name, type));
        }
        return new Schema(fields);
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

    private record KeyStorage(String sqlType, long collation) {}

    record OutputMapping(long relation, List<Schema.Field> fields, Map<String, Checks> checks,
                         Map<String, KeyStorage> keyStorage) {
        boolean missing() { return relation == 0; }

        boolean accepts(OutputMapping actual) {
            return !actual.missing() && (missing() || relation == actual.relation)
                    && fields.equals(actual.fields) && checks.equals(actual.checks) && keyStorage.equals(actual.keyStorage);
        }
    }

    public static String destinationLabel(Plan.Output output) {
        return "PostgreSQL destination '" + output.endpoint().location() + "' (" + output.mode() + ")"
                + connectionLabel(output.endpoint().connection());
    }

    private static String connectionLabel(Plan.PgConnection reference) {
        return reference == null ? "" : " on connection '" + reference.name() + "'";
    }

    /** Resolves live destination constraints and lowers safe widening to typed projections. */
    public static Plan prepare(Plan plan, Map<String, String> environment, boolean inspectQueries) throws SQLException {
        var inputs = ExecutionContext.requiredDatasets(plan).stream()
                .filter(Plan.Source.class::isInstance).map(Plan.Source.class::cast)
                .filter(s -> s.endpoint().format() == Plan.Format.POSTGRESQL && (inspectQueries || !s.endpoint().query())).toList();
        var routes = new LinkedHashMap<Plan.PgConnection, String>();
        for (var input : inputs) routes.putIfAbsent(input.endpoint().connection(), sourceLabel(input));
        for (var output : plan.outputs()) {
            if (output.endpoint().format() == Plan.Format.POSTGRESQL) {
                routes.putIfAbsent(output.endpoint().connection(), destinationLabel(output));
            }
        }
        if (routes.isEmpty()) return plan;

        var datasets = new ArrayList<>(plan.datasets());
        var outputs = new ArrayList<>(plan.outputs());
        for (var route : routes.entrySet()) {
            var reference = route.getKey();
            var settings = fromEnvironment(environment, reference);
            boolean queries = inputs.stream().anyMatch(input -> input.endpoint().query()
                    && java.util.Objects.equals(input.endpoint().connection(), reference));
            try (var connection = queries ? settings.connectQuery() : settings.connect(route.getValue())) {
                if (queries) PgRead.beginQueryTransaction(connection);
                for (var input : inputs) {
                    if (java.util.Objects.equals(input.endpoint().connection(), reference)) {
                        if (input.endpoint().query()) {
                            try {
                                settings.checkQuery(connection, input);
                            } catch (SQLException failure) {
                                throw settings.sqlFailure(sourceLabel(input), failure);
                            }
                        } else settings.checkInput(connection, input);
                    }
                }
                for (int i = 0; i < outputs.size(); i++) {
                    var output = outputs.get(i);
                    if (output.endpoint().format() == Plan.Format.POSTGRESQL
                            && java.util.Objects.equals(output.endpoint().connection(), reference)) {
                        outputs.set(i, settings.prepareOutput(connection, output, datasets, i + 1));
                    }
                }
            } catch (SQLException failure) {
                throw settings.sqlFailure(null, failure);
            }
        }
        return new Plan(plan.name(), datasets, outputs);
    }

    static String sourceLabel(Plan.Source source) {
        return source.endpoint().query()
                ? "PostgreSQL query source '" + source.name() + "'" + connectionLabel(source.endpoint().connection())
                : "PostgreSQL source '" + source.endpoint().location() + "'" + connectionLabel(source.endpoint().connection());
    }

    Connection connectQuery() throws SQLException {
        var properties = jdbcProperties();
        properties.setProperty("preferQueryMode", "extended");
        return connect("PostgreSQL query" + connectionLabel(reference), properties);
    }

    SQLException sqlFailure(String label, SQLException failure) {
        String state = failure.getSQLState();
        String detail = java.util.Objects.toString(failure.getMessage(), "Database operation failed.");
        if (state != null && !detail.contains("SQLSTATE " + state)) detail += " (SQLSTATE " + state + ")";
        var safe = new SQLException(credentials.redact(label == null ? detail : label + ": " + detail), state);
        safe.setStackTrace(failure.getStackTrace());
        return safe;
    }

    Connection connect(String label) throws SQLException {
        return connect(label, jdbcProperties());
    }

    private Connection connect(String label, Properties properties) throws SQLException {
        try {
            return DriverManager.getConnection(jdbcUrl(), properties);
        } catch (SQLException failure) {
            var state = failure.getSQLState();
            var action = state != null && state.startsWith("28")
                    ? "Check the PostgreSQL user and the password environment variable."
                    : "Check the configured PostgreSQL host, port, database, and server availability.";
            throw new SQLException(credentials.redact(label + ": connection failed"
                    + (state == null ? "." : " (SQLSTATE " + state + ").") + " " + action), state);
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

    void checkInput(Connection connection, Plan.Source source) throws SQLException {
        var table = source.endpoint().location();
        checkColumns(source, columns(connection, table), table);
    }

    void checkQuery(Connection connection, Plan.Source source) throws SQLException {
        checkColumns(source, queryColumns(connection, source.endpoint().location()), "query results");
    }

    private Map<String, Column> queryColumns(Connection connection, String sql) throws SQLException {
        var columns = new LinkedHashMap<String, Column>();
        var names = new java.util.HashSet<String>();
        try (var statement = connection.prepareStatement("SELECT * FROM " + queryRelation(sql))) {
            var metadata = statement.getMetaData();
            if (metadata == null || metadata.getColumnCount() == 0) throw new SQLException("Query has no result columns.");
            for (int i = 1; i <= metadata.getColumnCount(); i++) {
                var name = metadata.getColumnLabel(i);
                if (!names.add(name.toLowerCase(java.util.Locale.ROOT))) {
                    throw new SQLException("Duplicate or ambiguous PostgreSQL query column '" + name + "'. Use distinct aliases.");
                }
                columns.put(name, new Column(metadata.getColumnType(i), metadata.getColumnTypeName(i),
                        metadata.getPrecision(i), metadata.getScale(i)));
            }
        }
        return columns;
    }

    private void checkColumns(Plan.Source source, Map<String, Column> columns, String relation) throws SQLException {
        for (var field : source.schema().fields()) {
            var column = columns.get(field.name());
            if (column == null) throw new SQLException("Missing PostgreSQL column '" + field.name() + "' in " + relation);
            if (!matches(field.type(), column)) {
                throw new SQLException("Column '" + field.name() + "' in " + relation + " must match "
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
        return new Plan.Output(projection.name(), projection.schema(), output.endpoint(), output.mode(), output.keys(),
                output.createIfMissing(), output.batchSize(), output.position());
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
        long relation = relationOid(connection, table);
        if (relation == 0) {
            if (output.createIfMissing()) return proposedMapping(connection, output);
            throw new SQLException("PostgreSQL destination table does not exist: " + table
                    + ". Specify CREATE IF NOT EXISTS to opt in to creation.");
        }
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
                var kind = definition.alwaysIdentity() ? "a GENERATED ALWAYS identity column" : "a generated expression column";
                throw new SQLException("PostgreSQL column '" + field.name() + "' in " + table + " is " + kind
                        + " and must be omitted from the output mapping.");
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
                throw new SQLException("Required PostgreSQL column '" + entry.getKey() + "' in " + table
                        + " must be mapped because it is NOT NULL and has no default, identity, or generation expression.");
            }
        }
        if (output.mode() == Plan.LoadMode.UPSERT) checkConflictKeys(connection, output);
        return new OutputMapping(relation, List.copyOf(fields), Map.copyOf(checks), readKeyStorage(connection, relation, output));
    }

    long relationOid(Connection connection, String table) throws SQLException {
        var names = table.split("\\.", 2);
        try (var query = connection.prepareStatement("""
                SELECT c.oid::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ? AND c.relname = ?
                """)) {
            query.setString(1, names[0]);
            query.setString(2, names[1]);
            try (var rows = query.executeQuery()) {
                return rows.next() ? rows.getLong(1) : 0;
            }
        }
    }

    private OutputMapping proposedMapping(Connection connection, Plan.Output output) throws SQLException {
        var names = output.endpoint().location().split("\\.", 2);
        int maxIdentifierLength;
        int maxIndexKeys;
        long defaultCollation;
        try (var query = connection.prepareStatement("""
                SELECT has_schema_privilege(oid, 'USAGE') AND has_schema_privilege(oid, 'CREATE'),
                    current_setting('max_identifier_length')::int, current_setting('max_index_keys')::int,
                    'pg_catalog."default"'::regcollation::oid::bigint
                FROM pg_namespace WHERE nspname = ?
                """)) {
            query.setString(1, names[0]);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new SQLException("Destination schema '" + names[0] + "' does not exist.");
                if (!rows.getBoolean(1)) {
                    throw new SQLException("Creating the destination requires USAGE and CREATE on schema '" + names[0] + "'.");
                }
                maxIdentifierLength = rows.getInt(2);
                maxIndexKeys = rows.getInt(3);
                defaultCollation = rows.getLong(4);
            }
        }
        checkIdentifierLength(names[1], maxIdentifierLength);
        if (output.schema().fields().size() > 1600) throw new SQLException("PostgreSQL supports at most 1600 table columns.");
        if (output.keys().size() > maxIndexKeys) {
            throw new SQLException("PostgreSQL supports at most " + maxIndexKeys + " columns in a primary key.");
        }
        var checks = new LinkedHashMap<String, Checks>();
        var keyStorage = new LinkedHashMap<String, KeyStorage>();
        for (var field : output.schema().fields()) {
            checkIdentifierLength(field.name(), maxIdentifierLength);
            if (SYSTEM_COLUMNS.contains(field.name())) {
                throw new SQLException("Column '" + field.name() + "' is reserved for PostgreSQL system use.");
            }
            var type = field.type();
            if (type.isString() && type.length() > 10_485_760) {
                throw new SQLException("Column '" + field.name() + "' exceeds PostgreSQL's maximum VARCHAR length of 10485760.");
            }
            boolean key = output.keys().contains(field.name());
            var bounds = switch (type.kind()) {
                case STRING -> type.length() == 0 ? null : new Bounds(type.length(), 0);
                case DECIMAL -> new Bounds(type.precision(), type.scale());
                default -> null;
            };
            checks.put(field.name(), new Checks(bounds, key, false));
            if (key) keyStorage.put(field.name(), new KeyStorage(columnSqlType(type), type.isString() ? defaultCollation : 0));
        }
        return new OutputMapping(0, output.schema().fields(), Map.copyOf(checks), Map.copyOf(keyStorage));
    }

    private void checkIdentifierLength(String identifier, int limit) throws SQLException {
        // DSL endpoints and field names are ASCII identifiers.
        if (identifier.length() > limit) {
            throw new SQLException("PostgreSQL identifier '" + identifier + "' exceeds " + limit + " bytes.");
        }
    }

    private Map<String, KeyStorage> readKeyStorage(Connection connection, long relation, Plan.Output output) throws SQLException {
        if (!output.createIfMissing() || output.keys().isEmpty()) return Map.of();
        var keyStorage = new LinkedHashMap<String, KeyStorage>();
        try (var query = connection.prepareStatement("""
                SELECT attname, format_type(atttypid, atttypmod), attcollation::bigint
                FROM pg_attribute WHERE attrelid = ?::oid AND attnum > 0 AND NOT attisdropped
                """)) {
            query.setLong(1, relation);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var name = rows.getString(1);
                    if (output.keys().contains(name)) keyStorage.put(name, new KeyStorage(rows.getString(2), rows.getLong(3)));
                }
            }
        }
        return Map.copyOf(keyStorage);
    }

    static String columnSqlType(Type type) {
        return switch (type.kind()) {
            case STRING -> type.length() == 0 ? "text" : "character varying(" + type.length() + ")";
            case INTEGER -> "integer";
            case LONG -> "bigint";
            case DECIMAL -> "numeric(" + type.precision() + "," + type.scale() + ")";
            case BOOLEAN -> "boolean";
            case DATE -> "date";
            case TIMESTAMP -> "timestamp(6) without time zone";
        };
    }

    static String columnDefinitions(Schema schema) {
        return schema.fields().stream().map(field -> quote(field.name()) + " " + columnSqlType(field.type()))
                .collect(Collectors.joining(", "));
    }

    static String createDestinationSql(Plan.Output output) {
        var key = output.keys().isEmpty() ? "" : ", PRIMARY KEY ("
                + output.keys().stream().map(PgSettings::quote).collect(Collectors.joining(", ")) + ")";
        return "CREATE TABLE " + quotedTable(output.endpoint().location()) + " (" + columnDefinitions(output.schema()) + key + ")";
    }

    private void checkConflictKeys(Connection connection, Plan.Output output) throws SQLException {
        // PostgreSQL infers all full unique indexes on the same unordered key set.
        // INCLUDE columns are payload and do not participate in conflict matching.
        try (var query = connection.prepareStatement("""
                SELECT i.indimmediate, am.amname = 'btree'
                    AND bool_and(opc.opcdefault AND a.attcollation = i.indcollation[(k.ord - 1)::int])
                FROM pg_index i
                JOIN pg_class x ON x.oid = i.indexrelid
                JOIN pg_am am ON am.oid = x.relam
                CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                JOIN pg_opclass opc ON opc.oid = i.indclass[(k.ord - 1)::int]
                WHERE i.indrelid = to_regclass(?) AND i.indisunique AND i.indisvalid
                    AND i.indpred IS NULL AND i.indexprs IS NULL AND k.ord <= i.indnkeyatts
                GROUP BY i.indexrelid, i.indimmediate, am.amname
                HAVING array_agg(a.attname::text ORDER BY a.attname::text COLLATE "C") = ?
                """)) {
            query.setString(1, quotedTable(output.endpoint().location()));
            var keys = connection.createArrayOf("text", output.keys().stream().sorted().toArray(String[]::new));
            try {
                query.setArray(2, keys);
                try (var indexes = query.executeQuery()) {
                    if (!indexes.next()) {
                        throw new SQLException("UPSERT KEY " + output.keys()
                                + " requires a primary key or a full unique index on exactly those columns.");
                    }
                    do {
                        if (!indexes.getBoolean(1) || !indexes.getBoolean(2)) {
                            throw new SQLException("UPSERT KEY " + output.keys()
                                    + " requires immediate B-tree uniqueness with default operator classes and column collations.");
                        }
                    } while (indexes.next());
                }
            } finally {
                keys.free();
            }
        }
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
