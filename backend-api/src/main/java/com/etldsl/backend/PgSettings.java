package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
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
        var columns = source.schema().names().stream().map(PgSettings::quote).collect(Collectors.joining(", "));
        return "SELECT " + columns + " FROM " + quotedTable(source.endpoint().location());
    }

    /** Inspect actual database metadata before a backend can write to a destination. */
    public void checkSchemas(Plan plan) throws SQLException {
        var inputs = ExecutionContext.requiredDatasets(plan).stream()
                .filter(Plan.Source.class::isInstance).map(Plan.Source.class::cast)
                .filter(s -> s.endpoint().format() == Plan.Format.POSTGRESQL).toList();
        var outputs = plan.outputs().stream().filter(o -> o.endpoint().format() == Plan.Format.POSTGRESQL).toList();
        if (inputs.isEmpty() && outputs.isEmpty()) return;
        try (var connection = DriverManager.getConnection(jdbcUrl(), jdbcProperties())) {
            for (var input : inputs) checkTable(connection, input.endpoint().location(), input.schema(), false);
            for (var output : outputs) checkTable(connection, output.endpoint().location(), output.schema(), true);
        }
    }

    private void checkTable(Connection connection, String table, Schema schema, boolean destination) throws SQLException {
        var parts = table.split("\\.", 2);
        var metadata = connection.getMetaData();
        var escape = metadata.getSearchStringEscape();
        var columns = new HashMap<String, Integer>();
        try (var rows = metadata.getColumns(null, pattern(parts[0], escape), pattern(parts[1], escape), null)) {
            while (rows.next()) columns.put(rows.getString("COLUMN_NAME"), rows.getInt("DATA_TYPE"));
        }
        if (columns.isEmpty()) throw new SQLException("PostgreSQL table or view does not exist: " + table);
        for (var field : schema.fields()) {
            var jdbc = columns.get(field.name());
            if (jdbc == null) throw new SQLException("Missing PostgreSQL column '" + field.name() + "' in " + table);
            if (!matches(field.type(), jdbc)) {
                throw new SQLException("Column '" + field.name() + "' in " + table + " must match "
                        + field.type() + " for PostgreSQL " + (destination ? "output" : "input") + ".");
            }
        }
    }

    private String pattern(String value, String escape) {
        return value.replace("_", escape + "_");
    }

    private boolean matches(Type type, int jdbc) {
        return switch (type) {
            case STRING -> jdbc == Types.VARCHAR || jdbc == Types.CHAR || jdbc == Types.LONGVARCHAR;
            case INTEGER -> jdbc == Types.INTEGER;
            case LONG -> jdbc == Types.BIGINT;
            case DECIMAL -> jdbc == Types.NUMERIC || jdbc == Types.DECIMAL;
            case BOOLEAN -> jdbc == Types.BOOLEAN || jdbc == Types.BIT;
        };
    }
}
