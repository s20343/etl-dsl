package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Streams typed rows to a private PostgreSQL temp table and publishes one destination in one transaction. */
public final class PgLoad extends DestinationStage {
    private static final String STAGE = "pg_temp.etl_load_rows";
    private static final int STAGE_BATCH = 512;
    private final PgSettings settings;
    private final Plan.Output output;
    private final Connection connection;
    private final PgSettings.OutputMapping mapping;
    private final PreparedStatement stageInsert;
    private final String columns;
    private int pending;
    private long stagedRows;
    private boolean committed;

    public PgLoad(PgSettings settings, Plan.Output output) throws SQLException {
        this.settings = settings;
        this.output = output;
        columns = output.schema().names().stream().map(PgSettings::quote).collect(Collectors.joining(", "));
        connection = DriverManager.getConnection(settings.jdbcUrl(), settings.jdbcProperties());
        try {
            // The final statements need a fresh snapshot after waiting for another writer.
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            mapping = settings.outputMapping(connection, output);
            var definitions = output.schema().fields().stream()
                    .map(field -> PgSettings.quote(field.name()) + " " + sqlType(field.type()))
                    .collect(Collectors.joining(", "));
            try (var statement = connection.createStatement()) {
                statement.execute("CREATE TEMP TABLE " + STAGE + " (" + definitions + ") ON COMMIT DROP");
            }
            var parameters = String.join(", ", Collections.nCopies(output.schema().fields().size(), "?"));
            stageInsert = connection.prepareStatement("INSERT INTO " + STAGE + " (" + columns + ") VALUES (" + parameters + ")");
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /** Entry point for the exported Hop sink. */
    public static PgLoad open(Map<String, String> variables, String table, String mode, String[] names, Type[] types)
            throws SQLException {
        var fields = IntStream.range(0, names.length).mapToObj(index -> new Schema.Field(names[index], types[index])).toList();
        return new PgLoad(PgSettings.fromEnvironment(variables), new Plan.Output(null, new Schema(fields),
                new Plan.Endpoint(Plan.Format.POSTGRESQL, table), Plan.LoadMode.valueOf(mode), null));
    }

    private static String sqlType(Type type) {
        return switch (type.kind()) {
            case STRING -> "text";
            case INTEGER -> "integer";
            case LONG -> "bigint";
            case DECIMAL -> "numeric";
            case BOOLEAN -> "boolean";
            case DATE -> "date";
            case TIMESTAMP -> "timestamp without time zone";
        };
    }

    @Override public void add(Object[] row) throws SQLException {
        for (int i = 0; i < row.length; i++) {
            var field = output.schema().fields().get(i);
            var value = row[i];
            check(i, value, field);
            int parameter = i + 1;
            if (value == null) {
                stageInsert.setNull(parameter, Types.NULL);
                continue;
            }
            switch (field.type().kind()) {
                case STRING -> stageInsert.setString(parameter, (String) value);
                case INTEGER -> stageInsert.setInt(parameter, Math.toIntExact(((Number) value).longValue()));
                case LONG -> stageInsert.setLong(parameter, ((Number) value).longValue());
                case DECIMAL -> stageInsert.setBigDecimal(parameter, (BigDecimal) value);
                case BOOLEAN -> stageInsert.setBoolean(parameter, (Boolean) value);
                case DATE -> stageInsert.setObject(parameter, LocalDate.parse((String) value));
                case TIMESTAMP -> stageInsert.setObject(parameter, LocalDateTime.parse((String) value));
            }
        }
        stageInsert.addBatch();
        stagedRows++;
        if (++pending == STAGE_BATCH) flush();
    }

    private void check(int index, Object value, Schema.Field field) {
        var check = mapping.checks().get(field.name());
        String label = output.endpoint().location() + "." + field.name();
        if (value == null) {
            if (check.notNull()) throw new IllegalArgumentException(label + ": NULL cannot be written to a NOT NULL column");
            return;
        }
        if (check.smallInt()) {
            long number = ((Number) value).longValue();
            if (number < Short.MIN_VALUE || number > Short.MAX_VALUE) {
                throw new IllegalArgumentException(label + ": numeric overflow for PostgreSQL SMALLINT");
            }
        }
        var bounds = check.bounds();
        if (bounds == null) return;
        switch (mapping.fields().get(index).type().kind()) {
            case STRING -> TypeValues.boundedString((String) value, bounds.size(), label);
            case DECIMAL -> {
                var number = value instanceof BigDecimal decimal ? decimal : BigDecimal.valueOf(((Number) value).longValue());
                TypeValues.exactDecimal(number, bounds.size(), bounds.scale(), label);
            }
            case TIMESTAMP -> {
                if (field.type().equals(Type.TIMESTAMP)) TypeValues.timestampScale((String) value, bounds.scale(), label);
            }
            default -> throw new IllegalStateException("Unexpected PostgreSQL bound for " + label);
        }
    }

    private void flush() throws SQLException {
        if (pending == 0) return;
        stageInsert.executeBatch();
        pending = 0;
    }

    @Override public void publish() throws SQLException {
        flush();
        String canonical = output.endpoint().location();
        String target = PgSettings.quotedTable(canonical);
        boolean overwrite = output.mode() == Plan.LoadMode.OVERWRITE;
        if (stagedRows > 0 || overwrite) applyToTarget(canonical, target, overwrite);
        connection.commit();
        committed = true;
    }

    private void applyToTarget(String canonical, String target, boolean overwrite) throws SQLException {
        // All DSL writers take the same transaction-scoped lock. The relation lock also
        // holds off concurrent DDL and, for OVERWRITE, writers outside the DSL.
        try (var lock = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            lock.setString(1, "etldsl:" + canonical);
            lock.execute();
        }
        try (var statement = connection.createStatement()) {
            statement.execute("LOCK TABLE " + target + (overwrite ? " IN SHARE ROW EXCLUSIVE MODE" : " IN ROW EXCLUSIVE MODE"));
            if (!settings.outputMapping(connection, output).equals(mapping)) {
                throw new SQLException("Destination column definitions changed while rows were staged.");
            }
            if (overwrite) {
                // PostgreSQL raises an error if row security would hide rows from this role.
                statement.execute("SET LOCAL row_security = off");
                statement.executeLargeUpdate("DELETE FROM " + target);
                try (var remaining = statement.executeQuery("SELECT EXISTS (SELECT 1 FROM " + target + ")")) {
                    if (remaining.next() && remaining.getBoolean(1)) {
                        throw new SQLException("Destination rows remained after DELETE. Check delete rules and triggers.");
                    }
                }
            }
            if (stagedRows > 0) {
                long inserted = statement.executeLargeUpdate(
                        "INSERT INTO " + target + " (" + columns + ") SELECT " + columns + " FROM " + STAGE);
                if (inserted != stagedRows) {
                    throw new SQLException("PostgreSQL reported " + inserted + " inserts for " + stagedRows
                            + " staged rows. Check insert rules and triggers.");
                }
            }
        }
    }

    @Override public void close() throws SQLException {
        try (connection; stageInsert) {
            if (!committed) connection.rollback();
        }
    }
}
