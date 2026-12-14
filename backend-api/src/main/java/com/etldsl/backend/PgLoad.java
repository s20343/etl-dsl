package com.etldsl.backend;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;

import java.math.BigDecimal;
import java.sql.Connection;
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
    private final PgSettings settings;
    private final Plan.Output output;
    private final Connection connection;
    private final PgSettings.OutputMapping mapping;
    private final PreparedStatement stageInsert;
    private final String columns;
    private final String keys;
    private int pending;
    private long stagedRows;
    private boolean committed;

    public PgLoad(PgSettings settings, Plan.Output output) throws SQLException {
        this.settings = settings;
        this.output = output;
        columns = output.schema().names().stream().map(PgSettings::quote).collect(Collectors.joining(", "));
        keys = output.keys().stream().map(PgSettings::quote).collect(Collectors.joining(", "));
        connection = settings.connect(PgSettings.destinationLabel(output));
        try {
            // The final statements need a fresh snapshot after waiting for another writer.
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            mapping = settings.outputMapping(connection, output);
            var definitions = output.schema().fields().stream()
                    .map(field -> PgSettings.quote(field.name()) + " " + sqlType(field.type()))
                    .collect(Collectors.joining(", "));
            try (var statement = connection.createStatement()) {
                if (mapping.missing()) {
                    statement.execute("CREATE TEMP TABLE " + STAGE + " (" + PgSettings.columnDefinitions(output.schema())
                            + ") ON COMMIT DROP");
                } else if (output.mode() == Plan.LoadMode.UPSERT) {
                    // COPY the column types and collations for the staged comparison. The
                    // temp table has no target constraints, defaults, indexes or triggers.
                    statement.execute("CREATE TEMP TABLE " + STAGE + " ON COMMIT DROP AS SELECT " + columns
                            + " FROM " + PgSettings.quotedTable(output.endpoint().location()) + " WITH NO DATA");
                } else {
                    statement.execute("CREATE TEMP TABLE " + STAGE + " (" + definitions + ") ON COMMIT DROP");
                }
            }
            var parameters = String.join(", ", Collections.nCopies(output.schema().fields().size(), "?"));
            stageInsert = connection.prepareStatement("INSERT INTO " + STAGE + " (" + columns + ") VALUES (" + parameters + ")");
        } catch (SQLException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            throw settings.sqlFailure(null, failure);
        } catch (RuntimeException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(settings.sqlFailure(null, cleanup)); }
            throw failure;
        }
    }

    /** Entry point for the exported Hop sink. */
    public static PgLoad open(Map<String, String> variables, String table, String mode, String[] names, Type[] types)
            throws SQLException {
        return open(variables, table, mode, names, types, new String[0]);
    }

    public static PgLoad open(Map<String, String> variables, String table, String mode, String[] names, Type[] types,
                              String[] keys)
            throws SQLException {
        return open(variables, table, mode, names, types, keys, false);
    }

    public static PgLoad open(Map<String, String> variables, String table, String mode, String[] names, Type[] types,
                              String[] keys, boolean createIfMissing)
            throws SQLException {
        return open(variables, table, mode, names, types, keys, createIfMissing, Plan.Output.DEFAULT_BATCH_SIZE);
    }

    public static PgLoad open(Map<String, String> variables, String table, String mode, String[] names, Type[] types,
                              String[] keys, boolean createIfMissing, int batchSize)
            throws SQLException {
        return open(PgSettings.fromEnvironment(variables), table, mode, names, types, keys, createIfMissing, batchSize);
    }

    public static PgLoad open(PgSettings settings, String table, String mode, String[] names, Type[] types,
                              String[] keys, boolean createIfMissing, int batchSize)
            throws SQLException {
        var fields = IntStream.range(0, names.length).mapToObj(index -> new Schema.Field(names[index], types[index])).toList();
        return new PgLoad(settings, new Plan.Output(null, new Schema(fields),
                new Plan.Endpoint(Plan.Format.POSTGRESQL, table, com.etldsl.ir.CsvOptions.DEFAULT, settings.reference()),
                Plan.LoadMode.valueOf(mode), java.util.List.of(keys),
                createIfMissing, batchSize, null));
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
        try {
            stage(row);
        } catch (SQLException failure) {
            throw destinationFailure(failure);
        }
    }

    private void stage(Object[] row) throws SQLException {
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
        if (++pending == output.batchSize()) flush();
    }

    private void check(int index, Object value, Schema.Field field) {
        var check = mapping.checks().get(field.name());
        String label = output.endpoint().location() + "." + field.name();
        if (value == null) {
            if (output.keys().contains(field.name())) throw new IllegalArgumentException(label + ": NULL incoming UPSERT key");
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
        String canonical = output.endpoint().location();
        String target = PgSettings.quotedTable(canonical);
        boolean overwrite = output.mode() == Plan.LoadMode.OVERWRITE;
        try {
            flush();
            if (stagedRows > 0 && output.mode() == Plan.LoadMode.UPSERT) checkDuplicateKeys();
            if (stagedRows > 0 || overwrite || mapping.missing()) applyToTarget(canonical, target, overwrite);
            connection.commit();
            committed = true;
        } catch (SQLException failure) {
            throw destinationFailure(failure);
        }
    }

    private void checkDuplicateKeys() throws SQLException {
        try (var statement = connection.createStatement();
             var duplicates = statement.executeQuery("SELECT 1 FROM " + STAGE + " GROUP BY " + keys
                     + " HAVING count(*) > 1 LIMIT 1")) {
            if (duplicates.next()) throw new SQLException("Duplicate incoming UPSERT keys for KEY " + output.keys() + ".");
        }
    }

    private void applyToTarget(String canonical, String target, boolean overwrite) throws SQLException {
        // All DSL writers take the same transaction-scoped lock. The relation lock also
        // holds off concurrent DDL and, for OVERWRITE, writers outside the DSL.
        try (var lock = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            lock.setString(1, "etldsl:" + canonical);
            lock.execute();
        }
        try (var statement = connection.createStatement()) {
            boolean create = mapping.missing() && settings.relationOid(connection, canonical) == 0;
            if (create) statement.execute(PgSettings.createDestinationSql(output));
            statement.execute("LOCK TABLE " + target + (overwrite ? " IN SHARE ROW EXCLUSIVE MODE" : " IN ROW EXCLUSIVE MODE"));
            if (!mapping.accepts(settings.outputMapping(connection, output))) {
                throw new SQLException("Destination column definitions changed while rows were staged. Run destination validation and retry.");
            }
            if (overwrite && !create) {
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
                var assignments = output.schema().names().stream().filter(name -> !output.keys().contains(name))
                        .map(PgSettings::quote).map(name -> name + " = EXCLUDED." + name).collect(Collectors.joining(", "));
                boolean upsert = output.mode() == Plan.LoadMode.UPSERT;
                var conflict = !upsert ? "" : " WHERE true ON CONFLICT (" + keys + ") "
                        + (assignments.isEmpty() ? "DO NOTHING" : "DO UPDATE SET " + assignments);
                long inserted = statement.executeLargeUpdate(
                        "INSERT INTO " + target + " (" + columns + ") SELECT " + columns + " FROM " + STAGE + conflict);
                if (inserted != stagedRows) {
                    if (upsert && assignments.isEmpty()) {
                        checkKeyOnlyResult(statement, target);
                    } else {
                        throw new SQLException("PostgreSQL reported " + inserted + (upsert ? " upserts for " : " inserts for ")
                                + stagedRows + " staged rows. Check insert rules and triggers.");
                    }
                }
            }
        }
    }

    private SQLException destinationFailure(SQLException failure) {
        var state = failure.getSQLState();
        if (state == null) return settings.sqlFailure(null, failure);
        String reason = switch (state) {
            case "23502" -> "NOT NULL violation";
            case "23503" -> "foreign-key violation";
            case "23505" -> "primary-key or unique violation";
            case "23514" -> "CHECK violation";
            case "23P01" -> "exclusion constraint violation";
            default -> "database error";
        };
        // PostgreSQL's diagnostic includes the constraint or column when the server knows it.
        return settings.sqlFailure(reason, failure);
    }

    private void checkKeyOnlyResult(java.sql.Statement statement, String target) throws SQLException {
        var matches = output.keys().stream().map(PgSettings::quote)
                .map(key -> "target." + key + " = incoming." + key).collect(Collectors.joining(" AND "));
        try (var missing = statement.executeQuery("SELECT 1 FROM " + STAGE + " incoming WHERE NOT EXISTS "
                + "(SELECT 1 FROM " + target + " target WHERE " + matches + ") LIMIT 1")) {
            if (missing.next()) throw new SQLException("A staged UPSERT key is missing after INSERT. Check insert rules and triggers.");
        }
    }

    @Override public void close() throws SQLException {
        try (connection; stageInsert) {
            if (!committed) connection.rollback();
        } catch (SQLException failure) {
            throw settings.sqlFailure(null, failure);
        }
    }
}
