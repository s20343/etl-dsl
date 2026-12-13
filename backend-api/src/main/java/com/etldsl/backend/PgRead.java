package com.etldsl.backend;

import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.stream.IntStream;

/** Streams PostgreSQL rows using the same metadata and scalar representations on both backends. */
public final class PgRead implements AutoCloseable {
    private final Connection connection;
    private final Statement statement;
    private final ResultSet rows;
    private final Type[] types;
    private final PgSettings querySettings;
    private final String queryLabel;

    private PgRead(Connection connection, Statement statement, ResultSet rows, Type[] types,
                   PgSettings querySettings, String queryLabel) {
        this.connection = connection;
        this.statement = statement;
        this.rows = rows;
        this.types = types;
        this.querySettings = querySettings;
        this.queryLabel = queryLabel;
    }

    public static PgRead open(PgSettings settings, String table, String[] names, Type[] types) throws SQLException {
        return open(settings, null, table, names, types);
    }

    public static PgRead openQuery(PgSettings settings, String name, String sql, String[] names, Type[] types)
            throws SQLException {
        return open(settings, name, sql, names, types);
    }

    private static PgRead open(PgSettings settings, String name, String location, String[] names, Type[] types)
            throws SQLException {
        boolean query = name != null;
        var fields = IntStream.range(0, names.length).mapToObj(index -> new Schema.Field(names[index], types[index])).toList();
        var source = new Plan.Source(name, new Schema(fields),
                new Plan.Endpoint(Plan.Format.POSTGRESQL, location, CsvOptions.DEFAULT, settings.reference(), query),
                Map.of(), Plan.ErrorPolicy.FAIL, null);
        var label = PgSettings.sourceLabel(source);
        var connection = query ? settings.connectQuery() : settings.connect(label);
        try {
            if (query) {
                beginQueryTransaction(connection);
                settings.checkQuery(connection, source);
                var statement = connection.prepareStatement(PgSettings.readQuery(source));
                statement.setFetchSize(512);
                return new PgRead(connection, statement, statement.executeQuery(), types.clone(), settings, label);
            }
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
            settings.checkInput(connection, source);
            var statement = connection.createStatement();
            statement.setFetchSize(512);
            return new PgRead(connection, statement, statement.executeQuery(PgSettings.readQuery(source)), types.clone(), null, null);
        } catch (SQLException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            throw query ? settings.queryFailure(label, failure) : failure;
        } catch (RuntimeException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    static void beginQueryTransaction(Connection connection) throws SQLException {
        connection.setReadOnly(true);
        connection.setAutoCommit(false);
        try (var statement = connection.createStatement()) {
            statement.execute("SET TRANSACTION READ ONLY");
            statement.execute("SET LOCAL standard_conforming_strings = on");
        }
    }

    public Object[] next() throws SQLException {
        try {
            return readRow();
        } catch (SQLException failure) {
            throw querySettings == null ? failure : querySettings.queryFailure(queryLabel, failure);
        }
    }

    private Object[] readRow() throws SQLException {
        if (!rows.next()) return null;
        var values = new Object[types.length];
        for (int i = 0; i < values.length; i++) {
            int column = i + 1;
            values[i] = switch (types[i].kind()) {
                case INTEGER, LONG -> {
                    long value = rows.getLong(column);
                    yield rows.wasNull() ? null : value;
                }
                case BOOLEAN -> {
                    boolean value = rows.getBoolean(column);
                    yield rows.wasNull() ? null : value;
                }
                case STRING, DECIMAL, DATE, TIMESTAMP -> rows.getString(column);
            };
        }
        return values;
    }

    @Override public void close() throws SQLException {
        try (connection; statement; rows) {
            // Close the cursor, statement and read-only transaction in that order.
        } catch (SQLException failure) {
            throw querySettings == null ? failure : querySettings.queryFailure(queryLabel, failure);
        }
    }
}
