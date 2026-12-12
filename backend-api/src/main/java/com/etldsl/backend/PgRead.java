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

/** Streams a named PostgreSQL source for native Hop without resolving passwords through template expansion. */
public final class PgRead implements AutoCloseable {
    private final Connection connection;
    private final Statement statement;
    private final ResultSet rows;
    private final Type[] types;

    private PgRead(Connection connection, Statement statement, ResultSet rows, Type[] types) {
        this.connection = connection;
        this.statement = statement;
        this.rows = rows;
        this.types = types;
    }

    public static PgRead open(PgSettings settings, String table, String[] names, Type[] types) throws SQLException {
        var fields = IntStream.range(0, names.length).mapToObj(index -> new Schema.Field(names[index], types[index])).toList();
        var source = new Plan.Source(null, new Schema(fields),
                new Plan.Endpoint(Plan.Format.POSTGRESQL, table, CsvOptions.DEFAULT, settings.reference()),
                Map.of(), Plan.ErrorPolicy.FAIL, null);
        var label = "PostgreSQL source '" + table + "' on connection '" + settings.reference().name() + "'";
        var connection = settings.connect(label);
        try {
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
            settings.checkInput(connection, source);
            var statement = connection.createStatement();
            statement.setFetchSize(512);
            return new PgRead(connection, statement, statement.executeQuery(PgSettings.readQuery(source)), types.clone());
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    public Object[] next() throws SQLException {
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
        }
    }
}
