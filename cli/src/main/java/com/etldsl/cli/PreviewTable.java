package com.etldsl.cli;

import com.etldsl.ir.Plan;
import com.etldsl.types.Type;
import com.etldsl.types.TypeValues;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;

final class PreviewTable {
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern(TypeValues.TIMESTAMP_FORMAT, Locale.ROOT);

    private PreviewTable() {}

    static void print(PrintWriter out, Plan.Dataset dataset, List<Object[]> rows, int limit) {
        var schema = dataset.schema();
        var header = schema.names().toArray(String[]::new);
        var widths = java.util.Arrays.stream(header).mapToInt(String::length).toArray();
        var values = rows.stream().map(row -> {
            var cells = new String[header.length];
            for (int i = 0; i < cells.length; i++) {
                cells[i] = format(row[i], schema.fields().get(i).type());
                widths[i] = Math.max(widths[i], cells[i].length());
            }
            return cells;
        }).toList();
        out.println("Preview of " + dataset.name());
        line(out, header, widths);
        line(out, java.util.Arrays.stream(widths).mapToObj(width -> "-".repeat(width)).toArray(String[]::new), widths);
        values.forEach(row -> line(out, row, widths));
        if (rows.isEmpty()) out.println("No rows.");
        else out.printf("Displayed %d row(s), limit %d.%n", rows.size(), limit);
    }

    private static void line(PrintWriter out, String[] cells, int[] widths) {
        for (int i = 0; i < cells.length; i++) {
            if (i > 0) out.print(" | ");
            out.print(cells[i]);
            if (i < cells.length - 1) out.print(" ".repeat(widths[i] - cells[i].length()));
        }
        out.println();
    }

    private static String format(Object value, Type type) {
        if (value == null) return "NULL";
        if (type.isString()) return "\"" + value.toString().replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t") + "\"";
        if (value instanceof BigDecimal decimal) return decimal.toPlainString();
        if (value instanceof LocalDateTime timestamp) return timestamp.format(TIMESTAMP);
        return value.toString();
    }
}
