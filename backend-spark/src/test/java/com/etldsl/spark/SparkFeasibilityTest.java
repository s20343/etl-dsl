package com.etldsl.spark;

import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SparkFeasibilityTest {
    @TempDir Path temp;

    @Test
    void dataframeFiltersCsvAndWritesNativeCsv() throws Exception {
        var input = Files.writeString(temp.resolve("in.csv"), "amount\n200\n-50\n");
        var output = temp.resolve("out");
        var builder = SparkSession.builder().appName("CSV feasibility").master("local[2]")
                .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.warehouse.dir", temp.resolve("warehouse").toUri().toString());
        if (System.getProperty("os.name").startsWith("Windows")) {
            builder.config("spark.hadoop.fs.file.impl", WindowsLocalFileSystem.class.getName());
        }
        try (var spark = builder.getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            spark.read().schema("amount INT").option("header", true).csv(input.toUri().toString())
                    .filter(col("amount").geq(0)).coalesce(1).write().option("header", true)
                    .csv(output.toUri().toString());
        }
        try (var files = Files.list(output)) {
            var part = files.filter(p -> p.getFileName().toString().startsWith("part-")).findFirst().orElseThrow();
            assertEquals(List.of("amount", "200"), Files.readAllLines(part));
        }
    }
}
