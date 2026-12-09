# Framework-independent ETL DSL

A Java 21 compiler for declaring ETL pipelines with explicit schemas. It lowers an ANTLR AST to a typed, framework-independent plan. Apache Hop executes native pipelines and Apache Spark executes Java DataFrame operations. The Windows launcher supplies each backend with its own runtime classpath.

## Build and run

Install JDK 21 and Maven 3.9, set `JAVA_HOME` to the JDK, and open PowerShell in this directory.

```powershell
mvn -version
mvn clean verify

.\etl.ps1 validate examples/revenue.etl
.\etl.ps1 explain examples/revenue.etl
.\etl.ps1 compile examples/revenue.etl --backend hop
.\etl.ps1 run examples/revenue.etl --backend hop
.\etl.ps1 run examples/revenue.etl --backend spark
```

Both revenue runs write `output/revenue.csv`. Each successful run replaces the file. The expected rows are Germany with 300 revenue and 1 order, and Poland with 450 revenue and 3 orders. Use `examples/filter.etl` for the basic filter and `examples/projections.etl` for selection, rename, map, cast, distinct, arithmetic, and AVG. `examples/invalid-type.etl` demonstrates a compile-time error. Exit codes are 0 for success, 2 for invalid DSL or command usage, and 1 for I/O or runtime failure.

`mvn verify` runs the compiler tests, the two native runtime smoke tests, and CLI integration tests. This optional Python 3.10+ command compares a saved CSV with the fixture.

```powershell
python integration-tests/compare_csv.py datasets/expected-revenue.csv output/revenue.csv --numeric total_revenue --numeric total_orders
```

## PostgreSQL

Docker Desktop and Compose run PostgreSQL locally. Copy the example development settings to `.env` and load them into the PowerShell session for the CLI.

```powershell
Copy-Item config/local.env.example .env
Get-Content .env | ForEach-Object {
    if ($_ -match '^([A-Z_]+)=(.*)$') { [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process') }
}
docker compose up -d --wait
.\etl.ps1 run examples/revenue-postgres.etl --backend hop
.\etl.ps1 run examples/postgres-roundtrip.etl --backend spark

$env:ETL_VERIFY_PG = '1'
mvn verify
```

The example writes to `public.sales_report` and reads it back into `public.sales_report_copy`. Use either backend for either command. Both engines append to existing tables, and repeated runs append additional rows. Compose initializes the two tables on first start. The PostgreSQL integration test uses a temporary schema and checks both read/write paths and append behavior independently.

Connection properties come from `ETL_PG_HOST`, `ETL_PG_PORT`, `ETL_PG_DATABASE`, `ETL_PG_USER`, and `ETL_PG_PASSWORD`. The defaults are `127.0.0.1`, `5433`, `etl`, and `etl` for the first four values. PostgreSQL execution requires a password value. PostgreSQL sources and targets must contain each declared column with the corresponding SQL type. Use `text`, `integer`, `bigint`, `numeric(28,8)`, and `boolean` for the five DSL types.

## Native Hop artifacts

`compile --backend hop` writes the `.hpl` and its JSON metadata under `output/hop`. Use `--artifacts <directory>` to choose another folder. In Hop 2.20.0, use that directory as the project home or point your project's metadata base folder to its `metadata` subdirectory. Open the `.hpl` and select the `etl-local` run configuration. For PostgreSQL pipelines, launch Hop with the five environment variables above. Connection metadata holds variable references. The artifact records absolute CSV paths from the machine that compiled it. On a Turkish-locale JVM, use `-Duser.language=en -Duser.country=US` in Hop's JVM options to work around a reflective field-name issue. The DSL launcher sets these options for the Hop backend. [Apache Hop project metadata](https://hop.apache.org/manual/latest/projects/metadata.html)

## Language and execution semantics

- Declare datasets before use. Keywords are case-insensitive, identifiers are matched as written, and columns within a schema must have distinct names even when case is ignored.
- CSV inputs are local UTF-8 files with comma separators, double-quoted fields, and a header matching the declared column names and order. Relative paths resolve from the DSL file. Use forward slashes in Windows paths. CSV output is also a single UTF-8 file with a header. Output row order is unspecified.
- Empty strings are represented as null. They read and write as empty CSV cells. Filter predicates admit rows that evaluate to true. Logic follows SQL's three-valued rules, and null join keys are excluded. Rows with null group keys form a group. `COUNT(*)` counts all rows, while `COUNT(column)`, `SUM`, and `AVG` ignore nulls. On empty input, an ungrouped aggregate emits one row with zero counts and null sums/averages.
- The DSL supports `STRING`, `INTEGER` (32-bit), `LONG` (64-bit), `DECIMAL(28,8)`, and `BOOLEAN`. Integer arithmetic promotes to `LONG`. Decimal results round half up to eight places. Numeric casts to integers truncate toward zero and enforce the target range. Text casts accept signed whole numbers for integral targets, decimal or exponent notation for `DECIMAL`, and `true` or `false` for `BOOLEAN`. Invalid conversions, division by zero, and overflow fail at runtime when evaluated.
- `SELECT dataset COLUMNS ...` projects columns or named expressions. `MAP dataset ADD expression AS alias` adds columns. `RENAME dataset COLUMNS old TO new` renames columns. `DISTINCT dataset` compares the whole row. String comparison supports case-sensitive equality and inequality.
- `JOIN left WITH right ON ...` is an inner equijoin using qualified, identically typed keys, with `AND` for composite keys. Left names are preserved. Colliding right columns get a dataset-name prefix and, if needed, additional leading underscores. Duplicate matches retain their multiplicity.
- `GROUP dataset [BY ...] AGGREGATE ...` returns the keys and named aggregates. Multiple outputs are supported. Output commits are per destination, so a failed multi-output pipeline may have already written to another destination.

See [PROGRESS.md](PROGRESS.md) for verified functionality and implementation details.

Runtime documentation covers the Java 21 setup and the framework APIs. [Apache Hop installation](https://hop.apache.org/manual/latest/getting-started/hop-download-install.html) · [Apache Spark 4.0.3 documentation](https://spark.apache.org/docs/4.0.3/)
