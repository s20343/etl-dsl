# Framework-independent ETL DSL

A Java 21 compiler for declaring ETL pipelines with explicit or inferred schemas. It lowers an ANTLR AST to a typed, framework-independent plan. Apache Hop executes native pipelines and Apache Spark executes Java DataFrame operations. The Windows launcher supplies each backend with its own runtime classpath.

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

`mvn verify` runs the compiler and CLI unit tests, the two backend smoke tests, and the integration tests. This optional Python 3.13+ command compares a saved CSV with the fixture and distinguishes unquoted NULL fields from quoted empty strings.

```powershell
python integration-tests/compare_csv.py datasets/expected-revenue.csv output/revenue.csv --numeric total_revenue --numeric total_orders
```

## Install and run the distribution

Use the verified archive at `output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip`. To regenerate it from the source checkout, run `pwsh -NoProfile -File .\package.ps1` with Maven available. `-UseBuiltJars` packages the current Maven build output.

```powershell
$install = Join-Path $env:TEMP 'ETL DSL'
Expand-Archive output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip -DestinationPath $install
& "$install/bin/etl.ps1" validate "$install/examples/revenue.etl"
& "$install/bin/etl.ps1" preview "$install/examples/revenue.etl" --dataset summary --backend hop
& "$install/bin/etl.ps1" run "$install/examples/revenue.etl" --backend hop
& "$install/bin/etl.ps1" run "$install/examples/revenue.etl" --backend spark
```

End users need Java 21 and a writable installation directory. The launchers support `JAVA_HOME` or Java on `PATH`. The archive contains the CLI, separate Hop and Spark libraries, JVM configuration, sample pipelines and data, and third-party notices. It supports `validate`, `explain`, `schema`, `preview`, `visualize`, `compile`, and `run` with the same arguments as the development launcher. On a POSIX system, invoke `sh bin/etl validate examples/revenue.etl` from the extracted directory. [Packaged usage notes](packaging/README.md) · [Java 21 launcher reference](https://docs.oracle.com/en/java/javase/21/docs/specs/man/java.html)

For PostgreSQL, supply the process environment variables documented below. For native Hop execution or editing, install the matching Hop client separately. The packaged revenue example writes `output/revenue.csv` inside the installation and produces the two country totals shown above. File paths in a pipeline resolve relative to the pipeline file. CLI flags such as `--output` and `--artifacts` resolve relative to the current directory. Packaged execution was verified on Windows, including paths with spaces. The POSIX launcher passed a shell syntax check.

To verify a built archive on Windows, run the smoke test below. It extracts into the system temporary directory and runs the CLI from a separate working directory with a Java-only application PATH. Add `-Postgres` when the test database environment is set to exercise PostgreSQL authentication and exact values.

```powershell
pwsh -NoProfile -File .\packaging\verify.ps1 -Archive output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip
```

## Visualize a pipeline

```powershell
.\etl.ps1 visualize examples/revenue.etl --output output/revenue-pipeline.html
Invoke-Item output/revenue-pipeline.html
```

The standalone HTML shows the compiled data flow, including connector and operation types, inputs to JOIN, LOOKUP and UNION, validation and rejected rows, QUALITY and PROFILE, and PostgreSQL loading modes. Expand the dataset sections to see compiled field types and order. The revenue example shows two CSV sources, a filter, a join, a group stage, and one CSV destination. The same compiled plan produces the same graph.

The command accepts typed parameters and optional backend checking. Compilation may inspect source metadata or read samples for inference. Graph generation does not execute transformations or write declared destinations. The graph omits SQL, paths, resolved parameter values and database connection settings. Graph width grows with the number of stages, so wide pipelines can be scrolled horizontally.

## Compare backend results

Milestone 7 is complete. On 15 December 2026, `mvn clean verify` with `ETL_VERIFY_PG=1` against SCRAM-authenticated PostgreSQL 17.7 passed **125 tests** across seven Maven modules. The suite included 35 compiler tests, two backend smoke tests, one CLI unit test, and 87 integration tests. Maven finished in 49 minutes 38 seconds with zero failures, errors, or skips. The independent launcher recorded exit code `0`. [Full verification record](PROGRESS.md#final-postgresql-regression)

Hop and Spark matched independently specified results for typed records, quality metrics, rejects, and transaction outcomes. At Milestone 7 closeout, the ZIP matched the clean build's application code and runtime dependencies, including the Spark CSV fix for paths with spaces. Standalone Hop 2.20.0 matched the revenue output from both CLI backends and preserved the published CSV when an invalid integer caused execution to fail. [Backend consistency report](BACKEND-CONSISTENCY.md)

## Local Spring Boot API

The `web-api` module runs the compiler and both existing execution backends behind a loopback REST API. Build and start it from the checkout with Java 21.

```powershell
mvn -pl web-api -am package -DskipTests
.\web.ps1
```

In another terminal, run `Invoke-RestMethod http://127.0.0.1:8080/api/health`. The API supports validation, schemas, preview, structured graphs, execution, and workspace example discovery. Its default workspace is `output/web-workspace`. The API reference includes the revenue walkthrough, exact preview values, server-side database configuration and error and execution response contracts. [REST API reference](web-api/README.md)

Milestone 8 Batch 1 (ADV-07) is complete. On 15 December 2026, `mvn clean verify` with `ETL_VERIFY_PG=1` against SCRAM-authenticated PostgreSQL 17.7 passed **132 tests across eight Maven modules** in **54 minutes 56 seconds**. The suite included 35 compiler tests, two backend smoke tests, one CLI unit test, one web unit test, six REST integration tests, and 87 CLI integration tests. There were zero failures, errors, or skips, and the launcher recorded exit code `0`. The production web launcher, rebuilt CLI ZIP, and standalone Hop 2.20.0 checks passed separately. [Final verification record](PROGRESS.md#final-postgresql-verification)

## ETL Studio

Start the backend from the repository root with `.\web.ps1`. Then run `npm ci` and `npm start` in `frontend/`, and open `http://127.0.0.1:4200`. The dark workspace combines a DSL editor, compiled graph, schema and preview tables, diagnostics, and execution outcomes. Use the backend selector to preview or run the same pipeline with Apache Hop or Apache Spark. [Frontend setup and walkthrough](frontend/README.md)

Milestone 8 is complete for ADV-07 through ADV-10. The production Angular build, 11 Angular tests, and six real browser scenarios passed. The browser checks covered both backends and disposable PostgreSQL, including preview safety and partial execution outcomes. On 16 December 2026, the full `mvn clean verify` with `ETL_VERIFY_PG=1` passed **132 tests across eight Maven modules** in **54 minutes 40 seconds**. PostgreSQL 17.7 ran with SCRAM. The launcher recorded exit code `0`, with zero test failures, errors, or skips. [Working application screenshots](docs/screenshots/) · [Verification record](PROGRESS.md#final-batch-2-postgresql-verification)

## Diagnosing a pipeline

`validate`, `explain`, `compile`, and `run` use the same diagnostic headings. DSL errors show the line and column when the compiler has that location. An unknown column also lists the columns available on the affected dataset.

~~~text
Semantic error at line 3, column 46

Unknown column 'salary' in 'customers'.
Available columns: id, name, amount

Suggestion: Check the column name or use an available column.
~~~

Use `--debug` on a command to include the technical trace. Normal output retains the failure message and useful details such as record locations, rule names, threshold counts, or PostgreSQL SQLSTATE. Exit code `2` covers invalid DSL, command arguments, or backend capabilities. Exit code `1` covers live configuration, I/O, and execution failures.

`validate --backend hop|spark` and `explain --backend hop|spark` check the typed plan against the selected backend. Omitting `--backend` keeps these commands framework-independent. Both backends support the current DSL operations. Native pipeline export is available with Hop. An unavailable backend library is reported as a configuration problem. Backend validation does not start execution or publish data. Inferred schemas still access their sources, and `validate --check-destinations` checks live configurations.

~~~powershell
.\etl.ps1 validate examples/invalid-type.etl
.\etl.ps1 validate examples/parameterized-report.etl --param minimum_amount=bad --debug
.\etl.ps1 validate examples/revenue.etl --backend hop
.\etl.ps1 explain examples/revenue.etl --backend spark
.\etl.ps1 compile examples/revenue.etl --backend spark
~~~

The first two commands return `2` with a source position. The second includes technical details. Hop validation and Spark explanation succeed. The last command returns `2` with a backend compatibility diagnostic and guidance to use Hop for export.

On 14 December 2026, `mvn clean verify` with `ETL_VERIFY_PG=1` and SCRAM-authenticated PostgreSQL 17.7 passed 117 tests. This includes 35 compiler tests, two backend smoke tests, and 80 integration tests, with zero failures, errors, or skips. Standalone Hop 2.20.0 resolved the named credentials at runtime and preserved an existing destination when its password was missing. See [the Batch 1 verification record](PROGRESS.md#milestone-7-batch-1-validation-and-security).

## Inspect schemas and preview data

~~~powershell
.\etl.ps1 schema examples/revenue.etl
.\etl.ps1 schema examples/revenue.etl --dataset summary
.\etl.ps1 preview examples/revenue.etl --dataset summary --limit 5 --backend hop
.\etl.ps1 preview examples/revenue.etl --dataset summary --limit 5 --backend spark
~~~

`schema` shows compiled datasets and their ordered columns with DSL types. Use `--dataset` to show one dataset. Inferred and overridden schemas, rejected rows, quality reports, and profiles use the same schema the compiler passes to the backends. Compiling can read source metadata or infer types from source data. Use `validate --check-destinations` for live destination validation.

`preview` requires a dataset and a backend. `--limit` accepts a positive integer and defaults to 10. The table displays NULL as `NULL`, empty text as `""`, and spaces inside quotes. It preserves decimal places and timestamp microseconds. The revenue preview shows Germany with revenue 300 and one order, and Poland with revenue 450 and three orders. Use a DSL `SORT` when the displayed order matters.

Preview executes the selected dataset and its upstream dependencies, including applicable quality checks and thresholds. The limit caps the table after those operations. Preview publishes no file or PostgreSQL destination and resolves no destination credentials. It can still read live sources for compilation and extraction. Use `validate` or `run` for checks across the full pipeline. Both inspection commands accept the existing `--param` and `--param-null` options.

## Read an execution summary

~~~powershell
.\etl.ps1 run examples/revenue.etl --backend hop
.\etl.ps1 run examples/revenue.etl --backend spark
~~~

Both runs report `SUCCESS`, five order records, and two staged CSV records with status `PUBLISHED`. Each summary identifies the pipeline and backend, gives overall status, and measures elapsed time from backend preflight through execution and cleanup. Compilation and console rendering are outside this timing.

Source counts include records examined by recoverable row classification. Quality counts are per stage and show how many records that stage accepted, rejected, or skipped. Spark reports counts from materialized stages that finished. Hop reports counts from one execution of each measured stream after a successful run. After an unsuccessful Hop run, the summary retains the destination outcomes and omits source and stage counts because branches may have stopped early.

Each destination reports its own outcome. `PUBLISHED` follows a successful atomic CSV or JSON move, and `COMMITTED` follows a successful PostgreSQL commit. The count of records staged describes the rows accepted by the writer before publication. For PostgreSQL APPEND, OVERWRITE, and UPSERT, it does not split inserted and updated rows. `FAILED` identifies a destination error, `NOT_PUBLISHED` identifies an abandoned stage, and `NOT_RUN` identifies an unopened destination. A failure at a later destination preserves any publication or commit that already succeeded.

The CLI uses existing redaction for summaries and diagnostics. Standalone Hop exports continue to use Hop's native logs.

The Batch 2 standalone Hop check ran a native PostgreSQL export and preserved its destination when a credential was unavailable. [Batch 2 verification record](PROGRESS.md#milestone-7-batch-2-pipeline-usability)

## PostgreSQL

Docker Desktop and Compose run PostgreSQL locally. Copy the example development settings to `.env` and load them into the PowerShell session for the CLI.

```powershell
if (!(Test-Path .env)) { Copy-Item config/local.env.example .env }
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

Connection properties come from `ETL_PG_HOST`, `ETL_PG_PORT`, `ETL_PG_DATABASE`, `ETL_PG_USER`, and `ETL_PG_PASSWORD`. The defaults are `127.0.0.1`, `5433`, `etl`, and `etl` for the first four values. PostgreSQL execution requires a password value. PostgreSQL sources with explicit schemas must have columns compatible with the declared types. Supported SQL types include `text`, `varchar(n)`, `smallint`, `integer`, `bigint`, `numeric(p,s)`, `boolean`, `date`, and `timestamp without time zone`.

Set passwords in the launch environment. Named connections use the variable named by `PASSWORD ENV`, and the CLI masks resolved passwords in plans, console messages, and debug traces. PostgreSQL driver messages omit detailed server payloads while retaining SQLSTATE. Hop artifacts store connection environment references, which standalone Hop resolves from its runtime environment. Native compilation rejects a parameter value that exactly matches a configured password. Keep secret literals out of DSL files and command arguments, where shells or other tools may capture them. Operating-system administrators, external appenders, PostgreSQL server logs, and side effects of user-defined SQL functions are outside the CLI's console redaction boundary. [pgJDBC connection properties](https://jdbc.postgresql.org/documentation/use/#connection-parameters) · [Spark 4.0 redaction settings](https://spark.apache.org/docs/4.0.4/configuration.html)

To check an authentication failure on a disposable password-authenticated server, run the following after loading the development environment. The command should return `2` with SQLSTATE `28P01` during query schema inference. Both the normal diagnostic and technical trace omit the password value.

~~~powershell
$savedPassword = $env:ETL_PG_PASSWORD
try {
    $env:ETL_PG_PASSWORD = 'temporary-invalid-password-for-verification'
    .\etl.ps1 validate examples/postgres-query.etl --debug
} finally {
    $env:ETL_PG_PASSWORD = $savedPassword
}
~~~

## Reusing a pipeline with parameters

Declare `PARAM name TYPE` after `PIPELINE`, before sources and transformations. Add `DEFAULT` followed by a typed literal, or supply a value each time you use the pipeline.

```text
PIPELINE CustomerReport
PARAM input_file STRING DEFAULT "customers.csv"
PARAM output_file STRING
PARAM minimum_amount DECIMAL(12,2) DEFAULT 1000
SOURCE customers FROM CSV $input_file SCHEMA (id INTEGER, name STRING, amount DECIMAL(12,2))
TRANSFORM eligible AS FILTER customers WHERE amount >= $minimum_amount
OUTPUT eligible TO CSV $output_file
```

`validate`, `explain`, `compile`, and `run` accept repeated `--param NAME=VALUE` and `--param-null NAME` options. Names are case-sensitive. Values use the declared DSL type and its normal checked conversions. Use ISO dates and local ISO timestamps for temporal overrides. A quoted shell argument such as `'label=April priority orders'` preserves spaces. The first equals sign separates the name and value. `--param 'label='` supplies an empty string, `--param label=NULL` supplies the text `NULL` for a string, and `--param-null label` supplies SQL NULL. `DEFAULT NULL` defines a nullable default.

Parameters are resolved as typed literals before schema inference or destination checks. Use `$name` in scalar expressions and as a whole CSV path or PostgreSQL table argument. Paths stay relative to the DSL file. Table names must be `table` or `schema.table`. Native Hop exports contain the resolved parameters. Recompile to use different parameter values.

```powershell
.\etl.ps1 validate examples/parameterized-report.etl --param minimum_amount=190
.\etl.ps1 explain examples/parameterized-report.etl --param minimum_amount=190
.\etl.ps1 run examples/parameterized-report.etl --backend hop --param minimum_amount=190
.\etl.ps1 run examples/parameterized-report.etl --backend spark --param minimum_amount=190
Get-Content output/parameterized-report.csv
```

The override returns order IDs `101` and `102`. With the default cutoff of 150, the report also includes `103`.

## Named PostgreSQL connections

```text
CONNECTION archive POSTGRESQL
    HOST ENV "ARCHIVE_HOST"
    PORT ENV "ARCHIVE_PORT"
    DATABASE ENV "ARCHIVE_DB"
    USER ENV "ARCHIVE_USER"
    PASSWORD ENV "ARCHIVE_PASSWORD"
OUTPUT orders TO POSTGRESQL "order_archive" CONNECTION archive
    MODE UPSERT KEY (order_id) CREATE IF NOT EXISTS BATCH SIZE 2
```

Declare connections after `PIPELINE` and before sources and transformations. Connection names are case-insensitive. Supply all five properties as environment-variable references. A named connection needs a hostname or IPv4 address, a port from 1 to 65535, a database name with letters, digits, underscores or hyphens, and a valid PostgreSQL role and password. Put `CONNECTION name` immediately after the table on a PostgreSQL source or destination. Endpoints without a name use `ETL_PG_*`.

An inferred PostgreSQL source needs its selected connection during validation, explanation, compilation, and execution. Explicit source schemas and destination credentials are checked when the operation connects, including `validate --check-destinations`. Native Hop metadata stores environment-variable references, and a standalone run reads those values from its process environment. The referenced environment values can change between runs with compatible schemas. Each destination commits its own transaction on its selected database.

To try `examples/named-postgres.etl`, start the Compose development database and load the `.env` variables above. The setup commands create a demo source table and a separate archive database. Run them once in a development environment where those names are available.

```powershell
docker compose exec -T postgres createdb -U $env:ETL_PG_USER etl_named_archive
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'CREATE TABLE public.named_order_source (order_id integer PRIMARY KEY, customer_id integer, amount numeric(12,2))'
Get-Content datasets/orders.csv | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c '\copy public.named_order_source FROM STDIN WITH (FORMAT CSV, HEADER TRUE)'

foreach ($prefix in @('ORDER_SOURCE', 'ORDER_ARCHIVE')) {
    [Environment]::SetEnvironmentVariable("${prefix}_HOST", $env:ETL_PG_HOST, 'Process')
    [Environment]::SetEnvironmentVariable("${prefix}_PORT", $env:ETL_PG_PORT, 'Process')
    [Environment]::SetEnvironmentVariable("${prefix}_USER", $env:ETL_PG_USER, 'Process')
    [Environment]::SetEnvironmentVariable("${prefix}_PASSWORD", $env:ETL_PG_PASSWORD, 'Process')
}
$env:ORDER_SOURCE_DB = $env:ETL_PG_DATABASE
$env:ORDER_ARCHIVE_DB = 'etl_named_archive'

.\etl.ps1 validate examples/named-postgres.etl --check-destinations --param minimum_amount=190
.\etl.ps1 run examples/named-postgres.etl --backend hop --param minimum_amount=190
.\etl.ps1 run examples/named-postgres.etl --backend spark --param minimum_amount=190
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ORDER_ARCHIVE_DB -c 'SELECT * FROM public.named_order_archive ORDER BY order_id'
```

The archive database contains order IDs `101` and `102` once each. For standalone Hop, compile the example with the same override and use `NamedPostgresArchive.hpl` with the `etl-local` run configuration and the same environment variables.

The PostgreSQL-enabled Maven suite creates and drops isolated databases and temporary roles. Run it on a disposable server with password authentication and a verification role that has `CREATEDB` and `CREATEROLE`. The credential tests check rejected passwords with SCRAM authentication.

The final 12 December 2026 verification passed all 90 tests with PostgreSQL 17.7 enabled. Standalone Hop loaded the named target and preserved its rows when a credential was unavailable.

## PostgreSQL query sources

Put `QUERY` before a quoted SQL string. The source uses `ETL_PG_*` by default. To use a declared connection, add `CONNECTION name` after the SQL string.

~~~sql
SOURCE active_customers FROM POSTGRESQL
    QUERY "SELECT id, name, amount FROM public.customers WHERE active = TRUE"
    SCHEMA (id INTEGER, name STRING, amount DECIMAL(12,2))

SOURCE totals FROM POSTGRESQL
    QUERY "SELECT COUNT(*) AS customers, SUM(amount) AS total FROM public.customers WHERE active = TRUE"
    CONNECTION reporting
    SCHEMA INFER OVERRIDE (total DECIMAL(20,2))
~~~

- Queries can select and alias columns, filter or join relations, compute aggregates, and use read-only common table expressions. Query-derived datasets can use the same transformations and CSV, JSON, or PostgreSQL outputs as table-derived datasets. Use a DSL `SORT` before `LIMIT` or output when the order matters.
- `SCHEMA INFER` describes the result through JDBC without executing the query or fetching rows. It preserves PostgreSQL's column-label order and works for zero-row results. Use unique SQL aliases that are valid DSL identifiers. Case-only duplicates are ambiguous. Explicit schema entries select result columns by their exact labels and set the DSL column order.
- The supported types are `INTEGER`, `LONG`, `DECIMAL`, `STRING`, `BOOLEAN`, `DATE`, and `TIMESTAMP` without a time zone. Bounded character and decimal columns retain their reported bounds when available. Specify an override for results with unknown decimal precision, such as a plain `SUM(numeric)`, or cast the SQL expression to an appropriate PostgreSQL result type. A DSL override checks values against its declared precision and scale without rounding. Timestamp values retain up to six fractional digits. Empty text and SQL `NULL` remain distinct. Floating-point values and timestamps with time zones require an explicit conversion in SQL to a supported result type.
- Inferred sources need PostgreSQL during `validate`, `explain`, `compile`, and `run`. For explicit schemas, use `validate --check-destinations` to check live result metadata. Each extraction checks live metadata and fetches in groups of up to 512 rows through the shared JDBC reader. Hop's independent branches can open separate cursors for the same source. Source errors are fatal and preserve dependent destination contents. PostgreSQL errors include SQLSTATE when available. [pgJDBC cursor-based reads](https://jdbc.postgresql.org/documentation/query/)

Use one `SELECT` statement, optionally preceded by `WITH`. Leave off the semicolon. The compiler rejects write commands, data-modifying CTEs, `SELECT INTO`, row locking, and recognized side-effecting or session-control calls. Use standard single-quoted SQL strings and double-quoted SQL identifiers. Dollar quoting, `E` and `U&` quoting, SQL placeholders, and question-mark operators are excluded. Double an apostrophe within a SQL string and escape SQL double quotes inside the DSL literal as `\"`. SQL text is a fixed DSL literal.

Both metadata inspection and data extraction run in PostgreSQL read-only transactions. Read-only mode still allows some side effects, including ones from functions, extensions, and foreign systems. Give the query connection a dedicated read role with `CONNECT`, schema `USAGE`, and `SELECT` on the specific tables or views the pipeline needs. Restrict its ability to execute untrusted functions or access external resources. Use a separate named connection for destinations that need write access. [PostgreSQL transaction access modes](https://www.postgresql.org/docs/17/sql-set-transaction.html)

Start the Compose database and load the `ETL_PG_*` variables as shown above. The example uses its own small query result and needs no seed tables.

~~~powershell
.\etl.ps1 validate examples/postgres-query.etl --check-destinations
.\etl.ps1 explain examples/postgres-query.etl
.\etl.ps1 run examples/postgres-query.etl --backend hop
Get-Content output/postgres-query.csv
.\etl.ps1 run examples/postgres-query.etl --backend spark
Get-Content output/postgres-query.csv
Get-Content -Raw output/postgres-query.json
.\etl.ps1 compile examples/postgres-query.etl --backend hop --artifacts output/hop-query
~~~

Both runs return IDs `101` and `102` in that order. ID `101` has an empty label and exact amount `123456789012345678.90`. ID `102` has a NULL label and amount `0.01`. In CSV the first label is `""` and the second label is an unquoted empty field. In JSON they appear as `""` and `null`.

For standalone Hop 2.20.0, use `PostgresQuery.hpl` from `output/hop-query` with the `etl-local` run configuration. Use the export as the project home and add its `csv-runtime/*` to Hop's classpath as described under native execution below. This includes the shared reader and PostgreSQL JDBC driver. Supply the `ETL_PG_*` variables or the named connection's environment variables to the Hop process. The export contains the literal SQL and credential references.

On 13 December 2026, `mvn clean verify` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 passed all 107 tests, comprising 33 compiler tests, two backend smoke tests, and 72 integration tests. There were zero failures, errors, or skips. Standalone Hop 2.20.0 extracted the named query successfully and preserved existing CSV, JSON, and PostgreSQL destinations when PostgreSQL blocked a write during extraction. See [the Batch 4A verification record](PROGRESS.md#milestone-6-batch-4a-postgresql-query-sources).

## Configuring CSV files

```text
SOURCE orders FROM CSV "orders.csv"
    DELIMITER ";" HEADER TRUE ENCODING "windows-1250"
    NULL VALUES ("N/A", "NULL")
    SCHEMA (id INTEGER, name STRING, amount DECIMAL(12,2))
OUTPUT orders TO CSV "orders.tsv" DELIMITER "\t" HEADER FALSE ENCODING "UTF-8"
```

Place CSV options after the file path. Each option can appear once and the options can appear in any order.

| Option | Default | Behavior |
| --- | --- | --- |
| `DELIMITER` | Comma | Accepts one Unicode character. Tab is written as `"\t"`. Quotes, BOM characters, and other control characters are reserved. Fields may contain quoted delimiters, doubled quotes, and embedded line breaks. |
| `HEADER` | `TRUE` | Header names must match the declared schema in order and case. With `FALSE`, input columns are assigned by position, including the first record, and an explicit schema is required. Each data record must match the schema width. Empty output contains just the header with `TRUE` and is a zero-byte file with `FALSE`. |
| `ENCODING` | `"UTF-8"` | Uses a Java charset name or alias, including `windows-1250`, `windows-1252`, and `ISO-8859-1`. Malformed input and unencodable output fail the pipeline. The selected charset handles any BOM it recognizes, and the reader discards an initial decoded U+FEFF. The writer emits a BOM only if the selected Java encoder emits one, as UTF-16 does for a nonempty file. |
| `NULL VALUES` | No textual markers | Available on CSV sources. An unquoted field that exactly matches a marker becomes NULL before inference or conversion. Matching is case-sensitive and includes any spaces. Quoting preserves the marker as text. |

Use distinct, nonblank markers that can be encoded as single unquoted fields with the selected delimiter and charset. Bare empty fields still become NULL, `""` stays an empty string, and whitespace-only text stays text. Rejected rows from source conversion retain the decoded marker spelling. Malformed files and encoding failures are fatal under all row error policies. A failed CSV output preserves the previous destination file through atomic publication.

The examples read semicolon-delimited UTF-8 data with localized amounts, then write headerless Windows-1250 TSV. Run the following from the repository root.

```powershell
.\etl.ps1 validate examples/csv-options.etl
.\etl.ps1 run examples/csv-options.etl --backend hop
.\etl.ps1 run examples/csv-options-roundtrip.etl --backend spark
Get-Content output/csv-options-roundtrip.csv -Encoding UTF8

.\etl.ps1 run examples/csv-options.etl --backend spark
.\etl.ps1 run examples/csv-options-roundtrip.etl --backend hop
Get-Content output/csv-options-roundtrip.csv -Encoding UTF8
```

Both runs produce four data rows. Row 1 contains `Żółć; "A"`, amount `1234.50`, and date `2026-04-30`. Row 2 has NULL for all three fields after the ID. Row 3 keeps the text `NULL`, and row 4 keeps an empty name. Use the native Hop export instructions to compile the first example and run `FlexibleCsv.hpl` with `etl-local`.

The final 12 December 2026 `mvn clean verify` with PostgreSQL 17.7 enabled passed all 86 tests. Standalone Hop produced the same Windows-1250 bytes as Spark and preserved the original output after a failed encoding.

## Reading flat JSON files

```text
SOURCE orders FROM JSON "orders.json"
    SCHEMA (id INTEGER, name STRING, amount DECIMAL(12,2))
    ON ERROR REJECT TO rejected MAX ERRORS 5 PERCENT
OUTPUT orders TO CSV "orders.csv"
OUTPUT rejected TO CSV "rejected.csv"
```

A JSON source reads a local UTF-8 file containing one top-level array of flat objects. It reads one record at a time. Use a quoted path or a `STRING` parameter as the complete path. Relative paths resolve from the DSL file.

`validate`, `explain`, and `compile` read the file when they need to infer the schema. With an explicit schema these commands check the declaration, and `run` checks the file and its values.

- Properties match by exact name and can appear in any order. Each missing property and JSON `null` becomes DSL NULL. An explicit schema ignores extra scalar properties. Strings preserve empty text, whitespace, and literal `"NULL"`.
- Native numbers are converted from their JSON spelling with exact precision. A native number can fill an integral column only when its value is a whole number in range. Native Booleans can fill BOOLEAN columns. Any scalar can fill STRING, subject to its length bound. Quoted values use the checked text conversions, including date and timestamp parsing and an optional `FORMAT`. Numeric `FORMAT` applies to quoted values.
- `SCHEMA INFER` considers all objects, orders columns lexicographically by property name, and accepts `OVERRIDE`. Native whole numbers infer INTEGER or LONG when they fit. Native numbers with fraction or exponent syntax infer DECIMAL when the common precision fits. ISO date and timestamp strings infer their temporal type, and other strings stay STRING. Mixed kinds, numbers beyond the supported decimal precision, and NULL-only properties infer STRING. Missing values and NULL do not affect inference. Use an explicit schema for `[]` or an array with no properties.
- Duplicate properties, nested objects or arrays, non-object records, malformed JSON, and invalid UTF-8 are fatal. FAIL is the default for conversion errors. SKIP and REJECT apply to conversion failures in flat records. A rejected record contains the declared fields as STRING plus the usual diagnostics. Native numbers retain their spelling, Booleans appear as `true` or `false`, and strings retain their decoded text. Each invalid record counts once toward error thresholds and QUALITY.

With SKIP or REJECT, set an absolute threshold with `MAX ERRORS 5` or a percentage threshold with `MAX ERRORS 5 PERCENT`. Exceeding the threshold fails the run. `QUALITY` reports accepted, invalid, skipped, and rejected counts. A structural error or threshold failure preserves existing dependent CSV and PostgreSQL destinations.

Run the inferred and rejection examples on both backends.

```powershell
foreach ($backend in @('hop', 'spark')) {
    .\etl.ps1 run examples/json-orders.etl --backend $backend
    .\etl.ps1 run examples/json-reject.etl --backend $backend
    Get-Content output/json-orders.csv, output/json-rejected.csv, output/json-quality.csv -Encoding UTF8
}
```

`json-orders.csv` contains IDs `101` through `104`, with a NULL amount on `102` and an empty name on `103`. The rejection example accepts three records and rejects `102` because `Żaneta` exceeds `STRING(5)`. The quality report shows four total records and one rejection.

To run outside the CLI, compile `examples/json-orders.etl` with `--backend hop` and open `JsonOrders.hpl` with the `etl-local` configuration. The export includes Gson in its `csv-runtime` folder. Use that folder in the native Hop setup below. A matching Gson jar already on the Hop classpath can serve as the runtime dependency.

The final `mvn clean verify` on 12 December 2026 passed all 96 tests with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 enabled. Standalone Hop 2.20.0 matched Spark's output and preserved the existing CSV after a structural failure.

## Reading multiple CSV or JSON files

Use `*` in the file name to select several files, or use `DIRECTORY` to read every file of the connector's format in one folder. Both forms accept a `STRING` pipeline parameter. Paths are relative to the `.etl` file unless they are absolute.

~~~text
PARAM input_pattern STRING DEFAULT "sales/sales-2026-*.csv"
SOURCE sales FROM CSV $input_pattern SCHEMA INFER
SOURCE orders FROM JSON DIRECTORY "orders" SCHEMA (id INTEGER, amount DECIMAL(12,2))
SOURCE archive FROM JSON "archive/orders-*.json" SCHEMA INFER
~~~

- Discovery is non-recursive and visits regular files in lexicographic file-name order. The format extension check is case-insensitive. Literal characters in a wildcard pattern are case-sensitive, and `*` matches zero or more characters in the file name. Recursive `**`, wildcards in directory names, character classes, braces, question marks, and remote locations are unsupported. Use a DSL `SORT` when result order matters.
- Discovery ignores symbolic links and subdirectories. Use the actual directory path in place of a symlink to the selected directory. Multiple hard links to the same file within one selection are read once. An inaccessible matched regular file, inaccessible directory, empty directory, or pattern with no regular matches fails with the selection in the diagnostic.
- Every CSV file uses the source's delimiter, encoding, and NULL markers. With headers enabled, each file consumes its own header and requires the same column names, case, and order. With `HEADER FALSE`, widths must match an explicit schema. Header-only CSVs and empty headerless files contribute zero rows. A header-enabled CSV requires a header even when it has no data.
- Every JSON file is a UTF-8 array of flat objects. Inferred schemas combine property names in alphabetical order, and explicit schemas select fields by name. Missing properties produce NULL. Each `[]` contributes zero rows. If no file has any fields to infer, declare an explicit schema. Duplicate properties within one object, malformed documents, and nested values are fatal.
- `SCHEMA INFER` scans all selected files with the existing lossless inference rules. Numeric ranges and decimal precision reflect the whole selection. `SCHEMA INFER OVERRIDE (...)` sets types for named columns. Where inference cannot represent mixed values as one scalar type without loss, it retains their text. The existing checked conversions apply to explicit and overridden types.
- `ON ERROR FAIL` is the default. `SKIP` and `REJECT` apply to recoverable conversion errors, and `MAX ERRORS` and `QUALITY` count records across the complete source. Conversion diagnostics include the input file and its record number. Rejected rows keep their existing metadata columns and original decoded values. Header, width, structure, decoding, and file-access errors are fatal.

One CLI invocation uses the same discovered file list for inference and extraction. For explicit schemas, use `validate --check-destinations` to check discovery and output paths. A later invocation discovers the folder again. A standalone Hop export records the absolute paths selected at compilation and uses those paths on each run. Recompile to include newly added files. A removed selected file fails execution, and a modified selected file is read using the compiled schema. Keep input files stable during a run. File outputs that match an input pattern or directory selection are rejected, including paths that do not exist yet. An upstream failure or exceeded error threshold preserves dependent destination contents.

To try [the multiple-file example](examples/multiple-files.etl), prepare two CSV parts and three JSON parts using the existing example datasets.

~~~powershell
New-Item -ItemType Directory -Force output/multi-input/csv, output/multi-input/json
$orders = Get-Content datasets/orders.csv
$orders[0,1,2] | Set-Content -Encoding utf8 output/multi-input/csv/01.csv
$orders[0,3,4,5] | Set-Content -Encoding utf8 output/multi-input/csv/02.csv
Copy-Item datasets/json-orders.json output/multi-input/json/01.json
Set-Content -Encoding utf8 output/multi-input/json/02.json '[{"id":105,"name":"Maya","amount":3.10,"paid":true}]'
Set-Content -Encoding utf8 output/multi-input/json/03.json '[]'

.\etl.ps1 validate examples/multiple-files.etl --check-destinations
.\etl.ps1 run examples/multiple-files.etl --backend hop
.\etl.ps1 run examples/multiple-files.etl --backend spark
Get-Content output/multi-sales.csv
Get-Content -Raw output/multi-orders.json
.\etl.ps1 compile examples/multiple-files.etl --backend hop --artifacts output/hop-files
~~~

Both backends write five sorted records to each output, with order IDs `101` through `105`. In the JSON output, ID `102` has a NULL amount, ID `103` has an empty name, ID `104` has a three-space name, and ID `105` has amount `3.10`. For standalone Hop 2.20.0, use `MultipleFiles.hpl` and the `etl-local` run configuration. Supply the exported `csv-runtime/*` jars and `-DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y` as described under native execution.

On 13 December 2026, `mvn clean verify` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 passed all 113 tests. This includes 35 compiler tests, two backend smoke tests, and 76 integration tests, with zero failures, errors, or skips. Standalone Hop 2.20.0 read both formats from the exported file list and preserved both existing outputs when the second selected JSON file contained a nested value. See [the Milestone 6 completion record](PROGRESS.md#milestone-6-completion).

## Writing flat JSON files

```text
OUTPUT orders TO JSON "orders.json"
OUTPUT filtered TO JSON $output_file
```

Use a quoted path or a `STRING` parameter for the entire destination path. Relative paths resolve from the DSL file. Each destination is a UTF-8 file containing one array of flat objects. Properties follow the compiled schema order. Every schema column appears in each object, and an empty result writes `[]`.

| DSL value | JSON representation |
| --- | --- |
| INTEGER, LONG | Whole number |
| DECIMAL | Exact number, preserving the declared scale |
| BOOLEAN | `true` or `false` |
| STRING | Escaped JSON string with Unicode text preserved |
| DATE | String in `YYYY-MM-DD` form |
| TIMESTAMP | Local timestamp string with six fractional digits |
| NULL | `null` |

Empty strings, whitespace-only strings, and the text `"NULL"` remain distinct. A compatible explicit schema restores the DSL types on readback. Use `SORT` or `SORT` followed by `LIMIT` for deterministic array row order. Accepted and rejected datasets, `QUALITY` results, and `PROFILE` results can all use JSON destinations.

Both backends stream rows through the same Gson writer. Spark hands rows to the writer one partition at a time. The writer stages each destination in its own directory and publishes the completed array with an atomic rename. The filesystem must support atomic replacement. Upstream or write failures preserve the previous dependent file, and each destination publishes independently. Abrupt process termination can leave a temporary file.

Run the writer and explicit-schema round trip from the repository root.

```powershell
foreach ($backend in @('hop', 'spark')) {
    .\etl.ps1 run examples/write-json.etl --backend $backend
    .\etl.ps1 run examples/roundtrip-json.etl --backend $backend
    Get-Content output/written-orders.json, output/json-roundtrip.csv -Encoding UTF8
}
```

Both outputs contain orders `101` through `105` in order. The JSON file puts `order_id`, `customer_id`, and `amount` in that property order and writes amounts such as `200.00` as numbers. To test standalone Hop, compile `examples/write-json.etl` with `--backend hop` and use `WriteJsonOrders.hpl`, the exported `csv-runtime` jars including Gson, and the `etl-local` configuration.

On 13 December 2026, `mvn clean verify` passed all 102 tests with `ETL_VERIFY_PG=1` and PostgreSQL 17.7. Standalone Hop preserved the existing JSON after an upstream conversion failure and replaced it with `[]` after a successful empty run.

## Inferring a source schema

`SCHEMA INFER` derives a schema from a CSV, JSON, or PostgreSQL source. Add `OVERRIDE` to declare the types of particular columns. Use the existing `SCHEMA (...)` form to control every column.

```text
SOURCE sales FROM CSV "../datasets/inferred-sales.csv"
SCHEMA INFER OVERRIDE (posted DATE FORMAT "dd/MM/yyyy")
```

CSV inference scans the entire file using the configured delimiter and encoding and keeps a running summary for each column. It requires a header. It recognizes booleans, ISO dates and timestamps, whole numbers, and exact decimals. Unquoted empty fields and configured unquoted NULL markers do not affect inference. A quoted empty string is text and makes its column `STRING`, even when the other values look numeric. A column that is all NULL, has mixed kinds or significant leading zeros, or exceeds decimal capacity becomes `STRING`. The sample keeps `00101` as text, infers `LONG` for `units` and `DECIMAL(9,4)` for `amount`, and uses the override to parse `posted`. Use column names that follow the DSL's identifier rules. Overrides are checked against actual values when the pipeline runs, using the same conversion rules as an explicit schema. Keep the CSV unchanged between inference and execution.

PostgreSQL inference reads column metadata and keeps the database column order. It needs a live connection for `validate`, `explain`, `compile`, and `run`. For an unbounded `numeric` column, supply an override such as `SCHEMA INFER OVERRIDE (total DECIMAL(20,4))` to set the required precision and scale. The override must be compatible with the SQL column type. For unsupported types, declare the supported columns explicitly or expose converted values through a view. For custom date or number formats stored as PostgreSQL text, apply `FORMAT` in a projection cast. [PostgreSQL column metadata](https://www.postgresql.org/docs/17/infoschema-columns.html)

```powershell
.\etl.ps1 explain examples/schema-inference.etl
.\etl.ps1 run examples/schema-inference.etl --backend hop
Copy-Item output/inferred-sales.csv output/inferred-sales-hop.csv
.\etl.ps1 run examples/schema-inference.etl --backend spark
python integration-tests/compare_csv.py output/inferred-sales-hop.csv output/inferred-sales.csv
```

## Mapping PostgreSQL outputs

By default, each output column is matched to the PostgreSQL column with the same exact name, regardless of table column order. Add `MAP` to select and rename the columns to insert. Each pair is written as `source TO target`. Use a `SELECT` projection for CSV outputs.

```text
OUTPUT sales TO POSTGRESQL "invoice_archive"
MAP (invoice_code TO reference, posted TO posted_at, amount TO total, units TO units_as_decimal)
```

The CLI checks table insertability, column names, omitted required columns, and compatible types before either backend runs. An omitted column must be nullable or populated by a default, identity, or generated expression. Always-generated identity and generated expression columns must be omitted. Safe type widening is automatic, such as `INTEGER` to `bigint` or `DATE` to a local midnight timestamp. Use a projection with an explicit `CAST` for other conversions, such as parsing text into a number. The backends check actual values for `NOT NULL`, `smallint` range, text length, and numeric or timestamp precision. PostgreSQL enforces its remaining constraints. [PostgreSQL table metadata](https://www.postgresql.org/docs/17/infoschema-tables.html)

To try `examples/postgres-mapping.etl`, start PostgreSQL and load the environment variables above. On the Compose development database, this command creates the sample table.

```powershell
@'
CREATE TABLE IF NOT EXISTS public.invoice_archive (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reference varchar(8) NOT NULL,
    posted_at timestamp without time zone NOT NULL,
    total numeric(18,4) NOT NULL,
    units_as_decimal numeric(21,2) NOT NULL,
    status text NOT NULL DEFAULT 'new'
);
'@ | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE

.\etl.ps1 validate examples/postgres-mapping.etl --check-destinations
.\etl.ps1 run examples/postgres-mapping.etl --backend hop
.\etl.ps1 run examples/postgres-mapping.etl --backend spark
```

The validation command checks the mapping against the live database without inserting rows. Each successful run appends two rows. The invoice references retain their leading zeros, the dates become midnight timestamps, and PostgreSQL supplies `id` and `status`.

## PostgreSQL loading modes

```text
OUTPUT customers TO POSTGRESQL "customers_history" MODE APPEND
OUTPUT customers TO POSTGRESQL "current_customers" MODE OVERWRITE
    MAP (customer_id TO id, customer_name TO name)
OUTPUT sales TO POSTGRESQL "sales" MODE UPSERT KEY (customer_id, product_id)
```

`MODE` applies to PostgreSQL outputs and can appear before or after `MAP`. APPEND is the default and inserts the incoming rows. OVERWRITE replaces the destination rows with the incoming rows. An empty APPEND inserts zero rows. An empty OVERWRITE clears the table. All modes use the existing table and mapping, preserving the schema, indexes, constraints, permissions, defaults, and generated columns. OVERWRITE uses PostgreSQL DELETE and INSERT, with their ordinary triggers and foreign-key actions. It continues the existing identity sequences.

Each destination uses one READ COMMITTED JDBC transaction. Rows first go to a session-local temporary table. After the input succeeds, the writer locks the target, rechecks its mapped columns, and moves the staged rows into the target. For OVERWRITE the deletion and insertion happen in that same transaction. Constraint errors during insertion or commit cause rollback. The writer also rolls back if triggers suppress inserts or leave rows behind after an overwrite. Row security that would filter the target causes OVERWRITE to fail. The temporary table is dropped at commit or discarded on rollback or connection close. The loading role needs permission to create temporary tables and insert into the destination. OVERWRITE also needs SELECT and DELETE on the destination.

Spark processes the rows in DataFrames and streams output partitions through the driver to the same writer used by Hop. Each destination uses one write connection.

Concurrent DSL loads for the same table serialize the final transaction through a transaction-scoped PostgreSQL advisory lock. The overwrite table lock also prevents concurrent writes while replacement is in progress. For two successful overwrites the last one to commit determines the contents. An already committed destination stays committed if a later destination fails. This applies when a pipeline mixes CSV and PostgreSQL destinations, and publication order can differ between backends.

The CLI and standalone Hop stage CSV results in the destination directory and publish them with an atomic rename. A successful empty result writes a header when enabled. A failed stage leaves the previous CSV in place. The filesystem must support atomic replacement. Normal failures clean up the temporary files. Abrupt process termination can leave a temporary CSV file. PostgreSQL sequence values used by a failed insert can leave gaps, and a connection loss during COMMIT can leave the client unable to confirm which transaction outcome occurred.

### Verify append, overwrite, and rollback

Start the Compose database and load the connection variables from the build and run section. Create a dedicated demonstration table and seed it with one row.

```powershell
@'
CREATE TABLE public.load_demo (
    load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id bigint NOT NULL, customer_id integer NOT NULL,
    amount numeric(12,2) NOT NULL CHECK (amount >= 0),
    origin text NOT NULL DEFAULT 'demo'
);
INSERT INTO public.load_demo (order_id, customer_id, amount) VALUES (900, 1, 25);
'@ | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE

foreach ($backend in 'hop', 'spark') {
    foreach ($example in 'load-append', 'load-overwrite', 'load-rollback') {
        .\etl.ps1 run "examples/$example.etl" --backend $backend
        "$backend $example exit $LASTEXITCODE"
        docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'SELECT order_id, amount, origin FROM public.load_demo ORDER BY order_id'
    }
}
```

The first APPEND adds IDs `101`, `102`, `103`, and `105` alongside the seed `900`. Later APPEND runs add those four rows again. OVERWRITE exits with code `0` and leaves only `103` and `105`. The rollback example attempts to insert a negative amount, exits with code `1`, and leaves the same two rows in place. To test standalone Hop with the same destination, compile the three examples and run the exported pipelines in the same order with the runtime jars and connection variables described below.

The Batch 1 `mvn verify` run with PostgreSQL 17.7 enabled passed all 69 tests. Standalone Hop 2.20.0 also verified append, overwrite, rollback, and header-only CSV publication for a successful empty result.

### UPSERT with business keys

`MODE UPSERT KEY (column, ...)` inserts new rows and updates mapped non-key columns on a match. Keys use the destination names after `MAP`. Omitted destination fields keep their values on a match and receive database defaults on insert. Destination rows without a match stay in place. Empty input makes no changes. With only key columns mapped, an existing key is left alone and a new key is inserted. Any other required columns need a database default.

The keys must match the complete key column set of an immediate primary key or a non-partial, non-expression unique B-tree index with default operator classes and column collations. Key order and INCLUDE columns do not affect matching. The live destination check rejects unsupported configurations, including deferrable indexes inferred for the same key set.

UPSERT uses the same per-destination transaction, advisory lock, rollback, and temporary table cleanup as the other modes. The temporary columns use the destination types and collations so duplicate checks agree with PostgreSQL, including padded CHAR keys. NULL keys and duplicate incoming key tuples fail the entire load before publication. PostgreSQL enforces all constraints on the final `INSERT ... ON CONFLICT` statement and at commit. A successful rerun with identical input keeps one row per key. PostgreSQL can still fire update triggers or advance identity sequences during such a rerun. The loading role needs SELECT for mapped columns and UPDATE for mapped non-key columns, in addition to the temporary table and INSERT privileges.

Start PostgreSQL and load the connection variables from the build and run section. Set up a dedicated demonstration table with a matching row and a row absent from the source.

```powershell
@'
CREATE TABLE public.upsert_demo (
    order_id bigint PRIMARY KEY,
    buyer_id integer NOT NULL,
    amount numeric(12,2) NOT NULL,
    note text NOT NULL DEFAULT 'new'
);
INSERT INTO public.upsert_demo VALUES (101, 9, 1, 'keep'), (900, 1, 25, 'untouched');
'@ | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE

.\etl.ps1 validate examples/upsert-orders.etl --check-destinations
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/upsert-orders.etl --backend $backend
}
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'SELECT * FROM public.upsert_demo ORDER BY order_id'
```

The result contains IDs `101` through `105` and `900`, once each. Row `101` has buyer `1`, amount `200.00`, and note `keep`. IDs `102` through `105` have note `new`. Row `900` still has amount `25.00` and note `untouched`. To verify standalone Hop, compile `examples/upsert-orders.etl` and run `UpsertOrders.hpl` with the exported runtime jars and `etl-local` configuration.

The final 11 December 2026 `mvn clean verify` with PostgreSQL 17.7 enabled passed all 73 tests. Standalone Hop verified that repeated UPSERTs kept one row per key and a CHECK violation rolled back the load.

### Destination creation and validation

```text
OUTPUT customers TO POSTGRESQL "customers" MODE APPEND CREATE IF NOT EXISTS
OUTPUT sales TO POSTGRESQL "sales" MODE UPSERT KEY (customer_id, product_id)
    MAP (customer TO customer_id, product TO product_id, amount TO total)
    CREATE IF NOT EXISTS
```

End a PostgreSQL output with `CREATE IF NOT EXISTS` to opt in. It works with APPEND, OVERWRITE, and UPSERT. The existing PostgreSQL schema must exist. The table definition uses the output names after `MAP`, or the dataset names for automatic mapping. Columns are nullable by default. A new UPSERT table gets a primary key on its declared keys, which PostgreSQL makes non-NULL.

| DSL type | PostgreSQL type |
| --- | --- |
| INTEGER, LONG | integer, bigint |
| STRING, STRING(n) | text, character varying(n) |
| DECIMAL(p,s), DECIMAL | numeric(p,s), numeric(28,8) |
| BOOLEAN, DATE | boolean, date |
| TIMESTAMP | timestamp(6) without time zone |

`validate --check-destinations` inspects existing schemas and checks proposed definitions for missing tables without issuing DDL or writing rows. On an existing table it checks mapped types, required NOT NULL columns, defaults, and generated and identity columns. Generated expression columns and GENERATED ALWAYS identity columns must be omitted. GENERATED BY DEFAULT identity columns accept explicit values. UPSERT still requires a supported full unique index. PostgreSQL enforces constraints that depend on data or expressions, including primary keys, unique, CHECK, and foreign keys. A destination violation remains fatal under SKIP and REJECT, and diagnostics include the SQLSTATE and the constraint or column when PostgreSQL supplies it.

The loader stages the result before acquiring the destination lock. Creation and loading then commit together, including creation for a successful empty input. A failed insert rolls back a table created by the same transaction. An upstream conversion, validation, or threshold failure prevents creation. Existing relations are checked as they stand. If another DSL load creates the table while rows are being staged, the second loader rechecks the mapping under the same lock. An incompatible concurrent definition fails safely. PostgreSQL can reject a concurrent DDL change made outside the DSL.

The loading role needs USAGE on the destination schema and CREATE there for a missing table, plus TEMP on the database. Existing tables require the privileges for the selected loading mode. The DSL derives column types and an optional UPSERT primary key. Database defaults, generated columns, foreign keys, and other constraints can be configured on existing tables using PostgreSQL.

Start PostgreSQL and load the connection variables from the build and run section. The following example uses a previously absent `public.created_orders` in the development database.

```powershell
.\etl.ps1 validate examples/create-orders.etl --check-destinations
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c "SELECT to_regclass('public.created_orders')"
.\etl.ps1 run examples/create-orders.etl --backend hop
.\etl.ps1 run examples/create-orders.etl --backend spark
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c '\d public.created_orders'
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'SELECT * FROM public.created_orders ORDER BY order_id'
```

The read-only check leaves `to_regclass` NULL. After both runs, the table has integer `order_id` and `buyer_id`, numeric(12,2) `amount`, and a primary key on `order_id`. IDs `101` through `105` appear once each. For standalone Hop, compile `examples/create-orders.etl` and run `CreateOrders.hpl` with the exported runtime jars and `etl-local` configuration.

The final 12 December 2026 `mvn clean verify` with PostgreSQL 17.7 enabled passed all 78 tests. Standalone Hop verified that validation leaves the table absent, a successful load creates the expected table, and a failed INSERT rolls back creation.

### PostgreSQL batch size

```text
OUTPUT customers TO POSTGRESQL "customers" MODE APPEND BATCH SIZE 1000
OUTPUT sales TO POSTGRESQL "sales_report" MODE UPSERT KEY (order_id)
    CREATE IF NOT EXISTS BATCH SIZE 500
```

Put `BATCH SIZE` at the end of the PostgreSQL output, after any `CREATE IF NOT EXISTS`. It accepts an integer from **1 to 10,000** and defaults to **512 rows**. It works with APPEND, OVERWRITE, and UPSERT and is rejected for CSV outputs. Use `explain` to see the effective size.

The shared loader submits that many rows per JDBC batch to a connection-local temporary table, then flushes any remaining rows. A successful empty load submits no JDBC batches and follows the selected mode's empty-input behavior. The final destination write, including any table creation, commits once per destination after the full input is staged. A failure rolls back the destination transaction, including earlier staging batches. Hop, Spark, and standalone Hop use the same setting. Batch size limits the pending JDBC rows. Wider rows can use more memory at the same size, and the temporary table still holds the complete input before publication.

With PostgreSQL running and the connection variables loaded, use the example in a development database where `public.batched_orders` is absent or already matches the example.

```powershell
.\etl.ps1 explain examples/batch-orders.etl
.\etl.ps1 validate examples/batch-orders.etl --check-destinations
.\etl.ps1 run examples/batch-orders.etl --backend hop
.\etl.ps1 run examples/batch-orders.etl --backend spark
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'SELECT order_id, buyer_id, amount FROM public.batched_orders ORDER BY order_id'
```

The plan shows `BATCH SIZE 2`. Each execution stages the five orders in groups of two, two, and one. The query returns five rows, with order IDs `101` through `105` appearing once each after both runs. To verify standalone Hop, compile `examples/batch-orders.etl` with `--backend hop` and run `BatchOrders.hpl` using the export instructions below.

The final 12 December 2026 `mvn clean verify` with PostgreSQL 17.7 enabled passed all 81 tests. Standalone Hop verified the JDBC batch sizes and the rollback of a failed overwrite.

## Native Hop artifacts

`compile --backend hop` writes the `.hpl` and its JSON metadata under `output/hop`. Use `--artifacts <directory>` to choose another folder. The CLI's `run` command builds the native pipeline with private in-memory Hop metadata. In Hop 2.20.0, use the export directory as the project home or point your project's metadata base folder to its `metadata` subdirectory. Open the `.hpl` and select the `etl-local` run configuration. For PostgreSQL pipelines, launch Hop with the five environment variables above. Connection metadata holds variable references. The artifact records the resolved source schema, output mappings, loading modes, and batch sizes. Standalone execution checks the live destination and publishes staged outputs after the local pipeline finishes successfully. The artifact records absolute CSV paths from the machine that compiled it. On a Turkish-locale JVM, use `-Duser.language=en -Duser.country=US` in Hop's JVM options to work around a reflective field-name issue. The DSL launcher sets these options for the Hop backend. [Apache Hop project metadata](https://hop.apache.org/manual/latest/projects/metadata.html)

For standalone Hop, add `-DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y` to `HOP_OPTIONS` before starting Hop. Copy the runtime jars from the export's `csv-runtime` directory into Hop's Java Class and expression library folder at `plugins/transforms/janino/lib`. PostgreSQL exports include the JDBC driver for the staging sink. Hop 2.20.0 supplies the Commons CSV dependency. The DSL CLI supplies the property and runtime when running Hop from this project. [Apache Hop configuration](https://hop.apache.org/manual/latest/installation-configuration.html)

On Windows, you can also run the export directly with the runtime jars on the classpath. Set `$hopClient` to the directory containing Hop's `lib` and `plugins` folders and use the same PostgreSQL connection variables as the CLI.

```powershell
.\etl.ps1 compile examples/load-overwrite.etl --backend hop
$export = (Resolve-Path output/hop).Path
$hopClient = 'C:/path/to/hop'
$runtime = "$hopClient/lib/core/*;$hopClient/lib/swt/win64/*;$export/csv-runtime/*"
java '-Duser.language=en' '-Duser.country=US' '-DHOP_EMPTY_STRING_DIFFERS_FROM_NULL=Y' "-DHOP_PLUGIN_BASE_FOLDERS=$hopClient/plugins" -cp $runtime org.apache.hop.run.HopRun --in-memory --project-locations "loading=$export" --project loading --file "$export/LoadOverwrite.hpl" --runconfig etl-local
```

## Dates, timestamps, and exact values

`examples/business-types.etl` reads a business date, a booking timestamp, a bounded customer name, and a four-place amount.

```text
SCHEMA (transaction_id LONG, customer STRING(8), business_date DATE, booked_at TIMESTAMP, amount DECIMAL(20,4))
TRANSFORM eligible AS FILTER transactions WHERE business_date >= DATE "2024-02-29"
    AND booked_at >= TIMESTAMP "2024-02-29T00:00:00"
```

```powershell
.\etl.ps1 explain examples/business-types.etl
.\etl.ps1 run examples/business-types.etl --backend hop
Copy-Item output/business-types.csv output/business-types-hop.csv
Copy-Item output/business-totals.csv output/business-totals-hop.csv
.\etl.ps1 run examples/business-types.etl --backend spark
python integration-tests/compare_csv.py output/business-types-hop.csv output/business-types.csv
python integration-tests/compare_csv.py output/business-totals-hop.csv output/business-totals.csv
```

| Declaration | Rules |
| --- | --- |
| `DATE` | `YYYY-MM-DD` on the proleptic Gregorian calendar, years 0001 through 9999. |
| `TIMESTAMP` | Local wall-clock time in the same year range. Input accepts `YYYY-MM-DDTHH:mm:ss[.ffffff]` with either a `T` or a space separator. Offsets and more than six fractional digits are errors. CSV output uses `T` and six fractional digits. |
| `STRING(n)` | At most `n` Unicode code points, including spaces. Longer values fail. Bare `STRING` is unbounded by the DSL. |
| `DECIMAL(p,s)` | Up to `p` total digits with `s` fractional digits. Precision is 1–38, and scale is 0–`p`. Bare `DECIMAL` still declares `DECIMAL(28,8)`. |

Use typed literals or casts such as `CAST(raw_date AS DATE)`, `CAST(raw_time AS TIMESTAMP)`, and `CAST(amount AS DECIMAL(18,4))`. Decimal literals keep their written precision and scale. For a whole-number constant outside the `LONG` range, use a quoted value with an explicit decimal cast, such as `CAST("99999999999999999999" AS DECIMAL(20,0))`. Reads and decimal casts reject overflow and changes that would discard nonzero fractional digits. Extra trailing zeroes are accepted.

Addition and subtraction keep the larger operand scale and allow one carry digit. Multiplication adds operand scales. These operations cap result precision at 38 while preserving scale. Exact multiplication with a required scale above 38 is a compilation error. `SUM` uses precision 38 and keeps the argument scale. Division and `AVG` use precision 38 and round half up once to the larger of eight or the relevant operand scales. Arithmetic and aggregation report overflow if the result exceeds the available integral digits.

## Converting data

The compiler widens compatible types in expressions and join keys. Safe widening includes `INTEGER` to `LONG`, numeric values to a decimal with sufficient integral digits and scale, and `DATE` to local midnight as a `TIMESTAMP`. String join keys may widen to a larger length or unbounded `STRING`. A join keeps the original output column types. A join whose keys have no lossless common type requires an explicit cast in a projection. Numeric comparisons that need more than 38 digits in a shared type still compare the original numbers exactly.

Use `CAST` for text parsing and narrowing. A plain cast checks the target range and fails if it would discard a decimal fraction or a timestamp's time of day. To intentionally drop that precision, use `CAST(amount AS LONG TRUNCATE)` or `CAST(booked_at AS DATE TRUNCATE)`. Numeric truncation is toward zero and still checks the target range. This is a migration change for earlier casts that truncated fractional values automatically. Nulls remain null.

An explicit cast in a predicate is checked for each row that reaches that filter. Use an earlier `FILTER` stage to exclude rows before parsing their values. An `AND` or `OR` with an explicit cast in either operand evaluates both operands.

Apply `FORMAT` to a CSV schema field or inside a cast between text and a typed value.

```text
SCHEMA (posted DATE FORMAT "d/M/yyyy", amount DECIMAL(18,2) FORMAT "de-DE", total_text STRING)

CAST(total_text AS DECIMAL(18,2) FORMAT "en-US")
CAST(amount AS STRING FORMAT "de-DE")
CAST(posted AS STRING FORMAT "MM/dd/yyyy")
```

- Date patterns use `yyyy` or `uuuu`, `M` or `MM`, and `d` or `dd`. Timestamp patterns also require hour, minute, and second using `H`, `m`, and `s` or their doubled forms. Use one to six `S` characters for fractional seconds. Separate variable-width fields, and use single quotes inside the pattern for literal words. Dates are checked against the calendar. Timestamp formatting fails if the pattern would discard nonzero fractional digits.
- Numeric formats use Java locale tags such as `de-DE`, `en-US`, and `fr-FR` for the decimal and grouping separators. Use ASCII digits and signs. Grouping, when present, must use complete groups of three digits. Locale-formatted numbers use plain notation. Format-free decimal text also accepts exponents.
- CSV columns with `FORMAT` are parsed into typed values. CSV outputs use canonical representations unless a projection casts the value to formatted `STRING`. For PostgreSQL text columns, apply `FORMAT` in a cast. Reads and casts without `FORMAT` use the default ISO date/time and decimal syntax.

```powershell
.\etl.ps1 explain examples/localized-conversions.etl
.\etl.ps1 run examples/localized-conversions.etl --backend hop
Copy-Item output/localized-invoices.csv output/localized-invoices-hop.csv
.\etl.ps1 run examples/localized-conversions.etl --backend spark
python integration-tests/compare_csv.py output/localized-invoices-hop.csv output/localized-invoices.csv

.\etl.ps1 run examples/invalid-conversion.etl --backend hop
```

The successful pipeline produces three invoice rows. The last command exits with code 1 and identifies the failing cast and its source position. Strict date parsing follows the JDK's calendar resolver. [Java 21 date/time formatting](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/time/format/DateTimeFormatter.html)

## NULL, text, and conditional expressions

Use these expressions in a `SELECT` or `MAP` calculated column or in a `FILTER` predicate.

```text
TRANSFORM details AS SELECT transactions COLUMNS transaction_id,
    customer IS NULL AS missing_customer,
    COALESCE(UPPER(TRIM(customer)), "UNKNOWN") AS customer_label,
    REPLACE(customer, "é", "e") AS customer_slug,
    CASE
        WHEN amount IS NULL THEN "missing"
        WHEN amount >= 1000 THEN "large"
        ELSE "standard"
    END AS category
TRANSFORM selected AS FILTER details WHERE customer_label IS NOT NULL AND category <> "missing"
```

| Expression | Behavior |
| --- | --- |
| `value IS NULL`, `value IS NOT NULL` | Return true or false. Comparisons such as `value = NULL` yield unknown under three-valued logic. |
| `COALESCE(first, second, ...)` | Takes at least two arguments. Evaluates left to right and returns the first non-null value. If all arguments are null, the result is null. |
| `TRIM(text)` | Removes Unicode whitespace from both ends of a string and preserves its declared length bound. |
| `UPPER(text)`, `LOWER(text)` | Apply Unicode case conversion using the root locale. Results use unbounded `STRING` because some characters expand during case conversion. |
| `REPLACE(text, search, replacement)` | Replaces every literal, case-sensitive occurrence of `search` and returns unbounded `STRING`. Use `""` as the replacement to delete matches. An empty search string leaves the text unchanged. |
| `CASE WHEN condition THEN value … [ELSE value] END` | Checks Boolean conditions in order. The first true condition selects its result. False and null conditions are skipped. A missing `ELSE` yields null when no condition matches. Expressions can be nested. |

String functions accept string arguments, including bounded strings, and propagate NULL. String results that become empty remain empty strings. `CASE` and `COALESCE` use the lossless common type of their results, ignoring untyped NULL during type selection. For example, an `INTEGER` result can widen to `LONG`, and a `DATE` can widen to a midnight `TIMESTAMP`. If no common type can hold every result exactly, use an explicit `CAST`. An all-untyped null result takes its type from context or uses `STRING` when projected. Unchosen `CASE` results and later `COALESCE` arguments are skipped.

Run the example on both backends. It uses the existing transaction fixture and needs no PostgreSQL connection.

```powershell
.\etl.ps1 validate examples/data-manipulation.etl
.\etl.ps1 explain examples/data-manipulation.etl
.\etl.ps1 run examples/data-manipulation.etl --backend hop
Copy-Item output/data-manipulation.csv output/data-manipulation-hop.csv
Copy-Item output/data-manipulation-selected.csv output/data-manipulation-selected-hop.csv
.\etl.ps1 run examples/data-manipulation.etl --backend spark
python integration-tests/compare_csv.py output/data-manipulation-hop.csv output/data-manipulation.csv
python integration-tests/compare_csv.py output/data-manipulation-selected-hop.csv output/data-manipulation-selected.csv
Import-Csv output/data-manipulation.csv | Sort-Object transaction_id | Format-Table
Import-Csv output/data-manipulation-selected.csv | Sort-Object transaction_id | Format-Table
.\etl.ps1 compile examples/data-manipulation.etl --backend hop
```

- **TRN-04** Transaction `105` has `missing_customer=true` and `customer_label=UNKNOWN`. Its `known_amount` is null.
- **TRN-05** Transaction `101` has `customer_label=CAFÉ😊`, `customer_key=café😊`, and `customer_slug=Cafe😊`.
- **TRN-06** Transactions `101` and `103` are `large`. Transactions `102` and `104` are `standard`. Transaction `105` is `missing` and is excluded from the selected output. The comparison should report five rows in the first file and four in the second.

`examples/guarded-conversions.etl` shows how branches can choose a safe conversion. For invoice `101`, `CASE` reads `1,250` with the US format and skips the plain integer cast. For invoice `103`, the result is zero units and a zero amount.

```powershell
.\etl.ps1 run examples/guarded-conversions.etl --backend hop
Copy-Item output/guarded-conversions.csv output/guarded-conversions-hop.csv
.\etl.ps1 run examples/guarded-conversions.etl --backend spark
python integration-tests/compare_csv.py output/guarded-conversions-hop.csv output/guarded-conversions.csv
```

## CSV representation of NULL and empty strings

The DSL treats `""` as a valid string and `NULL` as a missing or unknown value. For example, `COALESCE("", "UNKNOWN")` returns `""`, and `TRIM("   ")` returns `""`. To make an empty string NULL explicitly, use `CASE WHEN value = "" THEN NULL ELSE value END`.

The CSV connector uses the following quoting convention. CSV has no universal encoding for NULL. [RFC 4180](https://www.rfc-editor.org/rfc/rfc4180)

```csv
id,value
1,
2,""
3,"   "
4,NULL
```

Row 1 has a NULL value. Row 2 contains an empty string. Row 3 contains three spaces, and row 4 contains the text `NULL` by default. A source with `NULL VALUES ("NULL")` reads row 4 as NULL and preserves `"NULL"` as text. Both backends write NULL as an unquoted blank and an empty string as `""`. A blank record in a single-column file represents one NULL row. A quoted empty string is invalid in an explicitly numeric or temporal CSV column. Use a bare blank for missing values, or read the column as `STRING` and clean it before casting. Reader or spreadsheet settings that discard blank records or rewrite quotes can erase the distinction. Previously exported bare blanks still read as NULL. PostgreSQL uses its native NULL and empty text values.

The example shows the distinction in filtering, joins, grouping, and counting.

```powershell
.\etl.ps1 run examples/null-and-empty.etl --backend hop
Copy-Item output/null-and-empty.csv output/null-and-empty-hop.csv
.\etl.ps1 run examples/null-and-empty.etl --backend spark
python integration-tests/compare_csv.py output/null-and-empty-hop.csv output/null-and-empty.csv
Get-Content output/null-and-empty-counts.csv
Get-Content output/null-and-empty-joins.csv
```

The counts file has separate groups for NULL and empty text. The NULL group has `non_null=0` and `all_rows=2`, and the empty text group has both counts equal to `2`. The join pairs IDs `2` and `7`, producing four matches.

The full `mvn clean verify` run on 10 December 2026 passed all 36 tests with `ETL_VERIFY_PG=1` and PostgreSQL 17.7. Both Hop and Spark preserved empty text and SQL NULL on reads and wrote empty text to a `NOT NULL` PostgreSQL column. Both Python CSV comparator tests passed.

## LEFT JOIN and LOOKUP

Use `LEFT JOIN` to keep every row from the left dataset. An unmatched row has NULL in the right-side columns. Like an inner join, it emits a row for each duplicate match. A match requires every key comparison to be true. NULL keys never match, and empty string keys can match. Use qualified column equalities joined by `AND`. The compiler uses a lossless common type for each key pair and preserves the original output column types.

```text
TRANSFORM joined AS LEFT JOIN orders WITH accounts
    ON orders.account_id = accounts.account_id AND orders.region = accounts.region
```

Use `LOOKUP` to enrich a source row with at most one reference row. In `ON (source_key TO reference_key, ...)`, list one or more key pairs. `RETURN` selects reference columns to append. Use `AS` when a returned name would conflict with another column. LOOKUP uses the same key type checks and NULL behavior as a join.

```text
TRANSFORM enriched AS LOOKUP orders WITH accounts
    ON (account_id TO account_id, region TO region)
    RETURN label AS account_label, priority AS chosen_priority
    ON UNMATCHED KEEP
    ON DUPLICATE FIRST BY priority DESC
```

| Policy | Behavior |
| --- | --- |
| `ON UNMATCHED KEEP` | Default. Keep the source row and fill the returned columns with NULL. |
| `ON UNMATCHED DROP` | Omit the source row when no reference row matches. |
| `ON UNMATCHED FAIL` | Fail execution and identify the lookup, reference, and source key columns. |
| `ON DUPLICATE FAIL` | Default. Fail if more than one reference row matches a source row. |
| `ON DUPLICATE FIRST BY priority [ASC\|DESC]` | Choose the lowest value with `ASC` (the default direction) or the highest with `DESC`. The ordering column must be numeric, `DATE`, or `TIMESTAMP`. NULL ranks sort last. A tie at the winning rank fails. |

Duplicate reference keys that never match a source row do not cause a policy error. A reference row with NULL in a returned column still counts as a match. Both backends enforce policies at the LOOKUP stage, including when a later transform filters out the affected row.

Run the CSV-only examples on both backends and compare their output. The comparison requires Python 3.13 or later.

```powershell
foreach ($example in 'left-join', 'lookup', 'lookup-drop') {
    .\etl.ps1 run "examples/$example.etl" --backend hop
    if ($LASTEXITCODE -ne 0) { throw "Hop failed for $example" }
    Copy-Item "output/$example.csv" "output/$example-hop.csv"
    .\etl.ps1 run "examples/$example.etl" --backend spark
    if ($LASTEXITCODE -ne 0) { throw "Spark failed for $example" }
    python integration-tests/compare_csv.py "output/$example-hop.csv" "output/$example.csv"
    if ($LASTEXITCODE -ne 0) { throw "CSV comparison failed for $example" }
}

foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/lookup-fail-unmatched.etl --backend $backend
    "$backend unmatched exit code $LASTEXITCODE"
    .\etl.ps1 run examples/lookup-fail-duplicate.etl --backend $backend
    "$backend duplicate exit code $LASTEXITCODE"
}

.\etl.ps1 explain examples/lookup.etl
.\etl.ps1 compile examples/lookup.etl --backend hop
```

| Example | Expected result |
| --- | --- |
| `left-join.etl` | 12 rows. Orders `101` and `105` each match three reference rows. Unmatched orders survive with NULL labels. |
| `lookup.etl` | Eight rows. Orders `101` and `105` get `Preferred` at rank `20`. |
| `lookup-drop.etl` | Five rows. Orders `101` and `105` get `Basic` at rank `10`. Order `108` survives because it has a match whose label is NULL. |
| `lookup-fail-unmatched.etl` | Exit code `1` with `no match in 'accounts'`. |
| `lookup-fail-duplicate.etl` | Exit code `1` with `multiple matching reference rows`. |

The Batch 2 `mvn clean verify` build passed all 41 tests with PostgreSQL 17.7 integration enabled. The native Hop export and both CLI backends produced the expected lookup rows.

## Deduplication and unions

`DEDUPLICATE accounts BY account_id, region ORDER BY priority DESC, updated ASC` retains the first row in each key group and preserves the original columns and types. Every ordering column defaults to `ASC` and places NULL last in either direction. String order uses case-sensitive UTF-16 code units. NULL keys form groups, and empty strings form separate groups. Identical rows at the winning rank are interchangeable. If different rows tie at that rank, execution fails and asks for a tie-breaking column.

`UNION a WITH b` removes duplicate whole rows after aligning both schemas. `UNION ALL a WITH b` keeps every occurrence. The inputs must have the same exact column names. The output follows the first input's column order and uses the lossless common type for each column. Use `RENAME` to align different names and an explicit `CAST` for incompatible types. NULL compares equal to NULL for duplicate removal. Empty text remains a distinct value.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/dataset-operations.etl --backend $backend
    foreach ($file in 'deduplicated', 'union', 'union-all') {
        Copy-Item "output/$file.csv" "output/$file-$backend.csv"
    }
}
foreach ($file in 'deduplicated', 'union', 'union-all') {
    python integration-tests/compare_csv.py "output/$file-hop.csv" "output/$file-spark.csv"
}
```

Expect seven deduplicated accounts, eight distinct union rows, and 15 union-all rows. Account `1` in region `North` retains `Preferred` at rank `20`.

## Numeric and temporal functions

| Syntax | Result |
| --- | --- |
| `MIN(column)`, `MAX(column)` | Use in `AGGREGATE` with numeric, `DATE`, or `TIMESTAMP` columns. The result has the column's type. NULL inputs are skipped, and an empty ungrouped or all-NULL input returns NULL. |
| `ABS(number)` | Absolute value with the input type. The minimum `INTEGER` and `LONG` values fail with overflow. |
| `ROUND(number, precision)` | The precision is a whole-number literal from 0 to 38 specifying decimal places. Decimal results use that scale and round half up, so half ties move away from zero. Integral inputs keep their type and value. |
| `FLOOR(number)`, `CEIL(number)` | Round toward negative or positive infinity, respectively. Integral inputs keep their type and value. Decimal inputs produce scale-zero decimals. |
| `YEAR(value)`, `MONTH(value)`, `DAY(value)` | Extract an `INTEGER` field from a date or timestamp. |
| `HOUR(value)`, `MINUTE(value)`, `SECOND(value)` | Extract local clock fields from a timestamp. Hours and minutes are `INTEGER`. Seconds are `DECIMAL(8,6)`. |
| `DATE_ADD(date, days)`, `DATE_SUB(date, days)` | Return a date shifted by a signed whole number of days. |
| `TIMESTAMP_ADD(value, amount, "unit")`, `TIMESTAMP_SUB(value, amount, "unit")` | Return a timestamp shifted by a signed whole number of the given unit. |
| `DATE_DIFF(start, end)`, `TIMESTAMP_DIFF(start, end, "unit")` | Return `end - start` as a `LONG` count of whole days or the specified timestamp units. Partial units truncate toward zero. |

Scalar functions propagate NULL from their value arguments. Decimal operations widen the result precision where needed, up to 38 digits. A result that exceeds that capacity fails. Timestamp functions accept a date through lossless promotion to local midnight. Timestamp units are case-insensitive quoted literals `"DAY"`, `"HOUR"`, `"MINUTE"`, `"SECOND"`, `"MILLISECOND"`, and `"MICROSECOND"`. Arithmetic uses the local proleptic Gregorian calendar, preserves microseconds, and fails outside years 0001–9999.

## SORT and LIMIT

```text
TRANSFORM ordered AS SORT metrics BY business_date DESC, transaction_id ASC
TRANSFORM recent AS LIMIT ordered 2
```

`SORT` accepts one or more columns, with ascending order by default. NULL sorts last in either direction. String ordering is case-sensitive and compares UTF-16 code units. An output directly from `SORT` or from `LIMIT` immediately following `SORT` retains that order in CSV. Add enough sort columns to break ties if the order or the rows at the limit boundary matter. `LIMIT input 0` yields no rows, and the maximum accepted count is 2147483647. `LIMIT` without `SORT` can select any rows. Subsequent joins, groups, deduplication, unions, and PostgreSQL tables have no output ordering guarantee.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/advanced-transformations.etl --backend $backend
    Import-Csv output/advanced-recent.csv | Select-Object transaction_id, business_date
    Import-Csv output/advanced-summary.csv
}
```

Expect orders `103` then `105` in the recent output, a minimum of `0.0105`, and a maximum of `9999999999999999.9999`. Transaction `101` in the metrics file has `booking_second=16.123456` and `next_instant=2024-02-29T14:15:16.123457`.

The final Batches 3 and 4 clean Maven run passed all 48 tests with PostgreSQL 17.7 integration enabled. Standalone Hop also produced the expected ordered result from the exported advanced example.

## Declarative validation

Use `VALIDATE` when every row reaching a stage must satisfy named rules. Put a comma between rules and give each rule in the stage a distinct name. A successful stage passes through the same columns and values. Use `SORT` after validation when output order matters.

```text
TRANSFORM verified AS VALIDATE eligible
    RULE customer_required REQUIRED customer MESSAGE "Enter the customer name.",
    RULE price_range CHECK amount > 0 AND amount <= 10000,
    RULE booking_year CHECK YEAR(booked_at) = YEAR(business_date),
    RULE customer_date_key UNIQUE (customer, business_date)
```

| Rule | Pass condition |
| --- | --- |
| `RULE name CHECK expression` | The Boolean expression evaluates to TRUE. FALSE and NULL both fail, with separate diagnostics. A rule can explicitly accept a missing value with a condition such as `amount IS NULL OR amount > 0`. |
| `RULE name REQUIRED column` | The value is present. For text, NULL, an empty string, and a string containing only Unicode whitespace each fail with a distinct reason. Spaces in an otherwise valid field are preserved. For other types, any non-NULL value passes. |
| `RULE name UNIQUE (column, ...)` | Each key tuple occurs once in the entire input to this validation. NULL components compare equal for uniqueness. Empty strings, NULL, and whitespace are distinct key values. Repeated rows fail even when their other values are identical. |

`MESSAGE "text"` adds a custom message to any rule. Diagnostics identify the validation stage, input dataset, rule name, and reason. A rule expression that itself raises an error, such as a cast of invalid text, reports the underlying expression error and its source location when available.

By default, validation fails execution when a violation is detected. Rules apply to every row reaching this stage, including rows discarded by downstream filters, projections, or limits. Empty datasets pass. When more than one row violates a rule, the first reported violation under the default policy can depend on execution order. Uniqueness checks may reorder rows. Output commit behavior remains per destination.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/validation.etl --backend $backend
    if ($LASTEXITCODE -ne 0) { throw "Validation unexpectedly failed on $backend." }
    Copy-Item output/validated-transactions.csv "output/validated-transactions-$backend.csv"
    .\etl.ps1 run examples/validation-failure.etl --backend $backend
    "$backend failure example exit code $LASTEXITCODE"
}
python integration-tests/compare_csv.py output/validated-transactions-hop.csv output/validated-transactions-spark.csv
```

The successful pipeline writes four unchanged transactions, IDs `101` through `104`. The failure example exits with code `1` on both backends. It reports the `customer_required` rule for `transactions`, with the reason that `customer` is NULL.

To check the other failure modes, copy `examples/validation.etl` within the `examples` directory and run the copy on both backends. In one run, change `price_range` to `CHECK amount > 0 AND amount <= 10000` and expect `CHECK evaluated to FALSE` for `price_range`. In a separate run, restore that rule and change `transaction_key` to `UNIQUE (customer)`. Expect `Duplicate key for columns [customer]` because `Acme` appears three times. Both changes should produce exit code `1`.

The 11 December 2026 `mvn clean verify` run passed all 51 tests with PostgreSQL 17.7 integration enabled. The validation tests ran on both Hop and Spark.

## Row-level error handling

Put `ON ERROR` at the end of a CSV `SOURCE`, a `VALIDATE` rule list, or a `SELECT` or `MAP` column list containing an explicit top-level `CAST`. Each policy belongs to that stage.

```text
SOURCE incoming FROM CSV "orders.csv" SCHEMA (id INTEGER, code STRING, quantity INTEGER)
    ON ERROR REJECT TO unreadable_orders
TRANSFORM clean AS VALIDATE incoming
    RULE code_required REQUIRED code MESSAGE "Enter an order code.",
    RULE positive_quantity CHECK quantity > 0
    ON ERROR REJECT TO invalid_orders
TRANSFORM narrowed AS SELECT clean COLUMNS id, CAST(code AS STRING(4)) AS short_code
    ON ERROR SKIP
OUTPUT unreadable_orders TO CSV "conversion-errors.csv"
OUTPUT invalid_orders TO CSV "validation-errors.csv"
OUTPUT narrowed TO CSV "orders-clean.csv"
```

| Policy | Result |
| --- | --- |
| `ON ERROR FAIL` | Stops execution on a data error. Omitting the clause has the same behavior. |
| `ON ERROR SKIP` | Excludes the row from the stage result and continues. |
| `ON ERROR REJECT TO name` | Excludes the row from the stage result and adds it to the named dataset. Subsequent statements can read either dataset. |

Recovery covers failed `CHECK`, `REQUIRED`, and `UNIQUE` rules and the checked conversion of CSV fields and projected `CAST` results. Conversion categories are `INVALID_CONVERSION`, `NUMERIC_OVERFLOW`, `PRECISION_LOSS`, and `STRING_TRUNCATION`. Validation categories are `CHECK_FALSE`, `CHECK_NULL`, `REQUIRED`, and `DUPLICATE_KEY`.

With SKIP or REJECT, each row receives at most one diagnostic. The first failing rule or conversion in declaration order supplies its reason. Every row sharing a duplicate `UNIQUE` key fails that rule, including rows whose error was already recorded by an earlier rule. The duplicate check uses the entire input to that validation stage. A later filter or limit cannot change these decisions. Accepted or rejected rows can be sorted explicitly before output.

Recovery applies to a parsed CSV record or a typed row. Unreadable files, invalid CSV headers or record structure, failed database operations, invalid DSL, and runtime failures outside the covered conversions or rules still fail execution. A CAST inside a larger expression, such as a CHECK condition or a CASE branch, uses strict evaluation. To recover that conversion, put it in a preceding SELECT or MAP as a selected CAST. Destination constraints and checks still use strict handling.

Rejected datasets contain the original stage input columns, followed by five text columns.

| Column | Contents |
| --- | --- |
| `_etl_source` | Input dataset for the stage, or the source name when conversion occurred at ingestion |
| `_etl_stage` | Name of the SOURCE or TRANSFORM that rejected the row |
| `_etl_item` | Input column, calculated column alias, or validation rule name |
| `_etl_category` | Stable category from the lists above |
| `_etl_reason` | Reason for the failure, including the rule's optional custom message |

CSV and JSON source rejects preserve the declared fields as unbounded text, including invalid values and leading zeros in text. Transformation rejects retain the types and values of their input dataset. Both preserve NULL, empty text, and whitespace according to the connector semantics. REJECT requires these diagnostic names to be available in the rejected schema. Use SELECT or RENAME before a later rejection to resolve collisions. Write rejected datasets with normal CSV or PostgreSQL OUTPUT statements. PostgreSQL destinations need compatible types, such as `text` for raw source fields and diagnostic columns.

### Verify the three policies

From the repository root in PowerShell, after building with Java 21, run the three examples on both backends.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/quality-fail.etl --backend $backend
    if ($LASTEXITCODE -ne 1) { throw "Expected FAIL to stop on $backend." }

    .\etl.ps1 run examples/quality-skip.etl --backend $backend
    if ($LASTEXITCODE -ne 0) { throw "SKIP failed on $backend." }
    .\etl.ps1 run examples/quality-reject.etl --backend $backend
    if ($LASTEXITCODE -ne 0) { throw "REJECT failed on $backend." }

    foreach ($name in 'quality-skipped', 'quality-valid', 'quality-conversion-errors', 'quality-validation-errors') {
        Copy-Item "output/$name.csv" "output/$name-$backend.csv"
    }
}
foreach ($name in 'quality-skipped', 'quality-valid', 'quality-conversion-errors', 'quality-validation-errors') {
    python integration-tests/compare_csv.py "output/$name-hop.csv" "output/$name-spark.csv"
}
```

FAIL reports invalid text for `orders.quantity`. SKIP and REJECT both accept IDs `1` and `12`. The two REJECT outputs contain four conversion errors (IDs `5`–`8`) and six validation errors (IDs `2`–`4` and `9`–`11`), accounting for all 12 input records. Both duplicates, IDs `9` and `10`, have category `DUPLICATE_KEY`. To verify standalone Hop, export with `.\etl.ps1 compile examples/quality-reject.etl --backend hop` and run `QualityReject.hpl` with the `etl-local` configuration and exported runtime jars.

To check PostgreSQL loading, start the Compose database and load the connection variables from the build and run section. Create a test table, then add a PostgreSQL output to a copy of the REJECT example.

```powershell
@'
CREATE TABLE IF NOT EXISTS public.quality_audit (
    id text, code text, quantity text, amount text, label text,
    _etl_source text, _etl_stage text, _etl_item text, _etl_category text, _etl_reason text
);
'@ | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE

Copy-Item examples/quality-reject.etl examples/quality-reject-postgres.etl
Add-Content examples/quality-reject-postgres.etl 'OUTPUT conversion_errors TO POSTGRESQL "public.quality_audit"'
.\etl.ps1 run examples/quality-reject-postgres.etl --backend hop
.\etl.ps1 run examples/quality-reject-postgres.etl --backend spark
docker compose exec -T postgres psql -U $env:ETL_PG_USER -d $env:ETL_PG_DATABASE -c 'SELECT id, quantity, _etl_category FROM public.quality_audit ORDER BY id'
```

Each run appends four raw conversion rejects. An initially empty table has eight rows after both runs. For example, each row with ID `5` has the original quantity `oops` and category `INVALID_CONVERSION`.

The 11 December 2026 `mvn clean verify` run passed all 57 tests with PostgreSQL 17.7 integration enabled. Both backends passed the rejected-row PostgreSQL test.

## Quality thresholds and reports

```text
TRANSFORM clean AS VALIDATE orders
    RULE code_required REQUIRED code,
    RULE positive_quantity CHECK quantity > 0
    ON ERROR REJECT TO rejected MAX ERRORS 5 PERCENT
TRANSFORM totals AS QUALITY clean
TRANSFORM by_rule AS QUALITY clean BY RULE
OUTPUT totals TO CSV "quality-totals.csv"
```

Attach `MAX ERRORS n` or `MAX ERRORS n PERCENT` to an `ON ERROR SKIP` or `ON ERROR REJECT TO name` clause. Counts are whole numbers from zero through LONG's maximum. Percent limits may be fractional and range from zero through 100. The denominator is all rows entering that stage, before its accepted and rejected outputs and before any downstream operations. Each invalid row contributes once. Equality passes, and empty stages pass every allowed limit. The limit uses the exact ratio. For example, one error in three rows exceeds `33.333333 PERCENT`.

A limit gates every output that depends on the stage, including its quality reports. Failed stages do not publish their reports, and fatal errors retain strict handling. Destinations independent of the failed stage follow their usual commit behavior.

CLI and standalone Hop executions stage CSV outputs until successful completion and publish a header for a successful empty result.

`QUALITY` reads a stage using SKIP or REJECT, with or without a threshold.

| Report | Schema |
| --- | --- |
| `QUALITY stage` | `stage STRING`, then `total_records`, `accepted_records`, `invalid_records`, `skipped_records`, and `rejected_records` as LONG, then `acceptance_percent` and `error_percent` as DECIMAL(9,6). |
| `QUALITY stage BY CATEGORY` | `stage STRING`, `category STRING`, `invalid_records LONG`. |
| `QUALITY stage BY RULE` | `stage STRING`, `rule STRING`, `invalid_records LONG`. Use a VALIDATE stage for this report. |

Summary reports always emit one row, with zero counts and percentages for empty inputs. Percentages round half up to six decimal places. Breakdown reports emit one row per observed first-failure category or rule. An input without invalid rows has an empty breakdown. Reports use the stage's classification, including SKIP decisions, and can be output to compatible PostgreSQL tables.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/quality-monitor.etl --backend $backend
    Import-Csv output/quality-monitor-source.csv
    Import-Csv output/quality-monitor-validation.csv
}
```

The source report has 12 processed, 8 accepted, and 4 skipped rows. The validation report has 8 processed, 2 accepted, and 6 rejected rows at exactly 75 percent. The preview has zero rows. Lowering the validation threshold to `74.99 PERCENT` fails execution with `6 invalid of 8 records`.

## Dataset profiling

Use `PROFILE dataset` for all input columns or `PROFILE dataset COLUMNS name, ...` for a subset. The result contains one row per selected column. It can be queried with the usual transformations or written to CSV or PostgreSQL.

| Output columns | Type and meaning |
| --- | --- |
| `column_name`, `data_type` | STRING column name and the resolved DSL type, including type parameters. |
| `total_rows`, `non_null_count`, `null_count`, `distinct_non_null_count` | LONG exact counts for every column type. |
| `null_percent` | DECIMAL(9,6), rounded half up. An empty input gives zero. |
| `empty_string_count`, `whitespace_only_count` | LONG counts for text, and NULL for other column types. The whitespace count includes only nonempty text containing Unicode whitespace. |
| `min_value`, `max_value` | Canonical STRING representations of the exact extrema for numeric, DATE, and TIMESTAMP columns. |
| `average_value` | Canonical STRING representation of the numeric AVG. It uses DECIMAL(38, max(8, input scale)) with one half-up rounding, like GROUP AVG. |

Extrema and averages share a stable STRING schema so a single report can hold dates, timestamps, and full-precision numbers. Metrics that do not apply or have no non-NULL input are NULL. An empty input still produces a row for each selected column. Exact distinct counting can use substantial memory on high-cardinality data.

```powershell
foreach ($backend in 'hop', 'spark') {
    .\etl.ps1 run examples/quality-profile.etl --backend $backend
    Import-Csv output/quality-profile.csv | Format-Table
}
.\etl.ps1 compile examples/quality-monitor.etl --backend hop
.\etl.ps1 compile examples/quality-profile.etl --backend hop
```

The profile has three rows, each based on the eight orders accepted at ingestion. The `code` row has one NULL, one empty string, one whitespace-only value, and five distinct non-NULL values. The `quantity` row has minimum `-5`, maximum `4`, and average `1.37500000`. The two exports can be run in standalone Hop with the `etl-local` configuration and exported runtime jars.

The final 11 December 2026 `mvn clean verify` run passed all 64 tests with PostgreSQL 17.7 enabled. Both backends passed threshold enforcement and PostgreSQL report output checks. Standalone Hop matched Spark's five nonempty report CSVs and preserved an existing dependent CSV when a threshold failed.

## Language and execution semantics

- Declare datasets before use. Keywords are case-insensitive, identifiers are matched as written, and columns within a schema must have distinct names even when case is ignored.
- CSV and JSON inputs are local files. CSV defaults to comma, UTF-8, and a header. JSON sources read one UTF-8 array of flat records. Relative paths resolve from the DSL file. Use forward slashes in Windows paths. CSV output writes one file. Output row order is unspecified unless the pipeline sorts it.
- Filter predicates admit rows that evaluate to true. Logic follows SQL's three-valued rules, and NULL join keys are excluded. Empty string keys can match. Grouping and distinct preserve empty strings separately from NULL. `COUNT(*)` counts all rows, and `COUNT(column)` counts every non-NULL value, including empty strings. `SUM` and `AVG` ignore NULL. On empty input, an ungrouped aggregate emits one row with zero counts and null sums/averages.
- `INTEGER` is 32-bit, `LONG` is 64-bit, and integral arithmetic promotes to `LONG`. Text casts accept signed whole numbers for integral targets, decimal or exponent notation for `DECIMAL`, and `true` or `false` for `BOOLEAN`. Invalid conversions, division by zero, and overflow fail at runtime when evaluated.
- `SELECT dataset COLUMNS ...` projects columns or named expressions. `MAP dataset ADD expression AS alias` adds columns. `RENAME dataset COLUMNS old TO new` renames columns. `DISTINCT dataset` compares the whole row. String comparison supports case-sensitive equality and inequality.
- `JOIN left WITH right ON ...` is an inner equijoin using qualified keys with a lossless common type, with `AND` for composite keys. Left names are preserved. Colliding right columns get a dataset-name prefix and, if needed, additional leading underscores. Duplicate matches retain their multiplicity.
- `GROUP dataset [BY ...] AGGREGATE ...` returns the keys and named aggregates. Multiple outputs are supported. Output commits are per destination, so a failed multi-output pipeline may have already written to another destination.

See [PROGRESS.md](PROGRESS.md) for verified functionality and implementation details.

Runtime documentation covers the Java 21 setup and the framework APIs. [Apache Hop installation](https://hop.apache.org/manual/latest/getting-started/hop-download-install.html) · [Apache Spark 4.0.3 documentation](https://spark.apache.org/docs/4.0.3/)
