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

`mvn verify` runs the compiler tests, the two native runtime smoke tests, and CLI integration tests. This optional Python 3.10+ command compares a saved CSV with the fixture.

```powershell
python integration-tests/compare_csv.py datasets/expected-revenue.csv output/revenue.csv --numeric total_revenue --numeric total_orders
```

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

## Inferring a source schema

`SCHEMA INFER` derives a schema from a CSV or PostgreSQL source. Add `OVERRIDE` to declare the types of particular columns. Use the existing `SCHEMA (...)` form to control every column.

```text
SOURCE sales FROM CSV "../datasets/inferred-sales.csv"
SCHEMA INFER OVERRIDE (posted DATE FORMAT "dd/MM/yyyy")
```

CSV inference scans the entire UTF-8 file and keeps a running summary for each column. It recognizes booleans, ISO dates and timestamps, whole numbers, and exact decimals. Empty cells do not affect inference. A column that is all empty, has mixed kinds or significant leading zeros, or exceeds decimal capacity becomes `STRING`. The sample keeps `00101` as text, infers `LONG` for `units` and `DECIMAL(9,4)` for `amount`, and uses the override to parse `posted`. Use column names that follow the DSL's identifier rules. Overrides are checked against actual values when the pipeline runs, using the same conversion rules as an explicit schema. Keep the CSV unchanged between inference and execution.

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

## Native Hop artifacts

`compile --backend hop` writes the `.hpl` and its JSON metadata under `output/hop`. Use `--artifacts <directory>` to choose another folder. In Hop 2.20.0, use that directory as the project home or point your project's metadata base folder to its `metadata` subdirectory. Open the `.hpl` and select the `etl-local` run configuration. For PostgreSQL pipelines, launch Hop with the five environment variables above. Connection metadata holds variable references. The artifact contains the resolved source schema, DSL value checks, and output column mappings. Use the CLI's `run` command to apply checks and widening from the live PostgreSQL destination schema. Standalone Hop execution relies on compatible destination column definitions. The artifact records absolute CSV paths from the machine that compiled it. On a Turkish-locale JVM, use `-Duser.language=en -Duser.country=US` in Hop's JVM options to work around a reflective field-name issue. The DSL launcher sets these options for the Hop backend. [Apache Hop project metadata](https://hop.apache.org/manual/latest/projects/metadata.html)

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

## Language and execution semantics

- Declare datasets before use. Keywords are case-insensitive, identifiers are matched as written, and columns within a schema must have distinct names even when case is ignored.
- CSV inputs are local UTF-8 files with comma separators, double-quoted fields, and a header matching the declared column names and order. Relative paths resolve from the DSL file. Use forward slashes in Windows paths. CSV output is also a single UTF-8 file with a header. Output row order is unspecified.
- Empty strings are represented as null. They read and write as empty CSV cells. Filter predicates admit rows that evaluate to true. Logic follows SQL's three-valued rules, and null join keys are excluded. Rows with null group keys form a group. `COUNT(*)` counts all rows, while `COUNT(column)`, `SUM`, and `AVG` ignore nulls. On empty input, an ungrouped aggregate emits one row with zero counts and null sums/averages.
- `INTEGER` is 32-bit, `LONG` is 64-bit, and integral arithmetic promotes to `LONG`. Text casts accept signed whole numbers for integral targets, decimal or exponent notation for `DECIMAL`, and `true` or `false` for `BOOLEAN`. Invalid conversions, division by zero, and overflow fail at runtime when evaluated.
- `SELECT dataset COLUMNS ...` projects columns or named expressions. `MAP dataset ADD expression AS alias` adds columns. `RENAME dataset COLUMNS old TO new` renames columns. `DISTINCT dataset` compares the whole row. String comparison supports case-sensitive equality and inequality.
- `JOIN left WITH right ON ...` is an inner equijoin using qualified keys with a lossless common type, with `AND` for composite keys. Left names are preserved. Colliding right columns get a dataset-name prefix and, if needed, additional leading underscores. Duplicate matches retain their multiplicity.
- `GROUP dataset [BY ...] AGGREGATE ...` returns the keys and named aggregates. Multiple outputs are supported. Output commits are per destination, so a failed multi-output pipeline may have already written to another destination.

See [PROGRESS.md](PROGRESS.md) for verified functionality and implementation details.

Runtime documentation covers the Java 21 setup and the framework APIs. [Apache Hop installation](https://hop.apache.org/manual/latest/getting-started/hop-download-install.html) · [Apache Spark 4.0.3 documentation](https://spark.apache.org/docs/4.0.3/)
