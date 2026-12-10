# ETL DSL implementation progress

Updated 9 December 2026.

## Milestones

| Milestone | Result |
| --- | --- |
| 1.1–1.2 Project and feasibility | Java 21 Maven reactor, ANTLR, isolated Hop and Spark runtimes, PostgreSQL Compose configuration, and native CSV filter smoke tests. Both smoke tests executed on Windows. The Hop test saves and reloads a native pipeline before execution. |
| 1.3–1.5 Compiler | Grammar, parse-tree visitor, AST, semantic diagnostics with source positions, schema propagation, and typed intermediate representation. Compiler tests cover schema changes, expression precedence, incompatible types, invalid aggregates and joins, duplicate declarations, and syntax errors. |
| 2.1–2.5 Hop adapter | Native pipeline construction with Hop transforms and hops, local engine execution, CSV and PostgreSQL connectivity, and export of `.hpl`, project configuration, and metadata. |
| 3.1–3.3 Spark adapter and CLI | Independent local Spark DataFrame execution. PowerShell launcher and Picocli commands for validation, plan inspection, native Hop compilation, and execution. |
| 3.4–3.5 Integration | Shared semantics for supported operations, expected CSV comparison with schema and row multiplicity checks, test fixtures, and an opt-in PostgreSQL round trip. |

## Batch 1 type system

| Item | Implementation |
| --- | --- |
| TYPE-04 | `DATE` and timezone-free, microsecond `TIMESTAMP` in schemas, typed literals, casts to and from strings, comparisons, joins, grouping, CSV, and PostgreSQL. |
| TYPE-05 | Structural `DECIMAL(p,s)` types through the AST, IR, and adapters. Bare `DECIMAL` still means `DECIMAL(28,8)`. Arithmetic propagates scale and checks result precision. Division and AVG round half up once at the documented result scale. |
| TYPE-08 | Decimal and integral range checks, exact decimal inputs and casts, and Unicode-aware `STRING(n)`. CLI PostgreSQL output checks use the target's length, precision, and scale to detect value loss before insertion. |

## Batch 2 data conversion

| Item | Implementation |
| --- | --- |
| TYPE-02 | The compiler selects lossless common types for join keys and records widening in typed expressions. This covers integral widening, sufficiently wide decimals, compatible string bounds, and dates promoted to midnight timestamps. Join output exposes the input types. |
| TYPE-03 | Exact casts check range and report precision loss with the field or cast position. `TRUNCATE` explicitly allows fractional decimal values to become integers or a timestamp to become a date. |
| TYPE-09 | `FORMAT` on CSV fields and casts handles numeric locale separators and strict date/timestamp patterns. Output formatting checks timestamp precision before rendering. |

All 16 Batch 1 tests were rerun successfully with Docker PostgreSQL before Batch 2 edits.

| Batch 2 files | Changes |
| --- | --- |
| Compiler | Modified `EtlDsl.g4`, `Ast.java`, `AstParser.java`, `EtlCompiler.java`, `Plan.java`, and `TypeValues.java`. Added `TextFormat.java` and `TypeConversions.java`. |
| Execution and CLI | Modified `HopExpressions.java`, `HopPipelineBuilder.java`, `SparkBackend.java`, and `Etl.java`. |
| Tests | Updated `EtlCompilerTest.java` and `PipelineIT.java`. |
| Examples and fixtures | Added `localized-conversions.etl`, `invalid-conversion.etl`, `localized-invoices.csv`, and `invoice-accounts.csv`. |
| Documentation | Updated `README.md` and `PROGRESS.md`. |

## Batch 3 schema intelligence

| Item | Implementation |
| --- | --- |
| TYPE-01 | `SCHEMA INFER` resolves CSV headers and value types or PostgreSQL column metadata before compiling transformations. `OVERRIDE` declares selected columns, including Batch 2 formats for CSV fields. Inference produces the same typed source plan as an explicit schema. |

## Batch 4 database compatibility

| Item | Implementation |
| --- | --- |
| TYPE-06 | PostgreSQL preflight checks insertability, omitted required columns, writable targets, and safe type widening. Both backends enforce target value bounds and nullability before insertion. `validate --check-destinations` exposes the metadata checks without running the pipeline. |
| TYPE-07 | PostgreSQL outputs match columns by exact name by default. `MAP (source TO target, ...)` selects and renames a subset with a regular typed projection. Hop and Spark retain their native writers. |

| Batch 3 and 4 files | Changes |
| --- | --- |
| Compiler | Modified `EtlDsl.g4`, `Ast.java`, `AstParser.java`, and `EtlCompiler.java`. Added `SourceSchemaResolver.java`. |
| Backend API | Modified `ExecutionContext.java`, `PgSettings.java`, and `backend-api/pom.xml`. Added `CsvSchema.java`. |
| Execution and CLI | Modified `HopBackend.java`, `HopExpressions.java`, `HopPipelineBuilder.java`, `SparkBackend.java`, and `Etl.java`. |
| Tests | Updated `EtlCompilerTest.java` and `PipelineIT.java`. |
| Examples and docs | Added `schema-inference.etl`, `postgres-mapping.etl`, and `inferred-sales.csv`. Updated `README.md` and `PROGRESS.md`. |

## Supported operations

| Operation | Apache Hop | Apache Spark |
| --- | --- | --- |
| CSV input and output | CSV Input and Text File Output | DataFrame CSV reader and writer |
| PostgreSQL input and append | Table Input and Table Output | DataFrame JDBC reader and writer |
| Filter and logical/comparison expressions | Java Filter and User Defined Java Expression | DataFrame filter and column expressions |
| Select, map, rename, arithmetic, and cast | Select Values and User Defined Java Expression | DataFrame projections and column expressions |
| Distinct | Sort Rows and Unique Rows | DataFrame distinct |
| Inner equijoin | Per-side null-key filter and sort, then Merge Join | DataFrame inner join |
| Group By, SUM, COUNT, AVG | Sort Rows for grouped input, Group By, and scalar decimal rounding | DataFrame aggregations with scalar decimal rounding |

## Technical decisions

- The compiler, AST, schema types, and IR have no Hop or Spark dependencies. The launcher loads only the requested backend and its runtime libraries.
- The IR uses named, typed datasets. Rename and map lower to projections. Join keys are qualified equalities with a lossless common type. Hop branches with a shared logical ancestor are compiled into separate native branches to avoid row-buffer dependencies across blocking transforms.
- Hop generates scalar formulas for its native expression transform. Hop and Spark use their own aggregation operators for sum and count. AVG divides those results once at the DSL scale, which preserves the same rounding on both engines.
- The Hop adapter keeps temporal values as fixed-width ISO strings, which sort chronologically and avoid JVM timezone coercion. Spark uses its native date and timezone-free timestamp types internally. The PostgreSQL connector reads decimal and temporal values as lossless text before validating the declared schema.
- Spark uses exact decimal scalar operations and native `SUM` over two bounded base-10 parts. This prevents intermediate overflow on groups where large positive and negative values cancel. Typed sources and calculated projections are materialized with Spark's memory-and-disk cache so downstream pruning cannot bypass checks on those fields.
- The Batch 2 IR carries a validated format descriptor and the conversion mode. Spark runs checked scalar conversions inside DataFrame expressions. Hop embeds self-contained JDK expressions in exported pipelines. Both use the same validated format patterns, separator rules, and error labels.
- Checked casts follow pipeline stage order. Spark materializes the stages around explicit casts so Catalyst cannot move a check across a filter. Boolean expressions containing explicit casts evaluate both operands on rows that reach the stage.
- The compiler accepts a source schema resolver for inferred inputs. The CLI supplies the shared CSV and JDBC implementation. The compiler checks downstream expressions against the resolved fields before either execution engine loads.
- PostgreSQL destination validation lives in the shared backend API. Explicit mapping and safe widening reuse typed projections. The adapters apply live target bounds with their existing expression transforms and retain the original table writers.
- CSV paths are relative to the source file before compiling. Hop exports resolved paths and a native project directory. PostgreSQL metadata uses environment variable references. The demonstration uses append to pre-created tables.
- A Windows-local Hadoop filesystem adapter lets the Spark CSV writer run with native Windows ACL inheritance. Hop's launcher uses the English JVM locale for metadata reflection.

## Pinned versions

| Component | Version |
| --- | --- |
| Java | 21, verified with 21.0.10 |
| Maven | 3.9.9 verified |
| Apache Hop | 2.20.0 |
| Apache Spark and Scala artifact line | 4.0.3 and 2.13 |
| ANTLR parser generator and runtime | 4.13.1 |
| PostgreSQL and JDBC | 17.7 and 42.7.14 |
| Picocli | 4.7.7 |
| JUnit Jupiter | 5.12.2 |
| Commons CSV, for inference and integration assertions | 1.14.1 |

## Batch 3 and 4 verification

- The focused Batch 3 run passed one compiler test and two CLI integration tests before Batch 4 development. Both engines read inferred CSV fields with a date override and read PostgreSQL schemas from live metadata, including a decimal override for unbounded `numeric`.
- The final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on Windows with Java 21. All 27 tests passed in 7 minutes 28 seconds, with 10 compiler tests, two native framework smoke tests, and 15 CLI integration tests. Docker Desktop's engine was unavailable, so the PostgreSQL tests used a disposable PostgreSQL 17.7 instance on loopback. The server stopped after verification.
- Both engines wrote the same values through automatic and explicit PostgreSQL mappings. Tests covered different destination column order, defaulted and generated columns, safe widening, missing columns, incompatible types, read-only views, nulls, and `smallint` overflow. The integration suite also exercised the earlier CSV, conversion, and PostgreSQL pipelines.

## Batch 2 verification

- The clean Java 21 Maven build with Docker PostgreSQL 17.7 passed 20 tests before the final predicate fix. The suite ran eight compiler tests, two native framework smoke tests, and ten CLI integration tests with zero failures, errors, or skips.
- After the predicate fix, the Spark module rebuilt successfully and the new targeted regression passed on both backends. It checked cast failures inside boolean predicates, filtering rows before a cast, and empty stages. The earlier full suite results were retained.
- The localized invoice example produced the same three rows on Hop and Spark. Standalone Hop ran the exported pipeline, and its CSV matched the CLI result. Both backends exited with code 1 and reported the location of the intentional precision-loss cast in the invalid example.
- Tests covered numeric formats for German, US, and French data, strict dates and timestamp formatting, lossless composite join keys, and rejection of malformed numbers, invalid dates, and lossy casts. Both backends inserted a localized input row as exact PostgreSQL date, timestamp, and numeric values.

## Batch 1 verification

- `mvn clean verify` with `ETL_VERIFY_PG=1` passed all 16 tests on Windows with Java 21 and PostgreSQL 17.7 running in Docker. The build ran six compiler tests, two native framework smoke tests, and eight CLI integration tests with zero failures, errors, or skips. PostgreSQL tests used temporary schemas.
- Hop and Spark produced matching CSV output for `revenue.etl`, `filter.etl`, `projections.etl`, and `business-types.etl`. Both versions of the revenue output also matched the original expected fixture. The new example produced three transaction rows and two daily totals. The standalone Hop client ran the exported `BusinessTypes.hpl` and produced the same CSV data.
- Integration assertions covered leap dates, Berlin wall-clock timestamps during a daylight-saving transition, nulls, temporal joins, 38-digit decimal cancellation and overflow, and Unicode string lengths. Failed CSV conversions preserved existing output. PostgreSQL round trips preserved date values, all six timestamp digits, and a 34-place decimal. Inserts that would discard string characters, decimal digits, or timestamp digits were rejected.

## Initial implementation verification

- Ran `mvn clean verify` with `ETL_VERIFY_PG=1` against a disposable PostgreSQL 17.7 server on loopback. All 11 tests passed, including four compiler tests, two native framework smoke tests, and five CLI integration tests. The test server stopped after verification.
- CSV integration ran the unchanged revenue DSL with each backend and compared the three columns, two records, and numeric values with the expected result. Additional fixtures covered nullable groups, global counts on empty input, projections, distinct, composite keys, duplicate join matches, and decimal precision at rounding and range boundaries. Invalid runtime data produced a failure and preserved the existing CSV output in both backends.
- PostgreSQL integration verified JDBC column names and types, the two expected revenue rows, a read-and-write round trip, and the expected duplicates after append on both backends.
- Ran `validate`, `explain`, and `compile` on `examples/revenue.etl`. Apache Hop 2.20.0's standalone `hop-run.bat` loaded the generated project, run configuration, and pipeline and executed them successfully. The CSV comparison utility matched that output and each packaged backend's output against `datasets/expected-revenue.csv`.
- Generated `RevenuePostgres.hpl` and `SalesReportCopy.hpl` in the same project and verified all five PostgreSQL connection variable references in the generated metadata.
- `docker compose --env-file config/local.env.example config --quiet` passed using the installed Compose CLI.

## Remaining verification and limitations

- The Hop GUI still needs a manual check. The standalone Hop client has verified the project's CSV pipeline and metadata.
- CSV inputs are local files with the documented header and quoting format. Validation separates compiler diagnostics from runtime conversion and connector errors. Readers may report malformed CSV syntax differently.
- Format-free date/time values use ISO syntax. Custom patterns use numeric date/time fields and optional fixed fractional seconds. PostgreSQL `timestamp with time zone` is rejected. Bare decimal declarations reject excess nonzero fractional digits. Earlier numeric casts that discarded a fraction now require `TRUNCATE`.
- Inferred CSV schemas use a full-file pass. PostgreSQL schema inference and destination preflight require access to table metadata. The CLI applies live destination checks and widening during execution. Exported Hop pipelines contain the resolved source schema, configured mappings, and DSL value checks.
- PostgreSQL enforces constraints such as uniqueness and foreign keys during insertion. Schema changes after preflight can still fail at execution time.
- The two backends commit to each destination independently. There is no distributed transaction across CSV and PostgreSQL outputs.
- Benchmarking, formal evaluation, and thesis writing are outside this implementation.
