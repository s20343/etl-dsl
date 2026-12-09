# ETL DSL implementation progress

Updated 8 December 2026.

## Milestones

| Milestone | Result |
| --- | --- |
| 1.1–1.2 Project and feasibility | Java 21 Maven reactor, ANTLR, isolated Hop and Spark runtimes, PostgreSQL Compose configuration, and native CSV filter smoke tests. Both smoke tests executed on Windows. The Hop test saves and reloads a native pipeline before execution. |
| 1.3–1.5 Compiler | Grammar, parse-tree visitor, AST, semantic diagnostics with source positions, schema propagation, and typed intermediate representation. Compiler tests cover schema changes, expression precedence, incompatible types, invalid aggregates and joins, duplicate declarations, and syntax errors. |
| 2.1–2.5 Hop adapter | Native pipeline construction with Hop transforms and hops, local engine execution, CSV and PostgreSQL connectivity, and export of `.hpl`, project configuration, and metadata. |
| 3.1–3.3 Spark adapter and CLI | Independent local Spark DataFrame execution. PowerShell launcher and Picocli commands for validation, plan inspection, native Hop compilation, and execution. |
| 3.4–3.5 Integration | Shared semantics for supported operations, expected CSV comparison with schema and row multiplicity checks, test fixtures, and an opt-in PostgreSQL round trip. |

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
- The IR uses named, typed datasets. Rename and map lower to projections. Join keys are qualified equalities with matching types. Hop branches with a shared logical ancestor are compiled into separate native branches to avoid row-buffer dependencies across blocking transforms.
- Hop generates scalar formulas for its native expression transform. Hop and Spark use their own aggregation operators for sum and count. AVG divides those results once at the DSL scale, which preserves the same rounding on both engines.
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
| Commons CSV, for integration assertions | 1.14.1 |

## Verification

- Ran `mvn clean verify` with `ETL_VERIFY_PG=1` against a disposable PostgreSQL 17.7 server on loopback. All 11 tests passed, including four compiler tests, two native framework smoke tests, and five CLI integration tests. The test server stopped after verification.
- CSV integration ran the unchanged revenue DSL with each backend and compared the three columns, two records, and numeric values with the expected result. Additional fixtures covered nullable groups, global counts on empty input, projections, distinct, composite keys, duplicate join matches, and decimal precision at rounding and range boundaries. Invalid runtime data produced a failure and preserved the existing CSV output in both backends.
- PostgreSQL integration verified JDBC column names and types, the two expected revenue rows, a read-and-write round trip, and the expected duplicates after append on both backends.
- Ran `validate`, `explain`, and `compile` on `examples/revenue.etl`. Apache Hop 2.20.0's standalone `hop-run.bat` loaded the generated project, run configuration, and pipeline and executed them successfully. The CSV comparison utility matched that output and each packaged backend's output against `datasets/expected-revenue.csv`.
- Generated `RevenuePostgres.hpl` and `SalesReportCopy.hpl` in the same project and verified all five PostgreSQL connection variable references in the generated metadata.
- `docker compose --env-file config/local.env.example config --quiet` passed using the installed Compose CLI.

## Remaining verification and limitations

- The Docker daemon was stopped in this environment. JDBC execution used a local PostgreSQL 17.7 executable.
- The Hop GUI still needs a manual check. The standalone Hop client has verified the project's CSV pipeline and metadata.
- CSV inputs are local files with the documented header and quoting format. Validation separates compiler diagnostics from runtime conversion and connector errors. Readers may report malformed CSV syntax differently.
- The two backends commit to each destination independently. There is no distributed transaction across CSV and PostgreSQL outputs.
- Benchmarking, formal evaluation, and thesis writing are outside this implementation.
