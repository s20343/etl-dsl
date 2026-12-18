# ETL DSL implementation progress

Updated 17 December 2026.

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

## Milestone 3 Batch 1 expression and data manipulation

| Item | Implementation |
| --- | --- |
| TRN-04 | Retained the existing `IS NULL` and `IS NOT NULL` predicates and added typed, left-to-right `COALESCE`. Existing three-valued logic and null filter behavior apply to the new expressions. |
| TRN-05 | `TRIM`, `UPPER`, `LOWER`, and literal `REPLACE` operate on Unicode strings, validate argument types and propagate nulls. `TRIM` preserves an input bound. Case conversion and replacement return unbounded `STRING`. |
| TRN-06 | Searched `CASE WHEN … THEN … [ELSE …] END` accepts multiple Boolean conditions and nested expressions. Branches use a lossless common type. A missing `ELSE` returns null. |

| Milestone 3 Batch 1 files | Changes |
| --- | --- |
| Compiler | Modified `EtlDsl.g4`, `Ast.java`, `AstParser.java`, `EtlCompiler.java`, `Plan.java`, and `TypeValues.java`. |
| Execution | Modified `HopExpressions.java`, `HopPipelineBuilder.java`, and `SparkBackend.java`. |
| Tests | Updated `EtlCompilerTest.java` and `PipelineIT.java`. |
| Examples and documentation | Added `examples/data-manipulation.etl` and `examples/guarded-conversions.etl`, using existing CSV fixtures. Updated `README.md` and `PROGRESS.md`. |

## NULL and empty string revision

- The initial implementation documented a single representation for empty strings and missing values. Both engines normalized connector input and the compiler normalized the empty string literal. CSV output and the original comparators used the same representation for both values. Hop's default value metadata also considers an empty string null. Milestone 3 string functions extended the old convention to their results.
- The compiler now keeps empty literals as strings. Hop enables `HOP_EMPTY_STRING_DIFFERS_FROM_NULL` and Spark keeps empty strings as native string values. JDBC reads preserve the values returned by PostgreSQL. String functions leave empty results intact, and explicit expressions can convert empty text to NULL.
- The UTF-8 CSV connector interprets a bare empty field as NULL and a quoted empty field as empty text. Both readers and schema inference share the streaming Commons CSV configuration. Hop streams parsed records through its native Java Class transform and writes quoted cells through Text File Output. Spark streams parsed records into a DataFrame and writes formatted CSV records through its text writer. This preserves blank single-column records and line breaks inside quoted fields.
- The standalone Hop export includes the CSV reader jar and uses the Commons CSV library bundled with Hop 2.20.0. The Python comparator uses quote-aware parsing and requires Python 3.13 or later. CSV consumers must preserve quotes and blank one-column records to round-trip the distinction.
- Standalone Hop 2.20.0 ran the exported `NullAndEmpty.hpl` with the reader jar on its classpath. All five CSV outputs matched the Spark CLI run. Two Python comparator tests passed, and the CLI reported a mismatch when an unquoted NULL was changed to a quoted empty string.
- The final `mvn clean verify` on 10 December 2026 with `ETL_VERIFY_PG=1` passed in 12 minutes 30 seconds. All 36 tests passed with zero failures, errors, or skips. This included 13 compiler tests, two backend smoke tests, and 21 integration tests. The PostgreSQL cases ran against a disposable PostgreSQL 17.7 server, which stopped after the run.
- Both backends passed regression checks for empty literals, string functions, filtering, mapping, joins, grouping, distinct, aggregates, CSV round trips, and PostgreSQL reads and writes. The checks included empty-search `REPLACE` on Unicode text and insertion of empty text into a `NOT NULL` column.

## Milestone 3 Batch 2 data integration and lookup

| Item | Implementation |
| --- | --- |
| TRN-02 | `LEFT JOIN` preserves all left rows, including NULL keys, and supplies NULL right-side values when unmatched. Composite keys reuse lossless conversion and duplicate matches retain their multiplicity. Plain `JOIN` remains an inner equijoin. |
| TRN-01 | `LOOKUP source WITH reference ON (source_key TO reference_key, ...) RETURN column AS alias, ...` appends selected reference columns. The compiler checks the keys, source columns, reference columns, aliases, and name conflicts. |
| TRN-03 | Unmatched lookup rows default to `KEEP` and can use `DROP` or `FAIL`. Duplicate matching rows default to `FAIL`. `FIRST BY` selects by an explicitly chosen numeric or temporal rank, with NULLs last and an error for a tie at the winning rank. |

The typed plan records the join kind and lookup policies. Both engines reduce the reference dataset to at most one candidate per normalized key before matching. Hop uses native sorts, Group By, Merge Join, and checked expressions. Spark uses DataFrame aggregation, a ranking window when requested, and a checked join result. The match count identifies both duplicate candidates and unmatched source rows, even when every returned column is NULL.

| Batch 2 files | Changes |
| --- | --- |
| Compiler and CLI | Updated `EtlDsl.g4`, `Ast.java`, `Plan.java`, `AstParser.java`, `EtlCompiler.java`, and `Etl.java`. |
| Execution and tests | Updated `HopPipelineBuilder.java`, `HopExpressions.java`, `SparkBackend.java`, `EtlCompilerTest.java`, and `PipelineIT.java`. |
| Examples and docs | Added `left-join.etl`, `lookup.etl`, `lookup-drop.etl`, `lookup-fail-unmatched.etl`, `lookup-fail-duplicate.etl`, `lookup-orders.csv`, and `lookup-accounts.csv`. Updated `README.md` and `PROGRESS.md`. |

## Milestone 3 Batch 3 dataset operations

| Item | Implementation |
| --- | --- |
| TRN-07 | `DEDUPLICATE` preserves the input schema, groups one or more keys, and retains the row selected by explicit ordering. NULL sorts last. Identical rows can tie, while a tie between distinct winning rows fails. |
| TRN-08 | `UNION` and `UNION ALL` align exact column names in first-input order and use lossless common types. `UNION` removes whole-row duplicates after widening. |

Both backends reuse whole-row distinct and the lookup selection stages to resolve deduplication ranks. The compiler lowers union alignment to typed projections. Hop combines the aligned row streams in Select Values, while Spark uses DataFrame union.

Focused verification passed before Batch 4 work began. Maven ran 16 compiler tests, two backend smoke tests, and two focused integration tests with zero failures, errors, or skips. Both backends agreed on composite and NULL keys, Unicode rank ordering, duplicate counts, winning-tie failures, empty inputs, reordered schemas, and exact decimal and timestamp widening.

## Milestone 3 Batch 4 advanced transformations

| Item | Implementation |
| --- | --- |
| TRN-09 | `MIN`, `MAX`, `ABS`, `ROUND`, `FLOOR`, and `CEIL` use the existing aggregate and expression plan, preserve applicable types and decimal precision, and report overflow. |
| TRN-10 | Calendar and clock extraction, signed date and timestamp shifts, and interval differences use JDK local-calendar operations with explicit units and microsecond precision. |
| TRN-11 | `SORT` defines multi-column order with NULL last. `LIMIT` restricts rows and preserves the order of the immediately preceding sort for CSV output. |

Both backends share the numeric and temporal scalar implementation. Hop keeps native Group By and Sort Rows and uses its Java Class transform for the row limit. Spark uses DataFrame aggregates, ordering, and limit. The export includes the scalar runtime alongside its CSV reader.

| Batches 3 and 4 files | Changes |
| --- | --- |
| Compiler and CLI | Updated `EtlDsl.g4`, `Ast.java`, `AstParser.java`, `Plan.java`, `EtlCompiler.java`, and `Etl.java`. |
| Execution | Added `ScalarValues.java`. Updated `HopBackend.java`, `HopExpressions.java`, `HopPipelineBuilder.java`, and `SparkBackend.java`. |
| Tests | Updated `EtlCompilerTest.java` and `PipelineIT.java`. |
| Examples and docs | Added `dataset-operations.etl` and `advanced-transformations.etl` using existing datasets. Updated `README.md` and `PROGRESS.md`. |

Standalone Hop 2.20.0 ran the exported `AdvancedTransformations.hpl` with the runtime jar and returned transactions `103` and `105` in order.

Focused Batch 4 verification passed for numeric and temporal functions, leap-day and microsecond arithmetic, ordered selection, NULL propagation, and empty aggregates. The targeted overflow rerun passed for integer, decimal, date, and timestamp boundaries on both backends.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 10 December 2026 in 17 minutes 25 seconds. All 48 tests passed, with 18 compiler tests, two backend smoke tests, and 28 integration tests. There were zero failures, errors, or skips. The disposable PostgreSQL 17.7 instance stopped after verification. This completes the 11 mandatory Milestone 3 tasks.

## Milestone 4 Batch 1 declarative validation

| Item | Implementation |
| --- | --- |
| DQ-01 | `VALIDATE` applies named `CHECK` rules using the typed expression plan. A result of FALSE or NULL fails execution with distinct diagnostics. All rule kinds accept an optional `MESSAGE`. |
| DQ-05 | `REQUIRED` distinguishes NULL, empty text, and whitespace-only text. `UNIQUE` validates single or composite key tuples, including repeated NULL keys, without removing records. |

The plan keeps the original schema and stores rules as distinct typed checks. Hop uses expression transforms and a streaming adjacent-key check after a native sort. Spark uses checked row predicates and a per-key partition count. The validation stage is materialized in Spark so downstream operations cannot bypass it. Both engines preserve successful rows.

Focused verification passed on both backends. It covered valid rules, schema and row preservation, empty input, NULL and empty text keys, duplicate tuples, Unicode whitespace, and failures before a downstream filter and zero limit. The manual examples produced matching CSVs with four rows. Both backends returned exit code `1` with the expected diagnostics for required-field, range-check, and uniqueness failures. Standalone Hop 2.20.0 ran the exported `ValidateTransactions.hpl` and wrote the four expected rows.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 11 December 2026 in 12 minutes 30 seconds. All 51 tests passed, including 19 compiler tests, two backend smoke tests, and 30 integration tests, with zero failures, errors, or skips. The PostgreSQL cases ran on both backends, including validation of a dataset with an inferred PostgreSQL schema. The temporary PostgreSQL 17.7 server stopped after verification.

| Batch 1 files | Changes |
| --- | --- |
| Compiler and CLI | Updated `EtlDsl.g4`, `Ast.java`, `AstParser.java`, `Plan.java`, `EtlCompiler.java`, and `Etl.java`. |
| Execution and tests | Updated `HopExpressions.java`, `HopPipelineBuilder.java`, `SparkBackend.java`, `EtlCompilerTest.java`, and `PipelineIT.java`. |
| Examples and docs | Added `validation.etl` and `validation-failure.etl` using the existing transaction fixture. Updated `README.md` and `PROGRESS.md`. |

## Milestone 4 Batch 2 row-level error handling

| Item | Implementation |
| --- | --- |
| DQ-02 | CSV source conversion and selected casts use shared checked conversions with explicit categories. Validation classifies rule failures. Structural input, I/O, database, compiler, and unrelated expression errors retain strict handling. |
| DQ-03 | The typed plan supports FAIL, SKIP, and REJECT. FAIL is the default. The first failing rule or conversion is recorded for each row under SKIP or REJECT. Every duplicate member fails UNIQUE, using keys from the entire stage input. |
| DQ-04 | A rejected dataset references its owning stage and contains the original input plus five text diagnostic columns. CSV source rejects retain raw text. Rejected datasets participate in normal transforms and outputs. |

Hop classifies rows in native pipeline transforms and gives each consumer a draining sort before branching. Spark materializes each classified dataset before filtering it into accepted and rejected rows. Both views use the same classification, including when they feed blocking transforms.

The REJECT example produced the same two accepted rows, four conversion errors, and six validation errors on Hop and Spark. Standalone Hop 2.20.0 ran the compiled `QualityReject.hpl` with the exported runtime jars and matched all three Spark CSV outputs, including a run with a numeric format on the CSV amount column. A larger Hop pipeline joined 12,025 accepted and rejected pairs through the same classification stage.

A separate cross-backend check matched the accepted and rejected CSVs for formatted dates, invalid booleans, and timestamp-to-date precision loss. The rejected timestamp rows retained their original microseconds.

The test runner requests UTF-8 output and preserves the subprocess exit status when native diagnostics contain non-UTF-8 bytes. This corrected a Windows log decoding error in the formatted CAST integration test.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 11 December 2026 in 12 minutes 45 seconds. All 57 tests passed, including 20 compiler tests, two backend smoke tests, and 35 integration tests, with zero failures, errors, or skips. The PostgreSQL rejection test loaded raw values and diagnostic columns through both Hop and Spark. The temporary PostgreSQL 17.7 server stopped after verification.

## Milestone 4 Batch 3 quality monitoring

The typed plan now carries stage-level count and percentage thresholds and named quality report datasets. Both backends aggregate the original row classifications. Hop gates threshold-dependent branches with a buffering Group By transform, and Spark checks the materialized classification before writing outputs. Exact threshold comparisons are independent of percentage rounding in reports.

The Batch 3 focused `mvn verify` on 11 December 2026 passed in 2 minutes 29 seconds. It ran 21 compiler tests, two backend smoke tests, and three monitoring integration tests with zero failures, errors, or skips. The monitoring tests ran both backends and covered thresholds, exact percentage boundaries, stage-level reporting, and empty and all-invalid inputs.

## Milestone 4 Batch 4 dataset profiling

The typed `PROFILE` stage accepts all or selected columns. Both adapters calculate exact counts and supported extrema and averages in one native aggregate. A fixed report schema keeps mixed-type statistics in canonical text without reducing precision.

The focused Batch 4 run with PostgreSQL enabled passed on 11 December 2026 in 1 minute 41 seconds. It ran 22 compiler tests, two backend smoke tests, and three integration tests with zero failures, errors, or skips. Both adapters produced exact profiles and loaded the monitoring and profiling reports into PostgreSQL. The database test confirmed that threshold failures added no rows to either dependent destination.

The focused PostgreSQL rerun verified the additional guard for outputs that combine a gated stream with other inputs. Standalone Hop 2.20.0 matched all five nonempty monitoring and profiling CSVs produced by Spark. An exported pipeline with an exceeded threshold and a UNION exited with code 1 and preserved an existing dependent CSV.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 11 December 2026 in 14 minutes 29 seconds. All 64 tests passed, including 22 compiler tests, two backend smoke tests, and 40 integration tests, with zero failures, errors, or skips. The temporary PostgreSQL 17.7 server stopped after verification. This completes all eight Milestone 4 data quality tasks.

## Milestone 5 Batch 1 loading modes and transaction safety

| Item | Implementation |
| --- | --- |
| LOAD-01 | PostgreSQL outputs accept MODE APPEND or OVERWRITE with either ordering of MODE and MAP. APPEND is the default. OVERWRITE deletes and inserts in a single transaction using the existing table. |
| LOAD-03 | Both backends stage typed rows in a connection-local temporary table and acquire the destination lock before final publication. Existing compatibility checks run during loading. Final statement and commit failures roll back the destination transaction. |
| LOAD-04 | CSV publication uses an atomic move and emits a header for successful empty results. Native Hop finalizes staged outputs after pipeline completion. Spark publishes each completed result in output order. |

The focused PostgreSQL-enabled `mvn verify` passed on 11 December 2026 in 4 minutes 54 seconds. It ran 23 compiler tests, two backend smoke tests, and five integration tests with zero failures, errors, or skips. Coverage included destination objects and defaults, repeated and empty loads, rollback on deferred constraints at commit, preservation of existing outputs on upstream failures, and two concurrent overwrites observed waiting at the destination lock.

Standalone Hop 2.20.0 verified APPEND, OVERWRITE, empty OVERWRITE, a header-only CSV, and preservation of old CSV and PostgreSQL data after upstream failure. A CHECK violation exited with code 1 and preserved existing rows. The focused standalone rerun confirmed that Hop logs the constraint and destination before returning.

The first full run passed 43 of 44 integration tests. The remaining assertion checked that mapped column names appear in the Hop export. The native Select Values step now exposes the destination names. The focused PostgreSQL rerun verified both the export and the mapped rows on both backends.

Final `mvn verify` with `ETL_VERIFY_PG=1` passed on 11 December 2026 in 22 minutes 7 seconds. All 69 tests passed, including 23 compiler tests, two backend smoke tests, and 44 integration tests, with zero failures, errors, or skips. This includes rollback after suppressed INSERT and DELETE operations and rechecking the native mapping export. The temporary PostgreSQL 17.7 server stopped after verification.

## Milestone 5 Batch 2 PostgreSQL UPSERT

The typed output plan carries mapped destination keys. The shared PostgreSQL loader checks the live unique indexes, stages rows with the destination types and collations, and rejects NULL or duplicate keys before publication. INSERT ON CONFLICT updates mapped non-key columns or leaves an existing key-only row alone.

The focused PostgreSQL-enabled verification passed on 11 December 2026 in 3 minutes 3 seconds. It ran 24 compiler tests, two backend smoke tests, and six integration tests with zero failures, errors, or skips. The selected integration tests covered UPSERT and the existing APPEND, OVERWRITE, mapping, and transactional rollback paths.

Standalone Hop 2.20.0 ran the exported `UpsertOrders.hpl` twice, keeping the six expected rows and preserving omitted notes. An exported pipeline with a CHECK violation exited with code 1, preserved all six rows, and left no staging table.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 11 December 2026 in 16 minutes 47 seconds. All 73 tests passed, including 24 compiler tests, two backend smoke tests, and 47 integration tests, with zero failures, errors, or skips. The temporary PostgreSQL 17.7 server stopped after verification.

## Milestone 5 Batch 3A destination management and constraints

The output plan carries an opt-in creation flag. The shared PostgreSQL loader plans a missing table without issuing DDL, stages rows with the proposed types, and creates the table when publishing the completed input under the destination lock. Creation and loading share one transaction. Validation distinguishes generated expressions, identity columns, NOT NULL requirements, and existing UPSERT uniqueness checks. PostgreSQL remains the authority for data-dependent constraints and supplies SQLSTATE diagnostics.

The first focused PostgreSQL-enabled run passed on 12 December 2026 in 3 minutes 47 seconds. It included 25 compiler tests, two backend smoke tests, and nine integration tests with zero failures, errors, or skips. The selected tests covered all loading modes, schema and object preservation, rollback of table creation, read-only validation, and two concurrent loaders reaching the same missing table.

The focused schema rerun passed the mixed-case mapping and proposed-schema checks. Standalone Hop 2.20.0 validated the proposed output without creating it, then created the table with the expected numeric type and primary key and loaded the five order IDs twice. A second export hit a PostgreSQL index-size violation during INSERT, reported SQLSTATE 54000, and left both the destination and staging table absent.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 12 December 2026 in 17 minutes 52 seconds. All 78 tests passed, including 25 compiler tests, two backend smoke tests, and 51 integration tests, with zero failures, errors, or skips. The temporary PostgreSQL 17.7 server stopped after verification.

## Milestone 5 Batch 3B configurable PostgreSQL batch loading

LOAD-07 carries the effective `BATCH SIZE` through the typed output plan, PostgreSQL mapping, and native Hop export. The shared JDBC loader submits groups to the existing temporary staging table and flushes the final partial group. The default is 512 rows and the supported range is 1 to 10,000. Publication still commits once per destination, including table creation and the final write. `examples/batch-orders.etl` demonstrates a five-row UPSERT with a batch size of two.

The focused PostgreSQL 17.7 run passed on 12 December 2026 in 2 minutes 53 seconds. It included 26 compiler tests, two backend smoke tests, and seven integration tests, with zero failures, errors, or skips. Both backends passed the default, one-row, multi-batch, oversized, and empty-input cases and preserved the original row after an overwrite failed its PostgreSQL CHECK constraint. The focused run also covered existing mapping, loading modes, table creation, and transaction rollback.

Standalone Hop 2.20.0 ran the exported `BatchOrders.hpl` twice, keeping the five expected orders. JDBC traces showed groups of two, two, and one with one commit per run. A separate export failed its destination CHECK after submitting the same groups, rolled back, and preserved the existing row.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 12 December 2026 in 18 minutes 10 seconds. All 81 tests passed, including 26 compiler tests, two backend smoke tests, and 53 integration tests, with zero failures, errors, or skips. The disposable PostgreSQL 17.7 server stopped after verification. This completes the seven planned Milestone 5 tasks.

## Milestone 6 Batch 1 flexible CSV configuration

SRC-01 carries validated delimiter, header, and Java charset options on the CSV endpoint. Inference and execution share Commons CSV. Both sinks use the staged CSV writer for encoding and atomic publication. SRC-02 recognizes exact, unquoted NULL markers before inference and conversion while keeping the original decoded fields for source conversion rejections. Native Hop exports contain the same options.

The focused runs passed 27 compiler tests, two backend smoke tests, and all eight selected integration cases across the runs. Coverage included both new options, localized conversions, existing inference and NULL behavior, data quality and rejection records, and preservation of destination files after late input and output failures. The legacy-encoding assertions use Java charset decoders to check the actual file bytes.

Standalone Hop 2.20.0 ran the exported `FlexibleCsv.hpl`. The headerless Windows-1250 TSV matched Spark byte-for-byte, and Hop and Spark produced identical UTF-8 round trips. The fixture preserved the quoted NULL marker and the empty name. A separate export rejected an unencodable US-ASCII value and retained the previous output bytes.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 12 December 2026 in 19 minutes 58 seconds. All 86 tests passed, including 27 compiler tests, two backend smoke tests, and 57 integration tests, with zero failures, errors, or skips. The disposable PostgreSQL 17.7 server stopped after verification.

## Milestone 6 Batch 2 parameters and named PostgreSQL connections

SRC-03 binds typed parameter defaults and CLI overrides to ordinary plan literals before schema inference. Connector locations use the same path and table checks as literal locations. The focused `mvn verify` checkpoint on 12 December 2026 passed 28 compiler tests, two backend smoke tests, and one integration test with zero failures, errors, or skips in 47.873 seconds. The integration case exercised validation, explanation, native export, and execution on Hop and Spark, including spaces and literal quotes. This checkpoint preceded SRC-04 implementation.

SRC-04 attaches named PostgreSQL connection references to endpoints and resolves them per database operation. Destination preparation reuses one metadata connection per route and the established transactional loader. Hop metadata stores environment-variable references. Named native Hop reads use a streaming JDBC transform so the same property checks and literal credential handling apply in standalone runs.

The focused PostgreSQL-enabled `mvn verify` passed 29 compiler tests, two backend smoke tests, and six integration tests in 3 minutes 4 seconds. The named-connection test used two disposable databases and checked inference, read-only validation, mapped APPEND and OVERWRITE, UPSERT, creation, batch size, rollback, and secret-free exports and diagnostics. The selected regressions covered default PostgreSQL connectivity and loading, CSV options, inference, and localized conversion.

Standalone Hop 2.20.0 ran an export compiled with overridden table names and a cutoff of 190 and placed IDs `101` and `102` in the named archive database. Removing the target password caused a failure and preserved both rows. A separate disposable server using SCRAM authenticated the standalone run and returned SQLSTATE 28P01 for an incorrect password without leaking its value. Compiler tests also verified that invalid password declarations omit the submitted text.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on 12 December 2026 in 20 minutes 45 seconds. All 90 tests passed, including 29 compiler tests, two backend smoke tests, and 59 integration tests, with zero failures, errors, or skips. The disposable PostgreSQL 17.7 server stopped after verification.

## Milestone 6 Batch 3A JSON sources

The source portion of SRC-05 adds a JSON endpoint and a shared Gson streaming reader for flat UTF-8 arrays. Inference reuses the scalar type accumulator and scans all records. The connector keeps exact number text and shares checked conversions, source rejection metadata, and threshold enforcement. Spark and the native Hop graph consume the same classified records.

The focused PostgreSQL 17.7 `mvn verify` run passed 30 compiler tests, two backend smoke tests, and ten integration tests in 4 minutes 22 seconds with zero failures, errors, or skips. The selected cases covered the JSON connector, protected destinations, CSV regressions, parameter resolution, type conversion, and data quality.

The native JSON export included Gson. Standalone Hop 2.20.0 produced the same four rows as Spark. Its REJECT export preserved the raw fields for ID `102` and reported string truncation. A separate run encountered nested JSON and kept the prior CSV bytes intact.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 finished successfully on 12 December 2026 at 21:08 CET in 41 minutes 57 seconds. The Maven log and test reports confirm 96 passing tests, including 30 compiler tests, two backend smoke tests, and 64 integration tests, with zero failures, errors, or skips. The JSON-to-PostgreSQL test ran on both backends. The disposable server shut down after verification. The existing run was confirmed on 13 December 2026 against the latest implementation and reused.

Batch 3A completed the JSON source portion of SRC-05.

## Milestone 6 Batch 3B JSON destinations

The typed output plan now accepts JSON paths and parameters. Hop and Spark stream typed rows through the same Gson writer, and CSV and JSON share the sibling-file staging and atomic move. JSON output uses schema property order, writes NULL explicitly, and publishes successful empty arrays.

The focused PostgreSQL-enabled `mvn verify` on 13 December 2026 passed 31 compiler tests, two backend smoke tests, and eight integration tests in 2 minutes 31 seconds, with zero failures, errors, or skips. The selected cases checked exact typed round trips, sorting and limits, PostgreSQL input, quality outputs, file preservation and cleanup, and the CSV, parameter, and JSON-source regressions. The log is `.tooling/json3b-focused.log`.

Standalone Hop 2.20.0 ran a CSV-to-JSON export with the bundled Gson jar. It wrote the five orders in sorted ID order, kept the existing JSON after an upstream conversion failure, replaced it with `[]` after a successful empty run, and removed the temporary files. Its log is `.tooling/json3b-native.log`. Before the full run, the example also successfully round-tripped Spark's JSON through Hop to CSV. The full PostgreSQL-enabled run logs to `.tooling/json3b-final.log`.

The final `mvn clean verify` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 passed on 13 December 2026 in 24 minutes 46 seconds. All 102 tests passed, including 31 compiler tests, two backend smoke tests, and 69 integration tests, with zero failures, errors, or skips. The disposable server shut down after verification. This completes Batch 3B and the source and destination portions of SRC-05.

## Milestone 6 Batch 4A PostgreSQL query sources

SRC-06 implements `SOURCE … FROM POSTGRESQL QUERY "…"` with default or named connection routing. The intermediate plan stores the query literal and connection reference. Compilation checks the SQL form, and JDBC describes the result without extracting rows for inference. Hop, standalone Hop, and Spark use the same bounded JDBC reader and typed conversions. PostgreSQL enforces a read-only transaction for both inspection and extraction. Applications should use a least-privilege read role for query sources. `examples/postgres-query.etl` demonstrates aliases, filtering, inference, and exact decimal and NULL preservation in CSV and JSON.

On 13 December 2026, the initial focused run passed 33 compiler tests, two backend smoke tests, and seven of eight selected PostgreSQL integration tests. The remaining test supplied `--artifacts` twice and stopped before running its extraction checks. The corrected test passed on both backends in the focused retry. Logs are `.tooling/query4a-focused.log` and `.tooling/query4a-focused-retry.log`.

Standalone Hop 2.20.0 ran a named query from the exported `PostgresQuery.hpl` with the bundled JDBC driver. Both files preserved the exact decimal, empty string and NULL. A separate export failed with SQLSTATE 25006 when a function tried to write and preserved its existing CSV, JSON, and PostgreSQL targets. The exports retained the named environment reference and contained no password value. The log is `.tooling/query4a-native.log`.

The PostgreSQL trace in `.tooling/query4a-metadata-trace.log` confirms that inference executes `SET TRANSACTION READ ONLY` before the driver parses the result shape. The trace contains no execution of the user query.

Final `mvn clean verify` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7 passed on 13 December 2026 at 13:35 CET. Maven took 25 minutes 52 seconds. All 107 tests passed, including 33 compiler tests, two backend smoke tests, and 72 integration tests, with zero failures, errors, or skips. The Maven log is `.tooling/query4a-final.log`. The disposable PostgreSQL instance shut down cleanly after verification. This completes SRC-06 and Milestone 6 Batch 4A.

## Milestone 6 Batch 4B multiple-file and directory inputs

The file discovery and compiler changes are in place for SRC-07. The plan distinguishes literal paths, file-name patterns, and explicit directories. One selection per invocation supplies schema inference and execution, with stable file-name order, hard-link deduplication, and checks for file outputs inside their own input selection.

The shared sequential reader now opens one CSV or JSON file at a time for Hop and Spark. It preserves the existing record classification fields and includes the path and per-file record number in conversion errors. Hop exports embed the selected absolute paths. The implementation built successfully in `.tooling/files4b-build.log`.

On 13 December 2026, the focused PostgreSQL-enabled `mvn verify` passed 35 compiler tests, two backend smoke tests, and ten integration tests in 8 minutes 10 seconds, with zero failures, errors, or skips. The selected tests covered CSV and JSON extraction, checked conversions, quality policies, destination safety, and the existing parameter and connector regressions. The log is `.tooling/files4b-focused.log`.

Standalone Hop 2.20.0 read both formats in the example, preserving exact decimals, NULLs, empty text, and spaces. Invalid files added after export were ignored. A malformed record in the second selected JSON file produced a file-specific error and left the existing CSV and JSON outputs unchanged. The log is `.tooling/files4b-native.log`.

Final `mvn clean verify` started at 14:16 CET on 13 December 2026 using `.tooling/verify-files4b.ps1 full` with `ETL_VERIFY_PG=1` and PostgreSQL 17.7. It finished at 15:09 CET in 53 minutes 5 seconds. All 113 tests passed, including 35 compiler tests, two backend smoke tests, and 76 integration tests, with zero failures, errors, or skips. All seven reactor modules succeeded. The log and matching Surefire and Failsafe reports cover the current implementation, so the existing result was reused. The disposable server shut down after verification. The Maven and database logs are `.tooling/files4b-final.log` and `.tooling/files4b-postgres.log`. This completes SRC-07 and Batch 4B.

## Milestone 6 completion

All seven planned tasks are complete and covered by the final PostgreSQL-enabled regression suite.

| Task | Implemented capability |
| --- | --- |
| SRC-01 | Configurable CSV delimiters, headers, and encoding |
| SRC-02 | Configurable CSV NULL markers |
| SRC-03 | Reusable pipeline parameters |
| SRC-04 | Named PostgreSQL connections |
| SRC-05 | JSON sources and destinations |
| SRC-06 | PostgreSQL query-based sources |
| SRC-07 | Multiple-file and directory inputs |

SRC-08, SRC-09, SRC-10, and SRC-11 remain deferred. Excel, REST APIs, Parquet, additional database engines, and remote storage remain deferred. Recursive discovery, compressed-file extraction, file watching, incremental processing, nested JSON, and JSON Lines also remain deferred.

## Milestone 7 Batch 1 validation and security

The UX-01 focused reactor passed on 14 December 2026. Its CLI test verified syntax and semantic positions, available datasets and columns, guidance, configuration exit codes, and an opt-in technical trace. See `.tooling/ux1-focused.log` and `.tooling/ux1-focused.exit`.

The UX-06 focused reactor passed on 14 December 2026. Both backends accepted the same compiled plan in `validate` and `explain`. Spark native export was rejected before execution or artifact creation, Hop export succeeded, and the test distinguished missing backend libraries from unsupported capabilities. See `.tooling/ux6-focused.log` and `.tooling/ux6-focused.exit`.

The UX-08 focused reactor passed on 14 December 2026 with PostgreSQL 17.7 and SCRAM authentication. All 46 tests passed, including 35 compiler tests, two backend smoke tests, and nine selected integration tests. It covered redaction in explanation, diagnostics, debug traces, and Hop artifacts, and it verified missing or incorrect credentials and destination preservation. Parameter, quality, query, named-connection, and transaction regressions also passed. See `.tooling/ux8-focused.log` and `.tooling/ux8-focused.exit`.

Standalone Hop 2.20.0 authenticated using the exported named environment references and loaded IDs 101 and 102 through UPSERT. Removing the target password caused execution to fail and preserved both rows. The artifacts and logs contained no password values. See `.tooling/ux8-native.log`.

Final regression started on 14 December 2026 at 13:47:44 CET in independent PowerShell process 30508. The command `.\.tooling\verify-ux7.ps1 full` ran offline `mvn clean verify` with `ETL_VERIFY_PG=1` on disposable SCRAM-authenticated PostgreSQL 17.7. Maven finished at 14:33:41 CET in 45 minutes 53 seconds. All 117 tests passed, including 35 compiler tests, two backend smoke tests, and 80 integration tests, with zero failures, errors, or skips. All seven reactor modules succeeded. The launcher shut down PostgreSQL and recorded exit code `0` in `.tooling/ux7-final.exit`. The Maven log is `.tooling/ux7-final.log`, the server log is `.tooling/ux7-final-postgres.log`, and the launcher logs are `.tooling/ux7-final-launcher.log` and `.tooling/ux7-final-launcher.err.log`.

UX-01, UX-06, and UX-08 are complete. This closes Milestone 7 Batch 1.

## Milestone 7 Batch 2 pipeline usability

Batch 2 covers UX-03, UX-02, and UX-04. The final planned batch combines application packaging, pipeline visualization, and backend consistency (UX-07, UX-13, and UX-05). UX-09 uses `validate` and `validate --check-destinations`. UX-10, UX-11, UX-12, and UX-14 are deferred.

The UX-03 checkpoint passed on 14 December 2026. `schema <pipeline> [--dataset <name>]` reports the ordered fields of declared datasets from the compiled plan, including inferred and overridden schemas, rejected rows, and quality reports. The changes are in `Etl.java`, `etl.ps1`, and `PipelineIT.java`. The focused `mvn verify -Dit.test=PipelineIT#inspectsCompiledSchemasWithoutAccessingDestinations` run passed 35 compiler tests, two backend smoke tests, and one integration test. See `.tooling/ux3-focused.log` and `.tooling/ux3-focused.exit`. Preview, execution summaries, and final verification follow.

The UX-02 checkpoint passed on 14 December 2026. `preview <pipeline> --dataset <name> --backend hop|spark [--limit N]` executes the selected branch with its existing quality checks and no destinations. The backend API and `ExecutionContext.java` select the branch. `HopBackend.java`, `HopPipelineBuilder.java`, and `SparkBackend.java` reuse native execution; `Etl.java`, `PreviewTable.java`, and `etl.ps1` expose the command. The focused PostgreSQL-enabled `mvn verify` selected `previewsTypedBranchesAndQualityWithoutPublishing` and `previewsPostgresQueriesAndSchemasWithoutCreatingOrChangingTables`. All 39 tests passed in 3 minutes 21 seconds with zero failures, errors, or skips. See `.tooling/ux2-focused.log` and `.tooling/ux2-focused.exit`. Execution summaries and final verification follow.

The UX-04 checkpoint passed on 14 December 2026. `run <pipeline> --backend hop|spark` reports elapsed backend execution time, measured source and stage rows, quality counts, and each destination's publication outcome. `ExecutionSummary.java`, `DestinationStage.java`, and `Backend.java` define the shared metrics. The Hop builder and both backends record measurements during existing execution and publication. `RunSummary.java` and `Etl.java` render the CLI summary. The focused PostgreSQL-enabled `mvn verify` in `.tooling/verify-ux-b2.ps1 focused` passed 35 compiler tests, two backend smoke tests, and seven selected integration tests in 6 minutes 15 seconds, with zero failures, errors, or skips. The selection covers the new summary cases plus query, diagnostics, JSON, and destination-safety regressions. See `.tooling/ux4-focused.log` and `.tooling/ux4-focused.exit`.

The PowerShell preview command displayed two CSV source records on each backend in `.tooling/ux2-launcher-preview.log`. Standalone Hop 2.20.0 ran the exported named-connection pipeline on SCRAM-authenticated PostgreSQL, UPSERTed IDs 101 and 102, and preserved both rows when its target password was missing. The native artifacts and logs contained no password values. See `.tooling/ux-b2-native.log`.

Final regression started on 14 December 2026 at 20:09:52 CET in independent PowerShell process 17052. The command `.\.tooling\verify-ux-b2.ps1 full` ran offline `mvn clean verify` with `ETL_VERIFY_PG=1` on disposable SCRAM-authenticated PostgreSQL 17.7. The resumed session found that run active and reused it. Maven finished at 21:00:50 CET in 50 minutes 50 seconds. All seven reactor modules succeeded. The fresh reports cover the current implementation and confirm 122 passing tests, including 35 compiler tests, two backend smoke tests, and 85 integration tests, with zero failures, errors, or skips. The launcher shut down PostgreSQL and recorded exit code `0`. See `.tooling/ux-b2-final.log`, `.tooling/ux-b2-final.exit`, and `.tooling/ux-b2-final-postgres.log`. Launcher output is in `.tooling/ux-b2-final-launcher.log` and `.tooling/ux-b2-final-launcher.err.log`.

UX-02, UX-03, and UX-04 are complete. This closes Milestone 7 Batch 2.

## Milestone 7 Batch 3 packaging, visualization, and consistency

The final implementation batch combines UX-13 visualization, UX-07 packaging, and UX-05 backend consistency. UX-09 uses `validate` and `validate --check-destinations`. UX-10, UX-11, UX-12, and UX-14 remain deferred.

### UX-13 visualization checkpoint

The UX-13 focused verification passed on 15 December 2026. `visualize <pipeline> --output <html>` writes a deterministic, standalone SVG graph and compiled schema details. `PipelineGraph.java` projects the typed IR into a reusable model. `GraphHtml.java` renders escaped text with no external assets, `Etl.java` and `etl.ps1` expose the command, and `ExecutionContext.java` guards and atomically publishes the visualization. `GraphHtmlTest.java` and `PipelineIT.java` verify escaping, dependency edges, quality branches, credential omission, deterministic output, invalid DSL, and destination preservation. The focused `mvn verify -Dit.test=PipelineIT#visualizesCompiledBranchesWithoutExecutionOrCredentialDisclosure` run succeeded in 52.741 seconds. See `.tooling/ux13-focused.log` and `.tooling/ux13-focused.exit`.

### UX-07 distribution checkpoint

The archive `output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip` was produced with `pwsh -NoProfile -File .\package.ps1` using the local Maven cache. The build reuses the Maven runtime libraries, shares byte-identical JARs, and keeps separate Hop and Spark classpaths. The archive includes Java 21 launchers in `packaging/bin`, the packaged README, JVM options, selected examples and datasets, and original dependency JARs with their license and notice texts indexed in `LICENSES`. `.gitattributes` keeps the POSIX launcher in LF format.

`pwsh -NoProfile -File .\packaging\verify.ps1 -Archive output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip -Postgres` passed against PostgreSQL 17.7 from an extracted installation and unrelated working directory under the system temp directory. The test excluded Maven from PATH and used paths with spaces. It verified all seven commands, exact results from both engines, a named PostgreSQL connection, a typed parameter, native export, and credential redaction. The original smoke run exposed Spark's double-escaping of spaces in CSV staging. `SparkBackend.java` now passes a native filesystem path to the text writer so Hadoop handles its own escaping. The rebuilt archive passed the same smoke checks. Git Bash accepted the POSIX launcher's syntax. Runtime checks ran on Windows.

The build is recorded in `.tooling/ux07-package-rebuild.log`. The extracted-package check is recorded in `.tooling/ux07-extracted.log`, `.tooling/ux07-extracted-launcher.log`, and `.tooling/ux07-extracted.exit` (0).

At Milestone 7 closeout, the ZIP was checked against that clean build. All compiled classes and resources in the five application JARs matched, including `SparkBackend.class`. The runtime dependency JARs, launchers, JVM configuration, and packaged README also matched. That build's SHA-256 was `467ae2d98cabaa082b9b93177e335933a1eed25211e10e2acd98a24864d3d5f4`.

### UX-05 consistency verification

`PipelineIT.java` adds a receipt reconciliation scenario with parameterized CSV input, a named PostgreSQL query, lossless lookup keys, rejected records, quality metrics, profiling, exact CSV and JSON output, and a transactional UPSERT. The fixture uses paths containing spaces and a percent sign. The [consistency report](BACKEND-CONSISTENCY.md) lists the expected results and failure scenarios.

`.\.tooling\verify-ux-b3.ps1 focused` started on 15 December 2026 at 01:37:33 CET in process 21984. The Maven portion passed all 47 tests in 7 minutes 40 seconds. This includes 35 compiler, two backend smoke, one CLI, and nine integration tests with PostgreSQL 17.7 and SCRAM. All seven reactor modules succeeded with zero failures, errors, or skips. See `.tooling/ux05-focused.log` and the saved `.tooling/ux05-focused-tests.xml`.

Standalone Hop 2.20.0 and both CLI engines produced the two expected revenue rows. The initial native harness used an extra newline before the invalid value and classified the blank record as malformed CSV. The focused launcher consequently recorded exit 1 after Maven had succeeded. After correcting that fixture, the failure check reused the successful export and output. All three invocations returned 1 for the invalid INTEGER and preserved the published CSV byte for byte. See `.tooling/ux05-native.log` for success and `.tooling/ux05-native-failure-recheck.log` and `.tooling/ux05-native-failure-recheck.exit` (0) for the corrected failure scenario.

#### Batch file inventory

- Graph and CLI changes are in `compiler-core/src/main/java/com/etldsl/ir/PipelineGraph.java`, `backend-api/src/main/java/com/etldsl/backend/ExecutionContext.java`, `cli/src/main/java/com/etldsl/cli/Etl.java`, `cli/src/main/java/com/etldsl/cli/GraphHtml.java`, `cli/pom.xml`, and `etl.ps1`.
- Packaging and runtime changes are in `.gitattributes`, `package.ps1`, `packaging/bin/etl`, `packaging/bin/etl.ps1`, `packaging/README.md`, `packaging/verify.ps1`, and `backend-spark/src/main/java/com/etldsl/spark/SparkBackend.java`.
- Tests and documentation are in `cli/src/test/java/com/etldsl/cli/GraphHtmlTest.java`, `integration-tests/src/test/java/com/etldsl/integration/PipelineIT.java`, `README.md`, `PROGRESS.md`, and `BACKEND-CONSISTENCY.md`.

### Final PostgreSQL regression

The independent launcher `.\.tooling\verify-ux-b3.ps1 full` ran offline `mvn clean verify` with `ETL_VERIFY_PG=1` against a disposable PostgreSQL 17.7 instance using SCRAM. PowerShell process **25300** started on **15 December 2026 at 01:47:36 CET**. Maven finished at **02:37:21 CET**, reporting a build duration of **49 minutes 38 seconds**. The launcher stopped PostgreSQL and recorded exit code **0**.

All seven reactor modules succeeded. Fresh Surefire and Failsafe reports confirm **125 passing tests**, including 35 compiler tests, two backend smoke tests, one CLI unit test, and 87 integration tests. There were **zero failures, errors, or skips**. The integration report includes the visualization case, the receipt reconciliation case with spaces and a percent sign in its CSV paths, live PostgreSQL reads and writes, and rollback and independent destination checks. The clean build contains the Spark staging fix verified in the ZIP.

The results are recorded in `.tooling/ux-b3-final.log` and `.tooling/ux-b3-final.exit`. Launcher output and errors are in `.tooling/ux-b3-final-launcher.log` and `.tooling/ux-b3-final-launcher.err.log`. The server log is `.tooling/ux-b3-final-postgres.log`. Maven wrote the unit and smoke reports under each module's `target/surefire-reports` and the integration report under `integration-tests/target/failsafe-reports`.

### Milestone 7 completion

Batch 3 and Milestone 7 are complete for all nine planned tasks.

| Task | Verified functionality |
| --- | --- |
| UX-01 | User-friendly diagnostics |
| UX-02 | Data preview |
| UX-03 | Schema inspection |
| UX-04 | Execution summaries |
| UX-05 | Backend consistency |
| UX-06 | Backend capability validation |
| UX-07 | Application packaging |
| UX-08 | Secure credential management |
| UX-13 | Pipeline visualization |

UX-09, UX-10, UX-11, UX-12, and UX-14 remain outside the completed scope. Existing `validate` and `validate --check-destinations` commands provide the essential validation checks associated with UX-09.

## Milestone 8 Batch 1 Spring Boot backend

ADV-07 adds `web-api` on Spring Boot 3.5.13 and Java 21. The Spring dependency set is local to the new module. The backend runtime JARs remain separate, with the compiler, backend API and PostgreSQL JDBC shared across the runtime loaders. The initial module build and dependency resolution completed successfully in `.tooling/adv07-dependencies.log`.

The CLI uses `PipelineApplication.java` for parsing, compilation, schema selection, preview and execution. Shared diagnostics and console filtering are in `FailureDetails.java` and `RedactedOutput.java`. The compiler's endpoint preflight lets the web service inspect bound paths before schema inference, using the existing file-selection matcher. Native Hop runtime failures now carry the throwable from the running pipeline for structured API diagnostics.

The web endpoints cover health, backend capabilities, workspace files, example source, validation, schemas, preview, graph and execution. The web module contains the controllers, response models, execution gate, workspace and database policy, and centralized errors. `web.ps1` starts the Java 21 application. See [the API reference](web-api/README.md) for request examples and local security boundaries.

The first PostgreSQL-enabled REST run exercised both engines and found two issues in failure verification. Hop clears the throwable from a log message after listeners return, so the adapter now captures it while the active pipeline emits the event. The API test checks Hop's native publication outcomes against the files on disk and asserts declaration-order outcomes on Spark. See `.tooling/adv07-focused.log` and the successful web-module results in `.tooling/adv07-combined.log`.

The focused web module passed one unit test and six HTTP integration tests with PostgreSQL 17.7 and SCRAM enabled. These covered both engines, exact typed previews, named PostgreSQL reads and commits, rollback, failure classifications, upstream isolation, a Windows directory alias to an external directory, credential redaction, request limits, allowed origins and the execution gate. The production Windows launcher started successfully and returned SQLSTATE `28P01` for an invalid named-connection password without exposing that password in responses or logs. See `.tooling/adv07-web-launcher-check.log`, `.tooling/adv07-web-server.log` and `.tooling/adv07-web-server.err.log`. The related CLI, packaged application, standalone Hop and full-reactor checkpoints follow.

The regenerated CLI ZIP was verified from an unrelated temporary installation with spaces in the path. Packaged Hop and Spark produced the expected revenue rows and exact PostgreSQL values. Visualization, native export, invalid-input diagnostics and password redaction also passed. See `.tooling/adv07-packaged.log` and `.tooling/adv07-packaged.exit` (0). The current CLI ZIP is at `output/distribution/etl-dsl-0.1.0-SNAPSHOT.zip`. Its SHA-256 is `169c605736c8ff933a5bcbdb3720986c037f7504c52ec7285a17fbbbeac21100`.

Standalone Hop 2.20.0 matched the two independently expected revenue rows from both CLI backends. All three invocations returned 1 for the invalid INTEGER and preserved the published CSV. See `.tooling/adv07-native.log` and `.tooling/adv07-native.exit` (0).

The combined regression passed on 15 December 2026 in 5 minutes 33 seconds. All eight Maven reactor modules succeeded. The 52 focused tests included 35 compiler, two backend smoke, one CLI unit, one web unit, six REST integration and seven selected CLI integration tests. PostgreSQL 17.7 ran with SCRAM and `ETL_VERIFY_PG=1`. There were zero failures, errors or skips. See `.tooling/adv07-combined.log`, `.tooling/adv07-combined.exit` (0), and the XML snapshots in `.tooling/adv07-focused-reports`. The selection was `WebApiIT,PipelineIT#visualizesCompiledBranchesWithoutExecutionOrCredentialDisclosure+previewsTypedBranchesAndQualityWithoutPublishing+reportsFailedAndIndependentPublicationOutcomesAccurately+presentsConsistentCliDiagnosticsWithAnOptionalTrace+protectsPostgresCredentialsDuringValidationExecutionAndExport+runtimeConversionErrorsPreserveExistingOutput+reconcilesReceiptFilesWithPostgresReferenceAndQualityOnBothBackends`.

#### Batch file inventory

- The new Maven module is `web-api/`, including its application properties, REST controllers and models, services and safety checks, API reference, unit test and HTTP integration tests. Startup from the checkout uses `web.ps1`. The reactor definition is in `pom.xml`.
- Shared orchestration, diagnostics, console filtering and file selection are in `PipelineApplication.java`, `FailureDetails.java`, `RedactedOutput.java`, `CredentialRedactor.java`, `Backend.java` and `SourceFiles.java` in `backend-api`. `EtlCompiler.java` provides preflight on bound endpoints. `HopBackend.java` captures the cause of an active pipeline failure.
- `Etl.java` and `CliDiagnostics.java` call the shared services. `CliOutput.java` moved to `backend-api` as `RedactedOutput.java`. Project instructions and verification checkpoints are in `README.md` and `PROGRESS.md`.

#### Final PostgreSQL verification

The independent command `pwsh -NoProfile -File .tooling/verify-adv07.ps1 full` ran offline `mvn -B -o -Dmaven.repo.local=.tooling/repository clean verify` with `ETL_VERIFY_PG=1` against a disposable PostgreSQL 17.7 SCRAM fixture. PowerShell PID **10008** started on **15 December 2026 at 12:03:00 CET**. Maven finished at **12:58:03 CET**, reporting a build duration of **54 minutes 56 seconds**. The launcher stopped PostgreSQL and recorded exit code **0**.

All eight reactor modules succeeded. Fresh Surefire and Failsafe reports confirm **132 passing tests**: 35 compiler, two backend smoke, one CLI unit, one web unit, six REST integration, and 87 CLI integration tests. There were **zero failures, errors, or skips**. The web and CLI PostgreSQL cases ran, and the web report includes the workspace alias escape check. The clean build covered the current executable sources and configuration.

The CLI ZIP matched the clean build's compiled classes and resources, runtime dependency JARs, launchers, and JVM configuration. The recorded launcher, packaged CLI and standalone Hop 2.20.0 results were reused. The REST endpoint paths, request limits, response fields, and workspace and security boundaries in the API reference were checked against the verified implementation.

The results are recorded in `.tooling/adv07-full.log`, `.tooling/adv07-full.exit`, `.tooling/adv07-full-launcher.log`, `.tooling/adv07-full-launcher.err.log`, and `.tooling/adv07-full-postgres.log`. Unit and smoke reports are under the module-specific `target/surefire-reports` directories. Integration reports are under `web-api/target/failsafe-reports` and `integration-tests/target/failsafe-reports`.

**ADV-07 and Milestone 8 Batch 1 are complete.** The closeout updated `README.md`, `PROGRESS.md`, and `web-api/README.md`.

## Milestone 8 Batch 2 ETL Studio

- **Stage A.** The Angular 21 workspace is in `frontend/`. Angular Signals track the document revision and request state. The typed HttpClient adapter uses the existing REST routes and keeps exact server values. The explorer uses the live workspace and example listings. The installation is locked in `frontend/package-lock.json`.
- **Stage B.** The locally bundled Monaco editor uses the ANTLR vocabulary, DSL snippets, declared parameter and dataset completions, current schema columns, and server diagnostic positions. The graph uses Cytoscape and lays out the compiled DAG returned by the API. Its node handling does not change DSL semantics.
- **Stage C.** The source form generates CSV, JSON, or PostgreSQL declarations. The parameter panel retains the difference between default, empty, and explicit NULL. The schema and preview panels keep the API column order and exact numeric strings.
- **Stage D.** Execution confirms the compiled destinations and freezes the submitted request. The result view records publication outcomes and unknown transport outcomes. Quality inspection reads existing report and reject datasets. Use the backend selector to preview the same dataset sequentially on Hop and Spark.
- **Stage E.** The production build and all 11 Angular tests passed on 16 December 2026. Angular 21.2.27, Monaco 0.55.1, Cytoscape 3.35.1 and Playwright 1.66.0 were installed from the lockfile. See `.tooling/adv08-build.log` and `.tooling/adv08-angular-tests.log`.

### Browser and CLI verification

Six Playwright scenarios passed on the production frontend in Edge against the actual Spring API, Apache Hop, Apache Spark, and a disposable SCRAM PostgreSQL 17.7 instance. The scenarios covered the two exact revenue rows on both engines, CSV publication, live autocomplete, explicit NULL parameters, diagnostic markers and navigation, source declaration insertion, quality and rejected records, and successful and failed PostgreSQL destinations. PostgreSQL preview left the target table absent. The failed overwrite preserved ID 99 and reported the independently published JSON destination alongside the database failure.

The browser work verified the Monaco stylesheet and line numbers. The reflowed graph kept the revenue labels readable. The revenue retest checked both panel dividers and horizontal page overflow at 1366×768 and 1920×1080, and the main workflow was exercised at 1440×900. Five scenarios passed in `.tooling/studio-browser-20261216-102555131/playwright.log`. The resize assertion in the revenue scenario initially read the DOM before Angular rendered. The focused rerun waited for the updated controls and passed in `.tooling/studio-browser-20261216-102702802/playwright.log` with exit code 0.

The working application was captured under [docs/screenshots](docs/screenshots/). The six captures show the workspace and schema, data preview, graphical source configuration, execution, diagnostics and quality. The frontend is served locally, keeps editor drafts in memory, and uses the existing workspace and credential restrictions. Large graphs can be inspected with zoom and graph focus. A disconnected request can leave the outcome unknown while the server continues executing. [Setup and test instructions](frontend/README.md)

The CLI and standalone Hop 2.20.0 matched the revenue fixture. Invalid INTEGER input returned exit code 1 and preserved the published CSV through both CLI backends and standalone Hop. See `.tooling/adv08-native.log` and `.tooling/adv08-native.exit` (0). The preceding verified CLI ZIP remains applicable to the Java build.

### Final Batch 2 PostgreSQL verification

The independent command `pwsh -NoProfile -File .tooling/verify-adv08.ps1 full` ran offline `mvn -B -o -Dmaven.repo.local=.tooling/repository clean verify` with `ETL_VERIFY_PG=1` against disposable PostgreSQL 17.7 using SCRAM. PowerShell PID **32852** started on **16 December 2026 at 10:28:10 CET**. Maven finished at **11:22:54 CET** and reported a build duration of **54 minutes 40 seconds**. The launcher stopped PostgreSQL and recorded exit code **0**.

All eight reactor modules succeeded. Fresh Surefire and Failsafe reports confirm **132 passing tests**: 35 compiler, two backend smoke, one CLI unit, one web unit, six REST integration, and 87 CLI integration tests. There were **zero failures, errors, or skips**. The executable sources and frontend build configuration predate the final run. The separate Angular, browser and standalone Hop evidence above applies to the current implementation.

The results are recorded in `.tooling/adv08-full.log`, `.tooling/adv08-full.exit`, `.tooling/adv08-full-launcher.log`, `.tooling/adv08-full-launcher.err.log`, and `.tooling/adv08-full-postgres.log`.

**ADV-08, ADV-09 and ADV-10 are complete.** With ADV-07, this closes all four planned tasks in Milestone 8.

## BUG-03 Runtime diagnostic propagation

The API now reads the DSL reason from Hop's captured exception chain and from Spark's structured `USER_RAISED_EXCEPTION` payload. Both Preview and Run return HTTP 422 with `LOOKUP_FAILURE` or `DATA_VALIDATION`, using the existing Studio diagnostics display. The response preserves the transformation, key and rule names and the custom validation message. It uses existing credential and workspace-path redaction and omits engine error metadata and stack traces.

The focused Maven build passed in 1 minute 30 seconds. Four REST tests and one credential-handling unit test passed with zero failures, errors or skips. The new regression exercised 12 failing requests across the three examples, both backends and both actions. It checked the exact diagnostics and verified existing destination files survived. The related REST tests covered compiler and request errors, successful exact-value preview and execution on both engines, and a conversion failure. Logs are in `.tooling/bug03-baseline.log` and `.tooling/bug03-focused.log`.

An automated Edge smoke check confirmed that Hop Preview showed the duplicate lookup reason in **Diagnostics** and Spark Run showed the named validation rule and custom message in **Execution**. See `.tooling/bug03-edge-check.log`.

**Status: FIXED and MANUALLY VERIFIED.** On 17 December 2026, all 12 combinations passed in ETL Studio. Each case showed the expected diagnostic in **Diagnostics** after Preview and **Execution** after Run on Apache Hop and Apache Spark.

| Case | Example and preview dataset | Verified message | Hop Preview | Hop Run | Spark Preview | Spark Run |
| --- | --- | --- | --- | --- | --- | --- |
| M3-S14 | `examples/lookup-fail-duplicate.etl`, `enriched` | `LOOKUP 'enriched'` reports multiple matching rows in `accounts` for `[account_id, region]`. | PASS | PASS | PASS | PASS |
| M3-S15 | `examples/lookup-fail-unmatched.etl`, `enriched` | `LOOKUP 'enriched'` reports no match in `accounts` for `[account_id, region]`. | PASS | PASS | PASS | PASS |
| M4-S21 | `examples/validation-failure.etl`, `verified` | `VALIDATE 'verified'` reports rule `customer_required`, the NULL `customer` field, and “Enter the customer name.” | PASS | PASS | PASS | PASS |

## Supported operations

| Operation | Apache Hop | Apache Spark |
| --- | --- | --- |
| CSV input and output | Streaming single-file or multi-file input and a native staged sink | Streaming single-file or multi-file input into DataFrames and staged text output |
| JSON input and output | Native streaming single-file or multi-file source and staged sink | Streaming single-file or multi-file source into DataFrames and staged sink |
| PostgreSQL input and loading | Native table or streaming query input and shared transactional JDBC sink | Table or streaming query input into DataFrames and shared transactional JDBC sink |
| Filter and logical/comparison expressions | Java Filter and User Defined Java Expression | DataFrame filter and column expressions |
| Select, map, rename, arithmetic, and cast | Select Values and User Defined Java Expression | DataFrame projections and column expressions |
| NULL, string functions, and CASE | Guarded User Defined Java Expression formulas | DataFrame expressions and Unicode case conversion |
| Distinct | Sort Rows and Unique Rows | DataFrame distinct |
| Key-based deduplication and union | Native sorting, grouping, and Select Values | DataFrame aggregation, ranking window, and union |
| Inner and left equijoin | Sort and Merge Join, with NULL keys filtered on the matching side | DataFrame inner and left joins |
| Lookup and match policies | Group By and Merge Join with checked expressions | DataFrame aggregation, ranking window, and checked joins |
| Group By, SUM, COUNT, AVG, MIN, MAX | Sort Rows for grouped input, Group By, and scalar decimal rounding | DataFrame aggregations with scalar decimal rounding |
| Numeric and temporal scalar functions | Java expressions using the shared scalar runtime | DataFrame scalar expressions using the shared runtime |
| Ordered sort and limit | Sort Rows and Java Class row limit | Ordered single-partition DataFrame and limit |
| Declarative validation | Checked expressions and sorted key validation | Checked predicates and partition counts |
| Quality thresholds and reports | Group By over classified rows with buffered threshold enforcement | Aggregates over cached classifications before output |
| Exact dataset profiling | One Group By with exact distinct counts | One DataFrame aggregate with exact distinct counts |

## Technical decisions

- The compiler, AST, schema types, and IR have no Hop or Spark dependencies. The launcher loads only the requested backend and its runtime libraries.
- The IR uses named, typed datasets. Rename and map lower to projections. Join keys are qualified equalities with a lossless common type. Hop branches with a shared logical ancestor are compiled into separate native branches to avoid row-buffer dependencies across blocking transforms.
- Hop generates scalar formulas for its native expression transform. Hop and Spark use their own aggregation operators for sum and count. AVG divides those results once at the DSL scale, which preserves the same rounding on both engines.
- The Hop adapter keeps temporal values as fixed-width ISO strings, which sort chronologically and avoid JVM timezone coercion. Spark uses its native date and timezone-free timestamp types internally. The PostgreSQL connector reads decimal and temporal values as lossless text before validating the declared schema.
- Spark uses exact decimal scalar operations and native `SUM` over two bounded base-10 parts. This prevents intermediate overflow on groups where large positive and negative values cancel. Typed sources and calculated projections are materialized with Spark's memory-and-disk cache so downstream pruning cannot bypass checks on those fields.
- The Batch 2 IR carries a validated format descriptor and the conversion mode. Spark runs checked scalar conversions inside DataFrame expressions. Hop embeds self-contained JDK expressions in exported pipelines. Both use the same validated format patterns, separator rules, and error labels.
- Checked casts follow pipeline stage order. Spark materializes the stages around explicit casts so Catalyst cannot move a check across a filter. Boolean expressions containing explicit casts evaluate both operands on rows that reach the stage.
- `COALESCE` and `CASE` reuse the lossless common-type rules and record implicit conversions in the typed plan. Hop uses guards in its native expression transform so inactive branches can be skipped inside exported pipelines. Spark lowers conditional expressions into DataFrame columns. Both apply Unicode whitespace rules and use Java's root locale for case conversion.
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
| Commons CSV, for input, inference, and integration assertions | 1.14.1 |

## Milestone 3 Batch 2 verification

- The focused LEFT JOIN test passed on both backends. It covered lossless integral widening, composite keys, duplicate matches, empty text, NULL keys, and an empty reference dataset.
- Both focused LOOKUP tests passed on Hop and Spark. They covered default policies, explicit aliases, ranked selection in both directions, a matched row with NULL returned values, unmatched duplicate reference keys, and failures for unmatched rows, duplicate matches, and tied winning ranks. A downstream filter could not hide a lookup policy error.
- Standalone Hop 2.20.0 ran the exported `LookupAccounts.hpl` with its CSV reader jar and produced the expected eight rows.
- The final `mvn clean verify` on 10 December 2026 with `ETL_VERIFY_PG=1` passed in 9 minutes 28 seconds. All 41 tests passed with zero failures, errors, or skips. This included 15 compiler tests, two backend smoke tests, and 24 integration tests. The disposable PostgreSQL 17.7 server stopped after verification.

## Milestone 3 Batch 1 verification

- The final `mvn clean verify` with `ETL_VERIFY_PG=1` passed on Windows with Java 21 in 8 minutes 26 seconds. All 33 tests passed, with 13 compiler tests, two native framework smoke tests, and 18 CLI integration tests. There were zero failures, errors, or skips. The disposable PostgreSQL 17.7 instance used for the suite stopped afterward.
- Tests checked lossless branch types, incompatible arguments, contextual identifiers, Unicode whitespace and case conversion, literal replacements, and NULL values. Hop and Spark both skipped unused branches and reported checked casts reached during evaluation. The tests also compared both example pipelines against their expected rows.
- Both examples validated from the PowerShell launcher and exported as `DataManipulation.hpl` and `GuardedConversions.hpl`.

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
