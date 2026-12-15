# Hop and Spark consistency verification

The evaluation exercises the same compiled DSL through Apache Hop 2.20.0 and Apache Spark 4.0.3. PostgreSQL cases use a disposable PostgreSQL 17.7 instance with SCRAM authentication. Each backend is checked against independently defined expectations in the tests.

## What is compared

- JSON numbers are read as `BigDecimal`. Tests check exact precision and scale, distinguish NULL from empty text, and keep timestamp precision to six fractional digits.
- CSV assertions check column order and compare unordered rows as multisets, including duplicate counts. Tests compare sequence when SORT defines row order, including before LIMIT.
- PostgreSQL assertions check typed values and persisted records. Execution summaries distinguish staged records from committed or published destinations. The tests check exit codes, diagnostic categories, rollback, and earlier destinations that succeeded independently.
- Native Hop runs from an exported pipeline using the Hop client. Result rows and destination preservation are compared with the same expectations used by the CLI. Framework log formatting and execution timings are outside the comparison.

## Selected scenarios and expected behavior

| Scenario | Expected behavior |
| --- | --- |
| Receipt reconciliation | Read two configured CSV files through a typed path parameter, infer with decimal and timestamp overrides, and enrich through a named PostgreSQL query and LOOKUP. Accept IDs 1 and 2, reject ID 3 for rule `nonnegative`, report two accepted and one rejected, and distinguish one empty label from one NULL label. JSON and CSV keep column order, decimals and microseconds. UPSERT updates ID 1, creates ID 2, and leaves ID 99 untouched. |
| Revenue and ordered data | Revenue produces Germany with 300 and one order and Poland with 450 and three orders. The ordered JSON case checks SORT and LIMIT on a round trip, while the union and deduplication case checks multiplicity and deterministic key selection. |
| Multi-file quality | Three records pass and one is rejected with a precision-loss diagnostic and file provenance. The accepted values distinguish NULL, empty text, and the string `NULL`. A tighter quality threshold fails without publishing the replacement. |
| Failure safety | Invalid conversion, failed validation, threshold failure, malformed JSON, authentication failure, and database constraint violations use the expected failure codes and classifications. Existing files or PostgreSQL records survive when their destination fails. A previously published independent destination remains published when a later destination fails. |
| Native Hop | The exported revenue pipeline produces the same two expected rows. An invalid INTEGER in the input returns status 1 and preserves the previous output byte for byte. |

The receipt scenario adds coverage at the boundary between inferred file input, named database reads, validation and rejected data, profiling, and transactional publication. Earlier compiler and integration coverage includes scalar expressions, other connectors, grouping, joins and loading modes. Existing tests remain in the final suite. [Integration test source](integration-tests/src/test/java/com/etldsl/integration/PipelineIT.java)

The Windows packaging smoke test found a Spark CSV staging failure in a path containing spaces. Spark now passes the filesystem path to the text writer and lets Hadoop escape it. After rebuilding the archive, both engines published the expected CSV from the extracted installation, and both read the correct PostgreSQL values. [Packaged verification log](.tooling/ux07-extracted.log)

## Observed results

| Focused comparison | Hop | Spark |
| --- | --- | --- |
| Receipt file reconciliation, lookup, quality, and UPSERT | Matched expected typed records, quality metrics, rejects, and database state. | Matched expected typed records, quality metrics, rejects, and database state. |
| Revenue, ordered JSON, UNION, and deduplication | Matched both country totals, ordered JSON rows, and expected duplicate counts. | Matched both country totals, ordered JSON rows, and expected duplicate counts. |
| Multi-file quality and malformed input | Kept the expected records and diagnostic provenance. Preserved destinations on fatal input and threshold failures. | Kept the expected records and diagnostic provenance. Preserved destinations on fatal input and threshold failures. |
| PostgreSQL and destination status | Redacted authentication credentials, rolled back failed loads, and reported independent destination outcomes. | Redacted authentication credentials, rolled back failed loads, and reported independent destination outcomes. |

Focused Maven verification completed on 15 December 2026 in 7 minutes 40 seconds. All seven reactor modules succeeded. All 47 tests passed, including 35 compiler, two backend smoke, one CLI, and nine integration tests. There were zero failures, errors, or skips. [Maven log](.tooling/ux05-focused.log) · [Integration test report](.tooling/ux05-focused-tests.xml)

Standalone Hop 2.20.0 matched both CLI runs on the revenue sample. After inserting an invalid INTEGER, all three returned exit code 1 and preserved the previously published CSV byte for byte. [Native success log](.tooling/ux05-native.log) · [Failure verification log](.tooling/ux05-native-failure-recheck.log)

The full `mvn clean verify` passed on 15 December 2026 with `ETL_VERIFY_PG=1` and SCRAM-authenticated PostgreSQL 17.7. All seven reactor modules succeeded. The fresh reports show **125 passing tests** with zero failures, errors, or skips, including 35 compiler tests, two backend smoke tests, one CLI unit test, and 87 integration tests. Maven took **49 minutes 38 seconds** and the independent launcher recorded exit code **0**. [Full Maven log](.tooling/ux-b3-final.log) · [Integration report](integration-tests/target/failsafe-reports/TEST-com.etldsl.integration.PipelineIT.xml) · [Progress checkpoint](PROGRESS.md#final-postgresql-regression)

The receipt scenario passed on both backends from a directory containing spaces and a percent sign. The five application JARs in the verified ZIP contain the same compiled classes and resources as the clean build, including the Spark CSV staging fix. The packaged launchers and runtime dependencies also match. [Distribution checkpoint](PROGRESS.md#ux-07-distribution-checkpoint)

## Reproduce the sample

```powershell
.\etl.ps1 run examples/revenue.etl --backend hop
.\etl.ps1 run examples/revenue.etl --backend spark
.\etl.ps1 compile examples/revenue.etl --backend hop --artifacts output/hop-revenue
```

Check `output/revenue.csv` after each run. Its data is Germany with revenue 300 and one order, and Poland with revenue 450 and three orders. Run the exported `RevenueReport.hpl` with Hop 2.20.0 and its generated `etl-local` run configuration to reproduce the native result. [Native Hop setup](README.md#native-hop-artifacts)

## Verification limits

Native exports bind paths, parameters, inferred schemas and multi-file selections at compilation. Recompile when those bindings change, and supply PostgreSQL credentials through the environment for native runs that use them. Standalone Hop emits its own native log. Packaged execution was exercised on Windows with Java 21. The POSIX shell launcher passed a syntax check.
