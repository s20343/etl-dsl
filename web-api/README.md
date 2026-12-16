# Local ETL REST API

The Spring Boot module exposes the existing compiler and execution adapters over Spring MVC. The CLI and web service use the same compilation, schema selection, preview and execution entry points. Spring runs with its own dependency classpath. The server loads each existing backend and its runtime JARs in a separate classloader in the same process, while the ETL IR, shared application code and PostgreSQL JDBC driver retain one definition. The web module packages as a regular JAR with runtime dependencies copied alongside it. [Spring Boot 3.5 system requirements](https://docs.spring.io/spring-boot/3.5/system-requirements.html)

## Start the server

Build from the repository root with Java 21, Maven 3.9 and PowerShell 7.

```powershell
mvn -pl web-api -am package -DskipTests
.\web.ps1
```

The default API base is `http://127.0.0.1:8080/api`. `GET /api/health` reports application readiness. `GET /api/backends` reports whether each runtime is present. Neither endpoint probes PostgreSQL. `web.ps1` loads the existing Spark JVM options and seeds a new default workspace with the repository's revenue example and its two CSV inputs. The workspace defaults to `output/web-workspace`. Choose an existing directory or a location the server can create by setting `ETL_WEB_WORKSPACE` before starting the launcher. For an occupied port, pass `--server.port=8081`.

The command uses the Maven build directories under the checkout. The CLI ZIP remains the distribution for command-line use. The REST service exposes structured graph data. The CLI continues to export native Hop pipelines and standalone HTML graphs.

## Endpoints

| Method and route | Response |
| --- | --- |
| `GET /api/health` | `{"status":"UP"}` |
| `GET /api/backends` | Array of `{id, available, validate, preview, execute, nativeExport}` for `hop` and `spark`. `nativeExport` describes the backend's capability through the CLI. |
| `GET /api/workspace/files` | `{files:[{path,kind}],truncated}` with workspace-relative `csv`, `json`, and `etl` entries. |
| `GET /api/workspace/absolute-path?path=output/results.csv` | `{path}` with the validated absolute path. |
| `GET /api/workspace/download?path=output/results.csv` | Streams the saved file as an attachment. |
| `POST /api/workspace/show-in-explorer` | Accepts JSON `{"path":"output/results.csv"}` and returns HTTP 204 after starting File Explorer for the containing folder on the API host. |
| `POST /api/workspace/datasets?filename=orders.csv` | Upload one dataset and return HTTP 201 with `{path,kind}`. |
| `GET /api/examples` | The same listing shape limited to `etl` files. |
| `GET /api/examples/source?path=examples/revenue.etl` | `{path,baseDirectory,source}` ready to use as a basis for a pipeline request. |
| `POST /api/validate` | `{valid,pipeline,backend,compatible,diagnostics}`. Compiler failures use the same shape with `valid:false`. |
| `POST /api/schema` | `{pipeline,datasets:[{name,kind,operation,columns}]}`. Includes sources, transforms, rejected datasets, quality reports and profiles. |
| `POST /api/visualize` | `{pipeline,nodes:[{id,label,kind,operation,columns}],edges:[{source,target}]}`. Graph IDs connect stages, rejection branches, reports and destinations. |
| `POST /api/preview` | `{pipeline,dataset,backend,columns,rows,returnedRecords,diagnostics}` for one dataset. |
| `POST /api/execute` | `{pipeline,backend,status,durationMs,sources,stages,quality,destinations,diagnostics}` after backend execution begins. |

## Requests and exact values

Send UTF-8 `application/json` to pipeline POST endpoints. Every pipeline request includes `source` with the DSL text. The optional `baseDirectory` defaults to the workspace root. File locations inside the DSL resolve from that directory. The optional `parameters` object accepts a JSON string or `null` for each declared parameter. Strings are converted using the declared DSL type. An omitted key uses the DSL default or requires a value. An explicit `null` sets a typed NULL. This applies to endpoint parameters as well as scalar values.

```json
{
  "source": "PIPELINE Example\nPARAM input_file STRING DEFAULT \"data.csv\"\nPARAM marker STRING DEFAULT \"review\"\nSOURCE input FROM CSV $input_file SCHEMA (id LONG, amount DECIMAL(20,2))\nTRANSFORM chosen AS SELECT input COLUMNS id, amount, $marker AS marker\nOUTPUT chosen TO JSON \"result.json\"",
  "baseDirectory": "examples",
  "parameters": {"input_file": "../datasets/receipts.csv", "marker": null},
  "backend": "spark",
  "dataset": "chosen",
  "limit": 10
}
```

`backend` is optional for validation, schema and graph requests. Preview requires `backend` and `dataset`, and execution requires `backend`. Schema requests accept an optional `dataset` filter. Preview defaults to 10 rows and accepts an integer from 1 to 100. Request bodies may contain up to 256 KiB and source text up to 131,072 characters.

Column descriptors contain `name`, `type`, `kind`, `precision`, `scale` and `length`. Decimal precision and scale, bounded string length, and timestamp scale are populated where applicable. Preview rows are positional arrays in column order. The API represents LONG and DECIMAL as decimal strings, keeping decimal trailing zeros. INTEGER and BOOLEAN use JSON numbers and booleans. DATE uses ISO calendar text and TIMESTAMP uses ISO local text with six fractional digits. JSON `null`, `""`, and whitespace-only strings are distinct. Database counts and staged row counts also use strings for JavaScript-safe precision.

```json
{
  "pipeline": "Example",
  "dataset": "chosen",
  "backend": "spark",
  "columns": [
    {"name":"id","type":"LONG","kind":"LONG","precision":null,"scale":null,"length":null},
    {"name":"amount","type":"DECIMAL(20,2)","kind":"DECIMAL","precision":20,"scale":2,"length":null},
    {"name":"marker","type":"STRING","kind":"STRING","precision":null,"scale":null,"length":null}
  ],
  "rows": [["9007199254740993","123456789012345678.90",null]],
  "returnedRecords": 1,
  "diagnostics": []
}
```

## Preview, execution and diagnostics

Compilation may inspect a source for schema inference. Preview executes only the selected branch and its dependencies. The preview limit caps the returned rows after backend processing. The engine can still process the full upstream data required for validation, thresholds, sorting or aggregations. Validation, schema inspection, graphs and preview publish no destinations. Preview prepares only its branch for execution and leaves unrelated destination credentials unresolved.

Execution is synchronous. Keep the connection open to receive the result. A disconnect or client timeout can leave the server executing and publishing destinations. One pipeline request runs at a time. A competing request receives `409 PIPELINE_BUSY`. The duration is the elapsed backend execution time in milliseconds.

Destination results contain `dataset`, `connector`, `location`, `mode`, `status` and `stagedRecords`. `PUBLISHED` identifies an atomic file publication and `COMMITTED` identifies a PostgreSQL commit. `FAILED`, `NOT_PUBLISHED`, or `NOT_RUN` describe other outcomes. `stagedRecords` reports writer counts and may be present even when publication fails. Earlier committed or published destinations remain visible in a failed response. Spark processes destinations in declaration order. Hop reports the observed completion of its native branches. `quality` maps each measured stage to `{accepted,rejected,skipped}`. Source and stage counts report measurements available from the active backend.

Failures carry `diagnostics` with a category, message, optional suggestion, one-based DSL line and column when available, and optional SQLSTATE. Once a backend execution starts, failure responses include the execution summary.

```json
{
  "valid": false,
  "pipeline": null,
  "backend": null,
  "compatible": null,
  "diagnostics": [
    {"category":"DSL_SYNTAX","message":"An ETL statement is incomplete.","suggestion":null,"line":2,"column":1,"sqlState":null}
  ]
}
```

| HTTP status | Meaning |
| --- | --- |
| 400, 413, 415 | Invalid JSON, unsupported fields, invalid arguments, oversized body or unsupported media type. |
| 403 | Workspace access, an unapproved database variable, or an untrusted browser origin or host. |
| 404, 405, 406 | Unknown dataset or route, unsupported HTTP method or unsupported response media type. |
| 409 | Another pipeline request holds the execution gate, or the upload filename already exists. |
| 422 | DSL compilation or compatibility error, source or conversion failure, validation or threshold failure, or destination error. |
| 503 | Backend runtime unavailable or PostgreSQL connection configuration or authentication failure. |
| 500 | Unexpected internal error. Responses omit technical stack traces. |

## Workspace and database configuration

Use a workspace dedicated to trusted inputs. The listing scans up to eight directory levels and returns at most 500 entries. Examples expose DSL text only for permitted `.etl` files. File sources and destinations use the extension for their connector. Path checks run after parameter binding and before inference for every declared endpoint. They check base directories, wildcard matches, directory inputs, existing file targets and parent paths. Symbolic links and junctions are rejected. The compiler and backend retain their source and destination collision checks. The checks are a local application boundary. Keep operating-system permissions in effect and keep other processes from replacing workspace paths during a run.

For uploads, URL-encode the filename query parameter and send the original file bytes as `application/octet-stream`. The API accepts a single filename up to 150 characters with a `.csv` or `.json` extension, case-insensitively. Each upload is limited to 10 MiB and stored under the workspace's `datasets/` directory. Existing files are preserved. JSON uploads must contain a flat array of objects with scalar or null values and unique property names within each object. CSV uploads retain their original bytes. The CSV connector checks the records using the delimiter, encoding, header, and schema options supplied in the pipeline.

File actions accept the workspace-relative path returned by the listing. Query parameters must be URL-encoded. The API checks that the target is an existing regular CSV, JSON, or ETL file under the workspace root. File Explorer requires the API to run in an interactive Windows desktop session.

Credentials come from the server process environment. The default names are `ETL_PG_HOST`, `ETL_PG_PORT`, `ETL_PG_DATABASE`, `ETL_PG_USER`, and `ETL_PG_PASSWORD`. Named connections may use these same names or a role-qualified allowlist provided by the server operator. For example:

```powershell
$env:ETL_WEB_DATABASE_VARIABLES = 'HOST=REPORT_DB_HOST,PORT=REPORT_DB_PORT,DATABASE=REPORT_DB_NAME,USER=REPORT_DB_USER,PASSWORD=REPORT_DB_SECRET'
```

Set the corresponding environment values before starting the server. An allowlist entry can serve its configured role only. HTTP bodies accept DSL references to these names and contain no database configuration fields. The API filters configured passwords from diagnostics and console output. Read-only query sources use the existing PostgreSQL restrictions and transaction handling. Use a PostgreSQL role with permissions appropriate for the pipelines you intend to run.

The service binds to loopback by default and checks the incoming Host header for loopback names. Cross-origin browser requests are allowed from `http://localhost:4200` and `http://127.0.0.1:4200` by default. Override with a comma-separated set of explicit loopback origins through `ETL_WEB_ORIGINS`. Pipeline POST operations require JSON, and the dataset upload route requires uncompressed binary requests. CORS uses explicit origins without credential sharing. Run the application for a trusted local user. [OWASP browser request guidance](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html)

## Manual check

Start the server and run this in another PowerShell window.

```powershell
$api = 'http://127.0.0.1:8080/api'
Invoke-RestMethod "$api/health"
Invoke-RestMethod "$api/backends"
$example = Invoke-RestMethod "$api/examples/source?path=examples/revenue.etl"
$request = @{ source = $example.source; baseDirectory = $example.baseDirectory }
$headers = @{ Uri = "$api/validate"; Method = 'Post'; ContentType = 'application/json' }
Invoke-RestMethod @headers -Body ($request | ConvertTo-Json)
$headers.Uri = "$api/visualize"
Invoke-RestMethod @headers -Body ($request | ConvertTo-Json)
$headers.Uri = "$api/preview"
$request.dataset = 'summary'
$request.backend = 'hop'
Invoke-RestMethod @headers -Body ($request | ConvertTo-Json)
$request.backend = 'spark'
Invoke-RestMethod @headers -Body ($request | ConvertTo-Json)
$request.Remove('dataset')
$headers.Uri = "$api/execute"
Invoke-RestMethod @headers -Body ($request | ConvertTo-Json)
```

Health returns UP and validation identifies RevenueReport. The graph shows two sources and the filter, join, group and CSV output. Both previews show Germany with revenue 300 and one order and Poland with revenue 450 and three orders. Execution writes the two rows to `output/web-workspace/output/revenue.csv` with the default workspace and reports the CSV as PUBLISHED. The native Hop client remains relevant for running pipelines exported by the CLI.

## Verification

The full build passed on 15 December 2026 with `ETL_VERIFY_PG=1` against PostgreSQL 17.7 using SCRAM. Maven completed in 54 minutes 56 seconds with **132 passing tests** across eight modules and zero failures, errors, or skips. This includes 35 compiler tests, two backend smoke tests, one CLI unit test, one web unit test, six REST integration tests, and 87 CLI integration tests. The independent launcher recorded exit code `0`. [Full verification record](../PROGRESS.md#final-postgresql-verification)

The REST tests exercised both backends, exact-value previews, PostgreSQL reads and commits, rollback, workspace alias rejection, request limits, browser-origin checks, and conflicting requests. The production Windows launcher, rebuilt CLI distribution, and standalone Hop 2.20.0 were verified separately.
