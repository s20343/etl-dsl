# ETL Studio

The Angular workspace combines a Monaco DSL editor, the compiled Cytoscape graph, and tabbed schema, preview, diagnostics, execution, and quality views. Apache Hop and Apache Spark run the same submitted DSL through the Spring Boot API.

## Run locally

Use Java 21, Maven 3.9, PowerShell on Windows, and Node.js 22.12 or later on the Node 22 line, or Node.js 24. [Angular version compatibility](https://angular.dev/reference/versions)

From the repository root, build the backend if its Maven artifacts are missing, then start it.

```powershell
mvn -pl web-api -am package -DskipTests
.\web.ps1
```

In another terminal, install the locked dependencies and start the frontend.

```powershell
cd frontend
npm ci
npm start
```

Open [ETL Studio](http://127.0.0.1:4200). The development proxy forwards `/api` to `http://127.0.0.1:8080`. Change `proxy.conf.json` for a different local API port. The backend seeds a new default workspace under `output/web-workspace` with the revenue example. Set `ETL_WEB_WORKSPACE` in the backend process to use another directory. Set PostgreSQL environment variables in the backend process. [REST contract and PostgreSQL setup](../web-api/README.md)

To serve a production build on loopback, run the following from the frontend directory.

```powershell
npm run build
npm run serve:dist
```

The production server also defaults to port 4200. Set `ETL_STUDIO_API` to another loopback HTTP origin if needed. If you set `ETL_STUDIO_PORT`, add that exact origin to the backend's `ETL_WEB_ORIGINS` setting. Both servers are intended for trusted local use.

## Upload datasets

In the **Workspace** explorer, go to **Datasets** and click **+ Add Dataset**. Choose one or more local `.csv` or `.json` files, up to 10 MiB each. ETL Studio reports the result for each file and refreshes the explorer. Files are saved under `datasets/` in the configured workspace. If a filename is already in use, rename the local file and try again.

Click an uploaded file to open its source configuration, or choose **Add source** and select it from the workspace file list for its connector. JSON uses the existing flat array-of-objects format. Configure the delimiter, encoding, and schema for CSV in **Add source** as needed. For PostgreSQL, select the PostgreSQL connector and configure a database connection in **Add source**.

Right-click a workspace file, including a generated CSV or JSON output, to **Show in File Explorer**, **Copy absolute file path**, or **Download file**. With the file row focused, **Shift+F10** opens the same menu. File Explorer opens the containing folder on the Windows desktop running the API. Downloads contain the saved file on disk.

## Verify the workspace

1. Open `examples/revenue.etl` from the explorer. Use **Validate** or **Ctrl+Enter** to check the source and refresh the graph and schema.
2. Select `summary` and preview with Apache Hop, then with Apache Spark. Each preview should show Germany with revenue 300 and one order and Poland with revenue 450 and three orders. The displayed row count describes the returned preview.
3. Use **Add source** to select a workspace CSV or JSON file, review the generated declaration, and insert it. PostgreSQL sources can reference a connection declared in the editor. Credentials come from the server environment.
4. Open **Parameters** to manage overrides. Use the default mode to omit a parameter, Override for a literal value including an empty string, or Explicit NULL. The compiler checks the declared type.
5. On a disposable workspace, choose **Run pipeline** and review the destinations before confirming. The revenue pipeline writes `output/revenue.csv` in that workspace and reports the CSV as `PUBLISHED`. PostgreSQL transactions use `COMMITTED` when they succeed. Staged rows are displayed separately from the publication outcome.
6. To inspect quality, copy `examples/quality-monitor.etl` and `datasets/quality-records.csv` into the corresponding workspace folders. Open that example, validate it, and preview `clean`, `rejected`, and `validation_metrics`. The latter reports two accepted and six rejected records at 75 percent.

The editor keeps drafts in memory. Download creates a local `.etl` file, and loading another pipeline prompts before replacing edited text. Graph labels expose the connector and mode returned by the compiler. Destination paths and table names are visible in the DSL. Preview can read upstream inputs and run transformations while leaving destinations untouched. Execution is synchronous. A disconnected browser can lose the result while the server continues working, so the interface displays an unknown outcome and leaves any retry decision to the user.

## Tests and screenshots

Run `npm test` for the Angular suite and `npm run build` for the production bundle. The Playwright suite uses Microsoft Edge by default. Set `ETL_STUDIO_BROWSER=chrome` for an installed Google Chrome. Start the real frontend and API on the URLs above against a disposable workspace containing the revenue example, `datasets/customers.csv`, `datasets/orders.csv`, and the two quality files listed above. Set `ETL_STUDIO_TEST_WORKSPACE` to that workspace and `ETL_STUDIO_TEST_PG=1` in the Playwright terminal.

Use a disposable PostgreSQL database configured in the API process. In that database, create `public.studio_guard` with `id INTEGER PRIMARY KEY CHECK (id > 0)` and insert ID `99` before running the browser suite. The suite creates a timestamped demonstration table and checks that a failed overwrite preserves the sentinel in the guard table. Run `npm run test:e2e` from `frontend/`.

The browser suite saves working-application captures in [docs/screenshots](../docs/screenshots/). See [PROGRESS.md](../PROGRESS.md#milestone-8-batch-2-etl-studio) for verification results.

On 16 December 2026, the production build and all 11 Angular tests passed. Six Edge scenarios passed against the real API and a disposable PostgreSQL database, with a targeted rerun of the revenue and viewport test. Layout checks covered 1366×768, 1440×900 and 1920×1080. The CLI and standalone Hop revenue regression passed.

The final Java regression passed 132 tests across eight Maven modules in 54 minutes 40 seconds with `ETL_VERIFY_PG=1`, PostgreSQL 17.7, and SCRAM. The launcher recorded exit code `0`. There were zero failures, errors, or skips. This completes ADV-08, ADV-09, and ADV-10. [Full verification record](../PROGRESS.md#final-batch-2-postgresql-verification)
