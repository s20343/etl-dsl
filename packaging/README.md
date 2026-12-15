# ETL DSL distribution

Install Java 21 and make `java` available on `PATH`, or set `JAVA_HOME`. Spark runs locally. A reachable PostgreSQL server and its connection environment variables are required when a pipeline uses PostgreSQL. Apache Hop's desktop client is needed if you want to open or run the exported native `.hpl` files separately.

Extract the ZIP to a writable directory. Run the PowerShell launcher from that directory or give its absolute path from another working directory.

~~~powershell
.\bin\etl.ps1 validate examples/revenue.etl
.\bin\etl.ps1 schema examples/revenue.etl --dataset summary
.\bin\etl.ps1 preview examples/revenue.etl --dataset summary --backend hop
.\bin\etl.ps1 run examples/revenue.etl --backend spark
.\bin\etl.ps1 visualize examples/revenue.etl --output output/revenue.html
.\bin\etl.ps1 compile examples/revenue.etl --backend hop --artifacts output/hop
~~~

Both backends can preview and run the sample. The revenue result contains Germany with revenue 300 and one order, and Poland with revenue 450 and three orders. Open `output/revenue.html` in a local browser. Spark supports execution, and Hop supplies native export. Logs, exit codes, and `--debug` work through the same CLI.

On POSIX systems use `sh bin/etl validate examples/revenue.etl`. The launcher leaves the current directory unchanged. The CLI resolves example data paths relative to their pipeline file. A relative `--output` or `--artifacts` path is relative to the current directory.

For PostgreSQL set `ETL_PG_HOST`, `ETL_PG_PORT`, `ETL_PG_DATABASE`, `ETL_PG_USER`, and `ETL_PG_PASSWORD` in the process environment. Set the referenced variables for a pipeline with named connections. Try `.\bin\etl.ps1 run examples/postgres-query.etl --backend hop` against a development database. The example uses an inline query and returns IDs 101 and 102 without seed tables. Native exports keep credential variable references.

`bin/` contains launchers, `lib/` contains the CLI and the separate runtimes, and `config/` contains JVM options. The archive also includes selected examples, datasets, and `LICENSES/`. Original license and attribution entries remain in the dependency JARs, and copies of embedded notices are collected in `LICENSES/`. Java and database credentials are supplied by the user.
