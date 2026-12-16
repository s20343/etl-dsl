$ErrorActionPreference = 'Stop'
$root = $PSScriptRoot
$version = ([xml](Get-Content -LiteralPath (Join-Path $root 'pom.xml') -Raw)).project.version
$target = Join-Path $root 'web-api/target'
$application = Join-Path $target "web-api-$version.jar"
if (!(Test-Path -LiteralPath $application)) {
    [Console]::Error.WriteLine('Build the web API with mvn -pl web-api -am package -DskipTests.')
    exit 1
}
$workspace = Join-Path $root 'output/web-workspace'
$hasWorkspace = @($args | Where-Object { $_ -like '--etl.web.workspace=*' }).Count -gt 0 -or $env:ETL_WEB_WORKSPACE
$options = @("--etl.web.repository=$root")
if (!$hasWorkspace) {
    $options += "--etl.web.workspace=$workspace"
    if (!(Test-Path -LiteralPath $workspace)) {
        New-Item -ItemType Directory -Path (Join-Path $workspace 'examples'), (Join-Path $workspace 'datasets') | Out-Null
        foreach ($sample in 'examples/revenue.etl', 'datasets/orders.csv', 'datasets/customers.csv') {
            Copy-Item -LiteralPath (Join-Path $root $sample) -Destination (Join-Path $workspace $sample)
        }
    }
}
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java -CommandType Application).Source }
$classpath = "$application$([IO.Path]::PathSeparator)$(Join-Path $target 'runtime/*')"
& $java ('@' + (Join-Path $root 'config/spark-jvm.options')) '-Duser.language=en' '-Duser.country=US' -cp $classpath com.etldsl.web.WebApplication @options @args
exit $LASTEXITCODE
