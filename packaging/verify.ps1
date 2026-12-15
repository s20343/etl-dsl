#requires -Version 7.0
param(
    [Parameter(Mandatory)][string]$Archive,
    [string]$WorkRoot = [IO.Path]::GetTempPath(),
    [switch]$Postgres
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$archivePath = (Resolve-Path -LiteralPath $Archive).Path
$parent = (Resolve-Path -LiteralPath $WorkRoot).Path.TrimEnd([IO.Path]::DirectorySeparatorChar)
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
if ($parent.Equals($repo, [StringComparison]::OrdinalIgnoreCase) -or
    $parent.StartsWith($repo + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Select a temporary work directory outside the source repository.'
}
$root = Join-Path $parent ("ETL package test " + [Guid]::NewGuid().ToString('N'))
$installation = Join-Path $root 'ETL DSL'
$working = Join-Path $root 'Working Directory'
$temporary = Join-Path $root 'Runtime Temp'
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java -CommandType Application).Source }
$javaBin = Split-Path -Parent $java
$password = $env:ETL_PG_PASSWORD
$wrong = 'PackageVerificationWrong' + [Guid]::NewGuid().ToString('N')
$oldPath = $env:PATH
$oldTemp = $env:TEMP
$oldTmp = $env:TMP
$oldOptions = $env:JAVA_TOOL_OPTIONS
$oldJavaHome = $env:JAVA_HOME
$launcher = Join-Path $installation 'bin/etl.ps1'

function Invoke-Packaged([int]$ExpectedCode, [string[]]$Arguments) {
    $lines = & $launcher @Arguments 2>&1
    $code = $LASTEXITCODE
    $result = $lines -join [Environment]::NewLine
    foreach ($secret in @($password, $wrong)) {
        if ($secret -and $result.Contains($secret, [StringComparison]::Ordinal)) {
            throw 'The packaged command exposed a configured password.'
        }
    }
    if ($code -ne $ExpectedCode) { throw "Packaged $($Arguments[0]) returned $code. $result" }
    return $result
}

$zip = [IO.Compression.ZipFile]::OpenRead($archivePath)
try {
    $names = @($zip.Entries | ForEach-Object FullName)
    if ($names -match '(^|/)(\.env(\.|$)|\.tooling/|\.git/|target/|src/|pom\.xml$)') {
        throw 'Development or private files are present in the archive.'
    }
    foreach ($pattern in '^lib/core/antlr4-runtime', '^lib/core/gson-', '^lib/core/commons-csv-', '^lib/core/postgresql-',
                         '^lib/hop/backend-hop-', '^lib/spark/backend-spark-', '^LICENSES/THIRD-PARTY-NOTICES.txt$') {
        if (!($names -match $pattern)) { throw "Missing distribution entry matching $pattern." }
    }
} finally {
    $zip.Dispose()
}

New-Item -ItemType Directory -Path $root, $working, $temporary | Out-Null
try {
    [IO.Compression.ZipFile]::ExtractToDirectory($archivePath, $installation)
    $env:PATH = "$javaBin;$env:SystemRoot\System32;$env:SystemRoot"
    $env:JAVA_HOME = Split-Path -Parent $javaBin
    $env:TEMP = $temporary
    $env:TMP = $temporary
    $env:JAVA_TOOL_OPTIONS = '-Djava.io.tmpdir="' + $temporary + '"'
    Push-Location -LiteralPath $working
    try {
        if (Get-Command mvn -ErrorAction SilentlyContinue) { throw 'The verification PATH includes Maven.' }
        Write-Output "Running the package from an unrelated working directory under $root"
        $example = Join-Path $installation 'examples/revenue.etl'
        $result = Invoke-Packaged 0 @('validate', $example)
        if ($result -notmatch 'RevenueReport is valid') { throw 'Validation did not identify the packaged pipeline.' }
        $result = Invoke-Packaged 0 @('explain', $example, '--backend', 'spark')
        if ($result -notmatch 'GROUP') { throw 'Packaged explanation did not show the aggregation.' }
        $result = Invoke-Packaged 0 @('schema', $example, '--dataset', 'summary')
        if ($result -notmatch 'country\s+STRING' -or $result -notmatch 'total_orders\s+LONG') { throw 'Unexpected packaged schema.' }
        Invoke-Packaged 0 @('visualize', $example, '--output', 'pipeline graph.html') | Out-Null
        if ((Get-Content 'pipeline graph.html' -Raw) -notmatch '<svg.*') { throw 'The package did not render a graph.' }
        $invalid = Join-Path $installation 'examples/invalid-type.etl'
        if ((Invoke-Packaged 2 @('validate', $invalid, '--debug')) -notmatch 'Semantic error at line') {
            throw 'Packaged diagnostics have the wrong exit code or detail.'
        }
        foreach ($backend in 'hop', 'spark') {
            $result = Invoke-Packaged 0 @('preview', $example, '--dataset', 'summary', '--limit', '5', '--backend', $backend)
            if ($result -notmatch 'Germany' -or $result -notmatch 'Poland' -or $result -notmatch 'Displayed 2 row') {
                throw "Unexpected packaged $backend preview."
            }
            $result = Invoke-Packaged 0 @('run', $example, '--backend', $backend)
            if ($result -notmatch 'PUBLISHED \(2 records staged\)') { throw "Missing $backend publication summary." }
            $rows = @(Import-Csv -LiteralPath (Join-Path $installation 'output/revenue.csv') | Sort-Object country)
            if ($rows.Count -ne 2 -or $rows[0].country -ne 'Germany' -or [decimal]$rows[0].total_revenue -ne 300 -or
                $rows[0].total_orders -ne '1' -or $rows[1].country -ne 'Poland' -or
                [decimal]$rows[1].total_revenue -ne 450 -or $rows[1].total_orders -ne '3') { throw "Unexpected $backend output." }
            Write-Output "Packaged $backend preview and run returned the expected revenue rows."
        }
        Invoke-Packaged 0 @('compile', $example, '--backend', 'hop', '--artifacts', 'native export') | Out-Null
        if (!(Test-Path -LiteralPath 'native export/RevenueReport.hpl')) { throw 'Missing packaged native Hop export.' }
        if ($Postgres) {
            $query = Join-Path $installation 'examples/postgres-query.etl'
            foreach ($backend in 'hop', 'spark') {
                Invoke-Packaged 0 @('run', $query, '--backend', $backend) | Out-Null
                $result = Get-Content -Raw -LiteralPath (Join-Path $installation 'output/postgres-query.json')
                if ($result -notmatch '"amount":123456789012345678\.90' -or $result -notmatch '"label":null' -or
                    $result -notmatch '"label":""') { throw "Unexpected packaged $backend PostgreSQL result." }
            }
            @'
PIPELINE PackagedConnection
PARAM limit_value INTEGER DEFAULT 1
CONNECTION sample POSTGRESQL
    HOST ENV "ETL_PG_HOST" PORT ENV "ETL_PG_PORT"
    DATABASE ENV "ETL_PG_DATABASE" USER ENV "ETL_PG_USER" PASSWORD ENV "ETL_PG_PASSWORD"
SOURCE input FROM POSTGRESQL QUERY "SELECT 12 AS id" CONNECTION sample SCHEMA INFER
TRANSFORM selected AS FILTER input WHERE id >= $limit_value
OUTPUT selected TO CSV "named.csv"
'@ | Set-Content -LiteralPath 'named.etl'
            Invoke-Packaged 0 @('run', 'named.etl', '--backend', 'spark', '--param', 'limit_value=1') | Out-Null
            if ((Import-Csv -LiteralPath 'named.csv').id -ne '12') { throw 'Unexpected result from the named connection.' }
            Invoke-Packaged 0 @('compile', $query, '--backend', 'hop', '--artifacts', 'native query') | Out-Null
            $metadata = Get-ChildItem -LiteralPath 'native query/metadata' -Filter '*.json' -Recurse
            if (!(Select-String -Path $metadata.FullName -Quiet -SimpleMatch '${ETL_PG_PASSWORD}')) {
                throw 'Packaged native metadata is missing the password environment reference.'
            }
            $env:ETL_PG_PASSWORD = $wrong
            if ((Invoke-Packaged 2 @('validate', $query, '--debug')) -notmatch 'SQLSTATE 28P01') {
                throw 'The packaged command did not report the expected authentication failure.'
            }
            Write-Output 'Packaged PostgreSQL reads preserved exact values on both engines. The incorrect password was redacted.'
        }
        Write-Output 'Packaged validation, schema, explanation, visualization, native export, and failure diagnostics passed.'
    } finally {
        Pop-Location
    }
} finally {
    $env:ETL_PG_PASSWORD = $password
    $env:PATH = $oldPath
    $env:JAVA_HOME = $oldJavaHome
    $env:TEMP = $oldTemp
    $env:TMP = $oldTmp
    $env:JAVA_TOOL_OPTIONS = $oldOptions
    $resolved = (Resolve-Path -LiteralPath $root).Path
    if ($resolved -eq $root -and $resolved.StartsWith($parent + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
