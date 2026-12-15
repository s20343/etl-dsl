$ErrorActionPreference = 'Stop'
$root = $PSScriptRoot
$version = ([xml](Get-Content -LiteralPath (Join-Path $root 'pom.xml') -Raw)).project.version
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java).Source }
$backend = ''
for ($index = 0; $index -lt $args.Count; $index++) {
    if ($args[$index] -eq '--') { break }
    if ($args[$index] -eq '--backend' -and ($index + 1) -lt $args.Count) {
        $backend = $args[$index + 1].ToLowerInvariant()
    }
    if ($args[$index] -match '^--backend=(.+)$') { $backend = $Matches[1].ToLowerInvariant() }
}

$jvm = @()
$modules = @('cli', 'backend-api', 'compiler-core')
$runtime = @('cli')
if ($backend -in 'hop', 'spark' -and $args[0] -in 'validate', 'explain', 'schema', 'preview', 'visualize', 'run', 'compile') {
    $module = "backend-$backend"
    $modules += $module
    $runtime += $module
    if ($backend -eq 'spark') { $jvm += '@' + (Join-Path $root 'config/spark-jvm.options') }
    if ($backend -eq 'hop') { $jvm += @('-Duser.language=en', '-Duser.country=US') }
}
$classPath = foreach ($module in $modules) {
    $jar = Join-Path $root "$module/target/$module-$version.jar"
    if (!(Test-Path -LiteralPath $jar)) {
        [Console]::Error.WriteLine("Missing $jar. Run mvn clean verify with Java 21.")
        exit 1
    }
    $jar
}
$classPath += foreach ($module in $runtime) { Join-Path $root "$module/target/runtime/*" }
& $java @jvm -cp ($classPath -join [IO.Path]::PathSeparator) com.etldsl.cli.Etl @args
exit $LASTEXITCODE
