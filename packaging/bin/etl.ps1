$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java -CommandType Application).Source }
$backend = ''
for ($index = 0; $index -lt $args.Count; $index++) {
    if ($args[$index] -eq '--') { break }
    if ($args[$index] -eq '--backend' -and ($index + 1) -lt $args.Count) {
        $backend = $args[$index + 1].ToLowerInvariant()
        $index++
    } elseif ($args[$index] -match '^--backend=(.+)$') {
        $backend = $Matches[1].ToLowerInvariant()
    }
}

$classPath = @(Join-Path $root 'lib/core/*')
$jvm = @()
if ($backend -in 'hop', 'spark') {
    $classPath += Join-Path $root 'lib/shared/*'
    $classPath += Join-Path $root "lib/$backend/*"
    if ($backend -eq 'spark') { $jvm += '@' + (Join-Path $root 'config/spark-jvm.options') }
    else { $jvm += @('-Duser.language=en', '-Duser.country=US') }
}
& $java @jvm -cp ($classPath -join [IO.Path]::PathSeparator) com.etldsl.cli.Etl @args
exit $LASTEXITCODE
