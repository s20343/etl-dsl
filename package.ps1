#requires -Version 7.0
param(
    [string]$Maven = 'mvn',
    [string[]]$MavenArguments = @(),
    [switch]$UseBuiltJars
)

$ErrorActionPreference = 'Stop'
$root = $PSScriptRoot
$version = ([xml](Get-Content -LiteralPath (Join-Path $root 'pom.xml') -Raw)).project.version
$distribution = Join-Path $root 'output/distribution'
$target = Join-Path $distribution "etl-dsl-$version.zip"
$timestamp = [DateTimeOffset]::new(2000, 1, 1, 0, 0, 0, [TimeSpan]::Zero)

if (!$UseBuiltJars) {
    Push-Location -LiteralPath $root
    try {
        & $Maven @MavenArguments clean package -DskipTests
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally {
        Pop-Location
    }
}

function Get-Runtime([string]$Module) {
    $files = @{}
    $path = Join-Path $root "$Module/target/runtime"
    foreach ($jar in Get-ChildItem -LiteralPath $path -File -Filter '*.jar') {
        $files[$jar.Name] = $jar
    }
    if ($files.Count -eq 0) { throw "Runtime libraries are missing in $path. Run the package build." }
    return $files
}

function Test-SameJar($First, $Second) {
    return $First.Length -eq $Second.Length -and
        (Get-FileHash -LiteralPath $First.FullName).Hash -eq (Get-FileHash -LiteralPath $Second.FullName).Hash
}

$core = Get-Runtime 'cli'
$hop = Get-Runtime 'backend-hop'
$spark = Get-Runtime 'backend-spark'
foreach ($engine in @($hop, $spark)) {
    foreach ($name in @($engine.Keys)) {
        if ($core.ContainsKey($name) -and (Test-SameJar $core[$name] $engine[$name])) {
            $engine.Remove($name)
        }
    }
}
$shared = @{}
foreach ($name in @($hop.Keys)) {
    if ($spark.ContainsKey($name) -and (Test-SameJar $hop[$name] $spark[$name])) {
        $shared[$name] = $hop[$name]
        $hop.Remove($name)
        $spark.Remove($name)
    }
}

$entries = [System.Collections.Generic.SortedDictionary[string, string]]::new([StringComparer]::Ordinal)
foreach ($module in 'cli', 'compiler-core', 'backend-api', 'backend-hop', 'backend-spark') {
    $folder = $module -replace '^backend-(hop|spark)$', '$1'
    if ($folder -eq $module) { $folder = 'core' }
    $name = "$module-$version.jar"
    $entries.Add("lib/$folder/$name", (Join-Path $root "$module/target/$name"))
}
$runtimeFolders = @{ core = $core; shared = $shared; hop = $hop; spark = $spark }
$dependencies = [System.Collections.Generic.SortedDictionary[string, string]]::new([StringComparer]::Ordinal)
foreach ($folder in $runtimeFolders.Keys) {
    foreach ($jar in $runtimeFolders[$folder].Values) {
        $path = "lib/$folder/$($jar.Name)"
        $entries.Add($path, $jar.FullName)
        $dependencies.Add($path, $jar.FullName)
    }
}

$entries.Add('bin/etl.ps1', (Join-Path $root 'packaging/bin/etl.ps1'))
$entries.Add('bin/etl', (Join-Path $root 'packaging/bin/etl'))
$entries.Add('README.md', (Join-Path $root 'packaging/README.md'))
$entries.Add('config/spark-jvm.options', (Join-Path $root 'config/spark-jvm.options'))
foreach ($example in 'revenue', 'invalid-type', 'postgres-query', 'parameterized-report', 'multiple-files', 'quality-reject') {
    $entries.Add("examples/$example.etl", (Join-Path $root "examples/$example.etl"))
}
foreach ($dataset in 'customers.csv', 'orders.csv', 'json-orders.json', 'quality-records.csv') {
    $entries.Add("datasets/$dataset", (Join-Path $root "datasets/$dataset"))
}

New-Item -ItemType Directory -Force -Path $distribution | Out-Null
$temporary = Join-Path $distribution ("pack-" + [Guid]::NewGuid().ToString('N') + '.zip')
try {
    $archive = [IO.Compression.ZipFile]::Open($temporary, [IO.Compression.ZipArchiveMode]::Create)
    try {
        foreach ($entry in $entries.GetEnumerator()) {
            $level = if ($entry.Key.EndsWith('.jar')) { [IO.Compression.CompressionLevel]::NoCompression }
                     else { [IO.Compression.CompressionLevel]::Optimal }
            $copy = $archive.CreateEntry($entry.Key, $level)
            $copy.LastWriteTime = $timestamp
            $input = [IO.File]::OpenRead($entry.Value)
            try {
                $output = $copy.Open()
                try { $input.CopyTo($output) } finally { $output.Dispose() }
            } finally {
                $input.Dispose()
            }
        }

        $index = [Collections.Generic.List[string]]::new()
        $index.Add('Third-party JARs retain their original upstream license and attribution entries.')
        $index.Add('Embedded notices are also copied here where present. The JARs have not been merged or repacked.')
        $index.Add('')
        foreach ($dependency in $dependencies.GetEnumerator()) {
            $jar = [IO.Compression.ZipFile]::OpenRead($dependency.Value)
            try {
                $notices = @($jar.Entries | Where-Object {
                    $_.Length -gt 0 -and $_.FullName -match '(?i)(^|/)(license|notice|copyright|copying|dependencies)([-._][^/]*)?$' -and
                    $_.FullName -notmatch '(^/|(^|/)\.\.(/|$)|[\\:])'
                } | Sort-Object FullName)
                $index.Add("$($dependency.Key) ($($notices.Count) embedded notices copied)")
                foreach ($notice in $notices) {
                    $prefix = $dependency.Key.Substring('lib/'.Length)
                    $copy = $archive.CreateEntry("LICENSES/$prefix/$($notice.FullName)")
                    $copy.LastWriteTime = $timestamp
                    $input = $notice.Open()
                    try {
                        $output = $copy.Open()
                        try { $input.CopyTo($output) } finally { $output.Dispose() }
                    } finally {
                        $input.Dispose()
                    }
                }
            } finally {
                $jar.Dispose()
            }
        }
        $copy = $archive.CreateEntry('LICENSES/THIRD-PARTY-NOTICES.txt')
        $copy.LastWriteTime = $timestamp
        $writer = [IO.StreamWriter]::new($copy.Open())
        try {
            foreach ($line in $index) { $writer.WriteLine($line) }
        } finally {
            $writer.Dispose()
        }
    } finally {
        $archive.Dispose()
    }
    [IO.File]::Move($temporary, $target, $true)
} finally {
    if (Test-Path -LiteralPath $temporary) { Remove-Item -LiteralPath $temporary }
}
Write-Output $target
