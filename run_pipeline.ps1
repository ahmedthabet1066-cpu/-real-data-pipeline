$ErrorActionPreference = "Stop"

$ProjectRoot = $PSScriptRoot
$RuntimeRoot = Join-Path $HOME "hadoop-runtime"

# Keep existing environment overrides. Otherwise, use the local runtime
# directory when it exists; Java can also be resolved from the system PATH.
if (-not $env:JAVA_HOME) {
    $DefaultJavaHome = Join-Path $RuntimeRoot "jdk-17.0.21.1+2-jre"
    if (Test-Path -LiteralPath $DefaultJavaHome) {
        $env:JAVA_HOME = $DefaultJavaHome
    }
}

if (-not $env:HADOOP_HOME) {
    $DefaultHadoopHome = Join-Path $RuntimeRoot "hadoop-3.5.0"
    if (Test-Path -LiteralPath $DefaultHadoopHome) {
        $env:HADOOP_HOME = $DefaultHadoopHome
    }
}

# Add runtime folders only when they are configured and present.
$PathEntries = @()
if ($env:JAVA_HOME) {
    $JavaBin = Join-Path $env:JAVA_HOME "bin"
    if (-not (Test-Path -LiteralPath $JavaBin)) {
        throw "JAVA_HOME is set, but its bin directory was not found: $JavaBin"
    }
    $PathEntries += $JavaBin
}

if ($env:HADOOP_HOME) {
    $HadoopBin = Join-Path $env:HADOOP_HOME "bin"
    if (-not (Test-Path -LiteralPath $HadoopBin)) {
        throw "HADOOP_HOME is set, but its bin directory was not found: $HadoopBin"
    }
    $PathEntries += $HadoopBin
}

if ($PathEntries.Count -gt 0) {
    $env:PATH = (($PathEntries -join ";") + ";" + $env:PATH)
}

$Python = Get-Command python -ErrorAction Stop
$PipelineScript = Join-Path $ProjectRoot "src\ingestion.py"

Write-Host "Python executable: $($Python.Source)"
Write-Host "Running sales data pipeline..."

& $Python.Source $PipelineScript
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

exit 0
