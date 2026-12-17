param(
    [switch]$Strict
)

$ErrorActionPreference = "Stop"
Write-Host "=== Environment Check (Windows) ===" -ForegroundColor Cyan

$VenvPython = Join-Path $PSScriptRoot "..\.venv\Scripts\python.exe"
if (-not (Test-Path $VenvPython)) {
    Write-Error "Python 3.11 venv not found at $VenvPython. Run: py -3.11 -m venv .venv"
}

$pyVer = & $VenvPython --version 2>&1
Write-Host "[OK] Python: $pyVer" -ForegroundColor Green

if ($env:JAVA_HOME) {
    Write-Host "[OK] JAVA_HOME: $env:JAVA_HOME" -ForegroundColor Green
} else {
    Write-Warning "JAVA_HOME is not set. PySpark requires Java 17 or 21."
}

$ErrorActionPreference = "Continue"
$javaVer = cmd /c "java -version 2>&1" | Select-Object -First 1
Write-Host "[OK] Java: $javaVer" -ForegroundColor Green

$sparkCheck = & $VenvPython -c "import pyspark; from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[1]').appName('env_check').getOrCreate(); print('Spark:', s.version); s.stop()" 2>&1
$ErrorActionPreference = "Stop"
if ($LASTEXITCODE -ne 0) {
    Write-Host $sparkCheck -ForegroundColor Red
    Write-Error "PySpark local mode check failed."
}
Write-Host "[OK] PySpark local mode verified." -ForegroundColor Green

& $VenvPython -c "import great_expectations, sklearn, scipy, statsmodels, streamlit, sqlalchemy, yaml; print('[OK] Core Python libraries imported successfully.')"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Core library import check failed."
}

$ramGB = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 2)
$freeGB = [math]::Round((Get-PSDrive C).Free / 1GB, 2)
Write-Host "[INFO] RAM: ${ramGB} GB | Free Disk (C:): ${freeGB} GB" -ForegroundColor Cyan

if (Get-Command docker -ErrorAction SilentlyContinue) {
    Write-Host "[OK] Docker available." -ForegroundColor Green
} else {
    Write-Host "[INFO] Docker not installed -> using SQLite + Python scheduler fallback." -ForegroundColor Yellow
}

Write-Host "=== Environment Check PASSED ===" -ForegroundColor Green
