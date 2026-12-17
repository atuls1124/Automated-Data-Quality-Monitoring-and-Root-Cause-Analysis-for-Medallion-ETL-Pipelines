$ErrorActionPreference = "Stop"
$VenvPython = Join-Path $PSScriptRoot "..\.venv\Scripts\python.exe"
& $VenvPython (Join-Path $PSScriptRoot "demo.py")
