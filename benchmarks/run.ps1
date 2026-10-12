param(
 [ValidateSet('observe','transfer','degrade')][string]$Mode = 'observe',
 [ValidateRange(2,3600)][int]$Seconds = 30,
 [string]$Nodes = 'http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003'
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$data = Join-Path $PSScriptRoot 'data'
New-Item -ItemType Directory -Force $data | Out-Null
$output = Join-Path $data "$Mode-$(Get-Date -Format 'yyyyMMdd-HHmmss').csv"
Push-Location (Join-Path $root 'backend')
try {
 & go run ./cmd/benchmark -nodes $Nodes -mode $Mode -duration "${Seconds}s" -out $output
 if ($LASTEXITCODE -ne 0) { throw 'Benchmark failed' }
} finally { Pop-Location }