# Builds and runs three real node processes using fresh temporary state.
# Uses non-default ports and always stops only the processes it created.
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$backend = Join-Path $root 'backend'
$temp = Join-Path ([IO.Path]::GetTempPath()) "raft-smoke-$([guid]::NewGuid())"
New-Item -ItemType Directory $temp | Out-Null
$processes = @()
Push-Location $backend
try {
 & go build -o (Join-Path $temp 'node.exe') ./cmd/node
 if ($LASTEXITCODE -ne 0) { throw 'build node failed' }
 & go build -o (Join-Path $temp 'client.exe') ./cmd/client
 if ($LASTEXITCODE -ne 0) { throw 'build client failed' }
 $peers = 'n1=127.0.0.1:15001,n2=127.0.0.1:15002,n3=127.0.0.1:15003'
 foreach ($i in 1..3) {
  $args = @('-id',"n$i",'-peers',$peers,'-grpc',"127.0.0.1:$(15000+$i)",'-http',"127.0.0.1:$(18000+$i)",'-data',"`"$(Join-Path $temp "n$i")`"",'-dashboard',"`"$(Join-Path $root 'dashboard')`"",'-allow-chaos')
  $processes += Start-Process -FilePath (Join-Path $temp 'node.exe') -ArgumentList $args -PassThru -RedirectStandardOutput (Join-Path $temp "n$i.out") -RedirectStandardError (Join-Path $temp "n$i.err")
 }
 $urls = 'http://127.0.0.1:18001,http://127.0.0.1:18002,http://127.0.0.1:18003'
 Start-Sleep -Seconds 3
 & (Join-Path $temp 'client.exe') -nodes $urls set smoke persisted
 if ($LASTEXITCODE -ne 0) { throw 'write failed' }
 & (Join-Path $temp 'client.exe') -nodes $urls get smoke
 if ($LASTEXITCODE -ne 0) { throw 'read failed' }
 & (Join-Path $temp 'client.exe') -nodes $urls transfer
 if ($LASTEXITCODE -ne 0) { throw 'transfer failed' }
 $page = Invoke-WebRequest -UseBasicParsing -Uri 'http://127.0.0.1:18001/'
 if ($page.Content -notmatch 'Self-Healing Cluster') { throw 'dashboard not served' }
 & go run ./cmd/benchmark -nodes $urls -duration 5s -mode degrade -trigger-after 1s -out (Join-Path $temp 'benchmark.csv')
 if ($LASTEXITCODE -ne 0) { throw 'benchmark failed' }
 $rows = Import-Csv (Join-Path $temp 'benchmark.csv')
 if (-not ($rows | Where-Object { $_.kind -eq 'replacement_commit' })) { throw 'automatic transfer was not observed' }
 & (Join-Path $temp 'client.exe') -nodes $urls get smoke
 if ($LASTEXITCODE -ne 0) { throw 'post-transfer read failed' }
 Write-Output 'PASS: three-process election, write/read, manual transfer, automatic degradation transfer, dashboard HTTP, benchmark CSV'
} finally {
 foreach ($process in $processes) {
  if (-not $process.HasExited) { Stop-Process -Id $process.Id -ErrorAction SilentlyContinue; $process.WaitForExit() }
 }
 Pop-Location
 # Keep logs and CSV for reproducibility; this directory contains only test data.
 Write-Output "Smoke artifacts: $temp"
}