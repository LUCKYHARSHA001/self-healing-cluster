param(
 [ValidateSet('start','stop')][string]$Action = 'start',
 [switch]$Reactive,
 [ValidateSet(3,5)][int]$Count = 3
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$backend = Join-Path $root 'backend'
$pidFile = Join-Path $PSScriptRoot 'local-pids.json'
if ($Action -eq 'stop') {
 if (Test-Path $pidFile) {
  $records = Get-Content $pidFile -Raw | ConvertFrom-Json
  foreach ($record in $records) {
   $process = Get-Process -Id $record.Id -ErrorAction SilentlyContinue
   if ($process -and $process.ProcessName -eq 'cluster-node' -and $process.StartTime.ToUniversalTime().ToString('o') -eq $record.StartTime) {
    Stop-Process -Id $record.Id
   }
  }
  Remove-Item $pidFile
 }
 return
}
if (Test-Path $pidFile) { throw 'PID file exists. Run local.ps1 stop first.' }
$bin = Join-Path $backend 'bin'
New-Item -ItemType Directory -Force $bin | Out-Null
Push-Location $backend
try {
 & go build -o (Join-Path $bin 'cluster-node.exe') ./cmd/node
 if ($LASTEXITCODE -ne 0) { throw 'Node build failed' }
 & go build -o (Join-Path $bin 'client.exe') ./cmd/client
 if ($LASTEXITCODE -ne 0) { throw 'Client build failed' }
} finally { Pop-Location }
$peers = (1..$Count | ForEach-Object { "n$_=127.0.0.1:$(5000+$_)" }) -join ','
$records = @()
try {
 foreach ($i in 1..$Count) {
  $data = Join-Path $PSScriptRoot "local-data/n$i"
  New-Item -ItemType Directory -Force $data | Out-Null
  $args = @('-id', "n$i", '-peers', $peers, '-grpc', "127.0.0.1:$(5000+$i)", '-http', "127.0.0.1:$(8000+$i)", '-data', "`"$data`"", '-dashboard', "`"$(Join-Path $root 'dashboard')`"", '-allow-chaos', "-self-healing=$((!$Reactive).ToString().ToLower())")
  $process = Start-Process -FilePath (Join-Path $bin 'cluster-node.exe') -ArgumentList $args -PassThru -RedirectStandardOutput (Join-Path $data 'stdout.log') -RedirectStandardError (Join-Path $data 'stderr.log')
  $records += @{Id=$process.Id;StartTime=$process.StartTime.ToUniversalTime().ToString('o')}
 }
 $records | ConvertTo-Json | Set-Content $pidFile
 Start-Sleep -Seconds 2
 foreach ($record in $records) { if (-not (Get-Process -Id $record.Id -ErrorAction SilentlyContinue)) { throw 'Node exited: inspect local-data stderr.log' } }
 Write-Host 'Cluster started. Dashboard: http://127.0.0.1:8001'
 Write-Host 'Do not share data directories between nodes. Stop before changing membership.'
} catch {
 foreach ($record in $records) { Stop-Process -Id $record.Id -ErrorAction SilentlyContinue }
 if (Test-Path $pidFile) { Remove-Item $pidFile }
 throw
}