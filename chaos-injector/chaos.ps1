param(
 [Parameter(Mandatory=$true)][ValidateSet('degrade','recover','stop','start','delay','loss','partition','clear','cpu')][string]$Action,
 [ValidateSet('n1','n2','n3')][string]$Node = 'n1',
 [ValidateRange(1,10000)][int]$Value = 200,
 [ValidateRange(1,3600)][int]$Seconds = 15,
 [string]$URL = ''
)
$ErrorActionPreference = 'Stop'
if (-not $URL) { $URL = "http://127.0.0.1:$(8000+[int]$Node.Substring(1))" }
if ($Action -in @('degrade','recover')) {
 $body = @{degraded=($Action -eq 'degrade')} | ConvertTo-Json
 Invoke-RestMethod -Method Post -Uri "$URL/api/chaos" -ContentType 'application/json' -Body $body
 return
}
$root = Split-Path $PSScriptRoot -Parent
$compose = @('compose','-f',(Join-Path $root 'deploy/docker/compose.yaml'),'-f',(Join-Path $root 'deploy/docker/compose.chaos.yaml'))
switch ($Action) {
 'stop' { & docker @compose stop -t 0 $Node }
 'start' { & docker @compose start $Node }
 'delay' { & docker @compose exec -T --user root $Node tc qdisc replace dev eth0 root netem delay "${Value}ms" }
 'loss' {
  if ($Value -gt 100) { throw 'Loss percentage must be <= 100 (pass -Value).' }
  & docker @compose exec -T --user root $Node tc qdisc replace dev eth0 root netem loss "$Value%"
 }
 'partition' { & docker @compose exec -T --user root $Node tc qdisc replace dev eth0 root netem loss '100%' }
 'clear' { & docker @compose exec -T --user root $Node tc qdisc del dev eth0 root }
 'cpu' { & docker @compose exec -T $Node stress-ng --cpu 2 --timeout "${Seconds}s" }
}
if ($LASTEXITCODE -ne 0) { throw 'Docker chaos command failed. Network faults require the chaos Compose override at startup.' }