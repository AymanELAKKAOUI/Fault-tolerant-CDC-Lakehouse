# Creates or updates the two connectors (PUT is idempotent) and prints their status.
#   .\connect\register.ps1              # both
#   .\connect\register.ps1 -SourceOnly  # Debezium only
#   .\connect\register.ps1 -SinkOnly    # Iceberg sink only
param(
    [string]$ConnectUrl = "http://localhost:8083",
    [switch]$SourceOnly,
    [switch]$SinkOnly
)
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path

function Register([string]$name, [string]$file) {
    $body = Get-Content (Join-Path $here $file) -Raw
    if ($name -eq "shop-cdc") {
        # after a failover the primary is not pg1 any more: point Debezium at whichever node is the primary now
        foreach ($n in "pg1", "pg2", "pg3") {
            $r = try { (docker exec "csc5355-$n-1" psql -U postgres -d shop -tAc "select pg_is_in_recovery()" 2>$null | Out-String).Trim() } catch { "" }
            if ($r -eq "f") { $body = $body -replace '"database.hostname"\s*:\s*"[^"]*"', ('"database.hostname": "' + $n + '"'); Write-Host "primary is $n"; break }
        }
    }
    Write-Host "PUT $name"
    Invoke-RestMethod -Method Put -Uri "$ConnectUrl/connectors/$name/config" -ContentType "application/json" -Body $body | Out-Null
    Start-Sleep -Seconds 5
    $s = Invoke-RestMethod "$ConnectUrl/connectors/$name/status"
    Write-Host ("  connector: {0} on {1}" -f $s.connector.state, $s.connector.worker_id)
    foreach ($t in $s.tasks) { Write-Host ("  task {0}: {1} on {2}" -f $t.id, $t.state, $t.worker_id) }
}

if (-not $SinkOnly)   { Register "shop-cdc" "shop-cdc.json" }
if (-not $SourceOnly) { Register "lakehouse-sink" "lakehouse-sink.json" }
