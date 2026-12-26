# Fencing an old primary (E4): wipe its data and bring it back as a standby of the current primary.
# Its entry point finds the running primary, clones it with pg_basebackup and starts streaming.
# The faster alternative is pg_rewind (wal_log_hints = on is set); wiping is simpler and always works.
#   .\ddia\pg_rebuild.ps1 -Node pg1
param([Parameter(Mandatory = $true)][ValidateSet("pg1", "pg2", "pg3")][string]$Node)
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
Push-Location (Split-Path -Parent $here)
try {
    docker compose --profile source stop $Node
    docker compose --profile source rm -f $Node
    docker volume rm "csc5355_$Node-data"
    docker compose --profile source up -d --no-deps $Node

    Write-Host "waiting for $Node to stream from the primary..."
    $primary = $null
    for ($i = 0; $i -lt 90 -and -not $primary; $i++) {
        Start-Sleep -Seconds 2
        foreach ($n in @("pg1", "pg2", "pg3")) {
            # a node that is still starting refuses connections: with ErrorActionPreference Stop that would end the script
            $state = try { docker exec "csc5355-$n-1" psql -U postgres -d shop -tAc "select state from pg_stat_replication where application_name = '$Node'" 2>$null } catch { $null }
            if (($state | Out-String).Trim() -eq "streaming") { $primary = $n; break }
        }
    }
    if (-not $primary) { throw "$Node is not streaming yet: check 'docker compose logs $Node'" }

    $slots = (docker exec "csc5355-$primary-1" psql -U postgres -d shop -tAc "select string_agg(slot_name, ',') from pg_replication_slots where slot_type = 'physical' and active" | Out-String).Trim()
    docker exec "csc5355-$primary-1" psql -U postgres -d shop -tAc "alter system set synchronized_standby_slots = '$slots'" | Out-Null
    docker exec "csc5355-$primary-1" psql -U postgres -d shop -tAc "select pg_reload_conf()" | Out-Null
    docker exec "csc5355-$primary-1" psql -U postgres -d shop -c "select application_name, state, sync_state from pg_stat_replication"
    Write-Host "$Node is a standby of $primary again; synchronized_standby_slots = '$slots'" -ForegroundColor Green
} finally {
    Pop-Location
}
