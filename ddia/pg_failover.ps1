# E4: manual failover of the Postgres primary, following the book's steps (DDIA ch. 6, pp. 268-270):
#   1. make sure the old primary is really gone (otherwise: split brain)
#   2. choose the most up-to-date standby (highest replayed WAL position)
#   3. promote it
#   4. give it physical slots for the remaining standby and make logical decoding wait for that standby
#   5. point Debezium at the new primary (the synced failover slot lets it resume where it stopped)
# The remaining standby finds the new primary by itself: its primary_conninfo lists pg1,pg2,pg3 with
# target_session_attrs=read-write. The writers do the same.
#
#   .\ddia\pg_failover.ps1                     # after: docker compose kill pg1
#   .\ddia\pg_failover.ps1 -NewPrimary pg3
#   .\ddia\pg_failover.ps1 -Force              # promote although a primary still runs: creates a split brain on purpose
param(
    [string]$NewPrimary = "",
    [string]$ConnectUrl = "http://localhost:8083",
    [switch]$Force
)
$ErrorActionPreference = "Stop"
$nodes = @("pg1", "pg2", "pg3")
$t0 = Get-Date

function Q([string]$node, [string]$sql) {
    $out = docker exec "csc5355-$node-1" psql -U postgres -d shop -tAc $sql 2>$null
    if ($null -eq $out) { return "" } else { return ($out | Out-String).Trim() }
}
function Running([string]$node) { (docker inspect -f "{{.State.Running}}" "csc5355-$node-1" 2>$null) -eq "true" }
function Step([string]$text) { Write-Host ("[{0:HH:mm:ss.fff}] {1}" -f (Get-Date), $text) -ForegroundColor Cyan }

# 1. is a primary still alive?
$alive = $nodes | Where-Object { (Running $_) -and ((Q $_ "select not pg_is_in_recovery()") -eq "t") }
if ($alive -and -not $Force) {
    throw "$alive is still running as primary. Stop or kill it first, or use -Force to create a split brain on purpose."
}
if ($alive) { Write-Warning "$alive is still a primary: promoting another node creates a split brain (E4 demo)" }

# 2. the most advanced standby
$candidates = foreach ($n in $nodes) {
    if ((Running $n) -and ((Q $n "select pg_is_in_recovery()") -eq "t")) {
        $lsn = Q $n "select pg_wal_lsn_diff(coalesce(pg_last_wal_replay_lsn(), '0/0'), '0/0')"
        [pscustomobject]@{ Node = $n; ReplayedBytes = [decimal]$lsn }
    }
}
if (-not $candidates) { throw "no running standby to promote" }
$candidates | Format-Table -AutoSize | Out-Host
if (-not $NewPrimary) { $NewPrimary = ($candidates | Sort-Object ReplayedBytes -Descending | Select-Object -First 1).Node }
Step "promoting $NewPrimary"

# 3. promote (waits up to 60 s for the promotion to finish)
$ok = Q $NewPrimary "select pg_promote(true, 60)"
if ($ok -ne "t") { throw "pg_promote did not complete on $NewPrimary" }
Step "$NewPrimary is primary"

# 4. slots for the running standbys; logical decoding waits only for those
$standbys = $nodes | Where-Object { $_ -ne $NewPrimary -and $_ -notin $alive -and (Running $_) }
foreach ($s in $standbys) {
    Q $NewPrimary "select pg_create_physical_replication_slot('${s}_slot') where not exists (select 1 from pg_replication_slots where slot_name = '${s}_slot')" | Out-Null
}
$slotList = ($standbys | ForEach-Object { "${_}_slot" }) -join ","
Q $NewPrimary "alter system set synchronized_standby_slots = '$slotList'" | Out-Null
# the standbys were cloned before pg-setup switched pg1 to quorum commit, so the promoted node runs
# asynchronously until this line: give it the same quorum rule as the old primary
Q $NewPrimary "alter system set synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'" | Out-Null
Q $NewPrimary "select pg_reload_conf()" | Out-Null
Step "synchronized_standby_slots = '$slotList', synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'"
Write-Host "Debezium's slot on $($NewPrimary):"
docker exec "csc5355-$NewPrimary-1" psql -U postgres -d shop -c "select slot_name, slot_type, active, failover, synced from pg_replication_slots" | Out-Host

# 5. repoint Debezium
try {
    $cfg = Invoke-RestMethod "$ConnectUrl/connectors/shop-cdc/config"
    $cfg.'database.hostname' = $NewPrimary
    Invoke-RestMethod -Method Put -Uri "$ConnectUrl/connectors/shop-cdc/config" -ContentType "application/json" -Body ($cfg | ConvertTo-Json) | Out-Null
    # Connect answers 415 to a POST without a JSON content type (the config change above restarts the task anyway)
    Invoke-RestMethod -Method Post -Uri "$ConnectUrl/connectors/shop-cdc/restart?includeTasks=true" -ContentType "application/json" -Body "{}" | Out-Null
    Step "Debezium now reads from $NewPrimary"
} catch {
    Write-Warning "could not update the Debezium connector: $_"
}

Write-Host ("Failover finished in {0:N1} s." -f ((Get-Date) - $t0).TotalSeconds) -ForegroundColor Green
Write-Host "FENCING: do not 'docker start' the old primary as it is. Rebuild it as a standby:"
Write-Host "  .\ddia\pg_rebuild.ps1 -Node <old primary>"
