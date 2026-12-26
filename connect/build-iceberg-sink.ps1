# Builds the Apache Iceberg Kafka Connect sink from source (Iceberg publishes no ready-made zip)
# and unpacks it into connect\plugins\iceberg-sink\lib. Everything runs inside a JDK container,
# so you need neither Java nor Git on Windows. The source and Gradle caches stay in the Docker
# volume "iceberg-build", so a second run is fast.
#   .\connect\build-iceberg-sink.ps1                  # version from .env (ICEBERG_VERSION), else 1.11.0
#   .\connect\build-iceberg-sink.ps1 -Version 1.10.0
param([string]$Version = "")
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
if (-not $Version) {
    $envFile = Join-Path (Split-Path -Parent $here) ".env"
    $line = if (Test-Path $envFile) { Select-String -Path $envFile -Pattern '^ICEBERG_VERSION=(.+)$' } else { $null }
    $Version = if ($line) { $line.Matches[0].Groups[1].Value.Trim() } else { "1.11.0" }
}
$out = Join-Path $here "plugins"
New-Item -ItemType Directory -Force -Path $out | Out-Null
Write-Host "Building the Iceberg $Version Kafka Connect runtime. The first build takes a while."

docker run --rm -e "VERSION=$Version" -v iceberg-build:/work -v "${out}:/out" -v "${here}:/scripts:ro" `
    eclipse-temurin:17-jdk bash /scripts/build-iceberg-sink.sh
if ($LASTEXITCODE -ne 0) { throw "Iceberg sink build failed" }
Write-Host "Done: $out\iceberg-sink\lib"
Write-Host "Next: docker compose --profile stream build"
