param([switch]$SkipBuild, [switch]$SyntheticTest)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
docker info --format '{{.ServerVersion}}'
if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop with the Linux engine, then retry.' }
docker compose config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Invalid Compose configuration' }
if (-not $SkipBuild) {
    docker compose build
    if ($LASTEXITCODE -ne 0) { throw 'Image build failed' }
}
if ($SyntheticTest) {
    $env:FEED_MODE = 'synthetic'
    docker compose --profile testing up -d
} else {
    $localSettings = Get-Content -LiteralPath .env -Raw
    if ($localSettings -notmatch '(?m)^FINNHUB_API_KEY=.+') { throw 'Set your own FINNHUB_API_KEY in .env before starting the live project. Use -SyntheticTest for tests only.' }
    docker compose --profile testing stop synthetic-feed
    $env:FEED_MODE = 'finnhub'
    docker compose up -d
}
if ($LASTEXITCODE -ne 0) { throw 'Startup failed; inspect docker compose logs' }
Write-Host 'Grafana: http://localhost:3000 | Dagster: http://localhost:3001 | Flink: http://localhost:8081'
Write-Host 'The Dagster watchdog submits Flink automatically. Allow initial startup and one minute for candles.'
