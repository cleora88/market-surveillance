$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$cleanArgs = @('compose','--profile','testing','-p','market-surveillance-cleancheck','-f','compose.yaml','-f','infra/compose.clean.yaml')
if (Test-Path -LiteralPath artifacts/integration.json) {
    Copy-Item -LiteralPath artifacts/integration.json -Destination artifacts/integration-primary.json
}
try {
    docker compose stop
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop primary project safely' }
    & docker @cleanArgs up -d
    if ($LASTEXITCODE -ne 0) { throw 'Clean environment startup failed' }
    $ready = $false
    $deadline = (Get-Date).AddSeconds(200)
    while ((Get-Date) -lt $deadline) {
        try {
            $jobs = Invoke-RestMethod -Uri 'http://127.0.0.1:8082/jobs/overview' -TimeoutSec 5
            if (@($jobs.jobs | Where-Object { $_.name -eq 'market-live-analytics' -and $_.state -eq 'RUNNING' }).Count -eq 1) {
                $ready = $true
                break
            }
        } catch { }
        Start-Sleep -Seconds 2
    }
    if (-not $ready) { throw 'Dagster did not start the clean Flink job automatically' }
    & docker @cleanArgs exec -T dagster-web python scripts/integration.py > artifacts-clean-integration.log 2>&1
    if ($LASTEXITCODE -ne 0) { throw 'Clean end-to-end fixture failed' }
    Copy-Item -LiteralPath artifacts/integration.json -Destination artifacts/clean-integration.json
    & docker @cleanArgs ps --format json | Set-Content artifacts/clean-services.jsonl
    & docker @cleanArgs logs --tail 80 dagster-daemon > artifacts-clean-dagster.log 2>&1
    $data = Invoke-RestMethod -Uri 'http://127.0.0.1:9001/exec?query=SELECT%20count()%20AS%20n%20FROM%20market_events' -TimeoutSec 10
    if ($data.dataset[0][0] -le 0) { throw 'Clean database remained empty' }
    @{status='passed';project='market-surveillance-cleancheck';fresh_volumes=$true;
      automatic_dagster_submission=$true;market_records=$data.dataset[0][0];
      integration='passed'} | ConvertTo-Json | Set-Content artifacts/clean-start.json
} finally {
    # Only the explicitly named temporary acceptance project is removed.
    & docker @cleanArgs down --volumes > artifacts-clean-teardown.log 2>&1
    docker compose up -d
    if ($LASTEXITCODE -ne 0) { throw 'Primary project restore failed; run scripts/start.ps1 -SkipBuild' }
}
