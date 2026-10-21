$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
docker compose stop
if ($LASTEXITCODE -ne 0) { throw 'Could not stop project services' }
Write-Host 'Services stopped. Persistent data has been retained.'
