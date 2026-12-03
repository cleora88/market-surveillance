$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
docker compose ps
docker compose exec -T -e REDIS_TEST_URL=redis://redis:6379/1 -e KAFKA_TEST_BOOTSTRAP=redpanda:9092 -e QUESTDB_TEST_URL=http://questdb:9000 dagster-web python -m pytest --junitxml=/app/artifacts/final-tests.xml
if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed' }
docker compose exec -T dagster-web python scripts/integration.py
if ($LASTEXITCODE -ne 0) { throw 'Integration test failed' }
docker compose exec -T dagster-web python scripts/check_enhancements.py
if ($LASTEXITCODE -ne 0) { throw 'Enhanced analytics checks failed' }

docker compose exec -T dagster-web python scripts/check_dashboards.py
if ($LASTEXITCODE -ne 0) { throw 'Dashboard query checks failed' }
