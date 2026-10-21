# Real-time stock market surveillance

**Titre : Pipeline Big Data de surveillance boursière en temps réel : détection d’anomalies, alertes et rejeu historique**

University project using every assigned technology: WebSocket, Redpanda, Dagster, QuestDB, Redis Streams, Flink SQL, and Grafana.

## Current status

The complete synthetic pipeline is implemented and verified: 24 tests, end-to-end incident checks, replay benchmarks, restart/checkpoint recovery, and fresh-volume startup. All required tools are used. Finnhub adapter code is included; actual live exchange access remains unverified without your API key. See [TODO.md](TODO.md) and [validation results](docs/validation.md).

## User interfaces

Grafana is the frontend: market overview, alert history, pipeline health, and replay results. Dagster is the operations UI for imports, checks, reports, and replay jobs. A custom React frontend is outside the initial scope.

## Planned execution

Run locally using Docker Compose. Containers isolate Python dependencies from the host. The default deterministic synthetic stock feed uses a real WebSocket connection and is clearly labeled synthetic. Switch to the included Finnhub adapter for real equity trades after supplying your own credentials. Synthetic mode supports development outside market hours; it does not fulfill the live-market access milestone by itself.

No provider subscription has been selected or purchased. Real feed access, credentials, subscription permissions, instrument coverage, and delayed versus real-time status must be verified during Part 3.

## Project documents

- [Implementation checklist](TODO.md)
- [Architecture and tool responsibilities](docs/architecture.md)
- [Event contracts](docs/data-contracts.md)
- [Decisions and environment](docs/decisions.md)
- [Start, stop, replay and troubleshoot](docs/runbook.md)
- [Real stock-provider setup](docs/provider-setup.md)
- [Presentation demo sequence](docs/demo.md)

## Get the project

Clone this repository with Git, then enter the project folder:

```powershell
git clone https://github.com/cleora88/market-surveillance.git
cd market-surveillance
```

The [UIR project report](output/pdf/UIR_Market_Surveillance_Report.pdf) is included.

## Quick start (PowerShell)

```powershell
./scripts/start.ps1
```

Grafana: http://localhost:3000 (admin / password in .env). Dagster: http://localhost:3001. Flink: http://localhost:8081. The default synthetic feed needs no account. Allow the first downloads/build to finish and wait one minute for final candles. Run `./scripts/verify.ps1` for automated validation.

## Reference documentation

- Redpanda/Flink integration: https://www.redpanda.com/blog/stream-processing-apache-flink-etl
- QuestDB/Grafana integration: https://questdb.com/docs/integrations/visualization/grafana/
- Redis Streams: https://redis.io/docs/latest/develop/data-types/streams/
- Dagster: https://docs.dagster.io/

Docker builds use requirements.lock, captured from the verified Linux image. requirements.txt is the smaller direct-dependency list for development.

