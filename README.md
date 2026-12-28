# Real-time stock market surveillance

A streaming data pipeline for collecting stock trades, calculating market indicators, and investigating alerts. Built for the UIR Big Data module, Group 19.

The application receives real Finnhub trades for **AAPL, MSFT, NVDA, AMZN, and GOOGL**. Synthetic events are reserved for tests. Grafana is the frontend; Dagster manages operational jobs.

![Market dashboard](artifacts/screenshots/market-enhanced.jpg)

## Architecture

```text
Finnhub WebSocket → collector → Redpanda → Flink SQL
                                            │
                            Redpanda result topics
                              ├─ history sink → QuestDB → Grafana
                              └─ Redis Streams → alert consumer → QuestDB

Dagster → streaming supervision, quality checks, daily summaries, replay
```

| Component | Technology | Responsibility |
| --- | --- | --- |
| Collection | WebSocket + Redpanda | Receive trades and buffer events |
| Orchestration | Dagster | Coordinate and supervise jobs |
| Relational storage | QuestDB | Retain trades, indicators, alerts, and metrics |
| NoSQL storage | Redis Streams | Distribute alerts with consumer acknowledgments |
| Processing | Flink SQL | Validate, deduplicate, aggregate, and detect anomalies |
| Visualization | Grafana | Explore prices, alerts, comparisons, and pipeline health |

Python connects the services. Docker Compose runs the local stack.

## Features

- One-minute OHLC candles, traded volume, and price changes.
- Five-minute arithmetic trade-price averages and quantity-weighted prices (VWAP).
- Fixed price/volume alerts and relative-volume alerts using recent observed activity.
- Live connection status and per-stock last-trade age.
- Stock comparison, daily rankings, and alert investigation links.
- Replay of recorded real trades, separate from the live stream.
- Broker backlog, throughput, processing delay, and recovery measurements.

## Run locally

### Requirements

- Docker Desktop with Linux containers and Docker Compose.
- PowerShell for the supplied startup and verification scripts.
- A Finnhub API key with access to the selected stock symbols.
- At least 10 GB of memory available to Docker is recommended.

### Setup

```powershell
git clone https://github.com/cleora88/market-surveillance.git
cd market-surveillance
Copy-Item .env.example .env
```

Edit `.env` and set `FINNHUB_API_KEY` to your own key. Keep `FEED_MODE=finnhub` for live data. `.env` is excluded from Git.

```powershell
./scripts/start.ps1
```

The first build downloads the pinned images and Python dependencies. Dagster automatically submits the live Flink job. Candles appear after their event-time windows close; quiet periods may take longer.

| Interface | Local address |
| --- | --- |
| Market dashboard | [localhost:3000/d/market-overview](http://localhost:3000/d/market-overview) |
| Stock comparison | [localhost:3000/d/market-comparison](http://localhost:3000/d/market-comparison) |
| Daily summary | [localhost:3000/d/market-summary](http://localhost:3000/d/market-summary) |
| Dagster | [localhost:3001](http://localhost:3001) |
| Flink | [localhost:8081](http://localhost:8081) |
| QuestDB | [localhost:9000](http://localhost:9000) |

Grafana uses username `admin` and the password in `GRAFANA_ADMIN_PASSWORD`. Configure it before the first startup. Host ports bind to loopback; these addresses are not public sharing links.

If another project already uses the Grafana or Dagster ports, see [running alongside another local project](docs/runbook.md#run-alongside-another-local-project).

### Check a fresh clone without a Finnhub key

From the repository directory with Docker Desktop running:

```powershell
./scripts/start.ps1 -SyntheticTest
```

Open [Flink](http://localhost:8081) and wait for `market-live-analytics` to show **RUNNING**. Then check that events are reaching QuestDB:

```powershell
(Invoke-RestMethod 'http://localhost:9000/exec?query=SELECT%20count()%20FROM%20market_events%20WHERE%20mode%3D%27synthetic%27').dataset
```

The count should rise while the test feed is running. The main Grafana dashboards show live trades, so their market panels can be empty during this check. To switch to real trades, put your own Finnhub key in the local `.env` and run `./scripts/start.ps1 -SkipBuild`. Give the live feed time to receive trades, and check the connection status in Grafana.

### Stop and restart

```powershell
./scripts/stop.ps1
./scripts/start.ps1 -SkipBuild
```

Stopping preserves the named volumes and stored data. Run the normal startup without `-SkipBuild` after source or dependency changes.

## Verification

```powershell
./scripts/verify.ps1
```

Verification runs unit/component tests, two isolated Flink incident fixtures, and the Grafana datasource queries. Test records remain explicitly labeled. The [validation report](docs/validation.md) separates current results from earlier benchmark and recovery measurements.

The controlled sink recovery demonstration uses only the Python standard library on the host:

```powershell
python scripts/recovery_demo.py
```

It pauses the sink, queues 50 labeled replay records, restarts the sink, and checks that every record reaches storage. Live collection continues.

For a synthetic test feed, use `./scripts/start.ps1 -SyntheticTest`. The main dashboards remain dedicated to live data; isolated replay fixtures are inspected through the Replay dashboard or SQL.

## Data coverage

The dashboard analyzes trades received from Finnhub, not all exchange activity. Access, delay, and frequency depend on provider entitlements and market activity. Bid–ask spread detection is validated with test quotes because this adapter receives trades only. Comparisons and daily rankings describe observed data; current-day summaries are provisional.

This is a single-machine analytics project. It uses at-least-once transport and idempotent persistence, not a transaction spanning all services. See [known limitations](docs/known-issues.md).

## Documentation

- [Architecture and indicator definitions](docs/architecture.md)
- [Data contracts](docs/data-contracts.md)
- [Database structure](docs/database.md)
- [Setup, operations, and troubleshooting](docs/runbook.md)
- [Finnhub configuration](docs/provider-setup.md)
- [Demonstration guide](docs/demo.md)
- [Validation results](docs/validation.md)
- [Design decisions](docs/decisions.md)
- [Project status](docs/progress.md)

## Repository layout

```text
market/      Collection, storage, Flink SQL, monitoring, and Dagster jobs
infra/       Container configuration and provisioned Grafana dashboards
sql/         Exported Flink SQL templates
scripts/     Startup, verification, replay, and recovery utilities
tests/       Automated unit and service checks
fixtures/    Reproducible synthetic test data
docs/        Technical documentation
artifacts/   Selected verification results and screenshots
```

Container builds use `requirements.lock`. `requirements.txt` records the direct dependencies. Generated reports, local environments, credentials, and raw logs are excluded from the repository.

## Final deliverables

- [Final project report (PDF)](docs/deliverables/Group_19_Project_Report.pdf)
- [Final presentation (PowerPoint)](docs/deliverables/Group_19_Final_Presentation.pptx)
