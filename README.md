# Real-time stock market surveillance

**Titre : Pipeline Big Data de surveillance boursière en temps réel : détection d’anomalies, alertes et rejeu historique**

University project using every assigned technology: WebSocket, Redpanda, Dagster, QuestDB, Redis Streams, Flink SQL, and Grafana.

## Current status

The main project receives real US stock trades from Finnhub over WebSocket. Live mode is the default; the simulator is only an opt-in testing service. The main Grafana dashboard shows real data across collector sessions. Feed access was verified locally; each classmate needs their own API key.

Candles use a single Flink SQL window aggregation, including sparse one-trade windows and event-time ordering. No quotes or prices are invented. Finnhub trades support price and volume analytics; bid/ask spread alerts are tested with fixtures and are unavailable from this trade-only feed.

## User interfaces

Grafana is the frontend. Open http://localhost:3000/d/market-overview for live prices, candles and volume. Dagster at http://localhost:3001 manages operations. Flink is at http://localhost:8081 and QuestDB at http://localhost:9000.

## Live configuration

Copy `.env.example` to `.env`, put your private Finnhub key in `FINNHUB_API_KEY`, and leave `FEED_MODE=finnhub`. Never commit `.env`. Provider market coverage, delay and trade frequency depend on account access and market activity. The last-trade table makes quiet periods visible.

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

Grafana: http://localhost:3000 (admin / password in .env). Dagster: http://localhost:3001. Flink: http://localhost:8081. The live project needs your own Finnhub API key. Allow the first downloads/build to finish and wait one minute for final candles. Run `./scripts/verify.ps1` for automated validation.

## Reference documentation

- Redpanda/Flink integration: https://www.redpanda.com/blog/stream-processing-apache-flink-etl
- QuestDB/Grafana integration: https://questdb.com/docs/integrations/visualization/grafana/
- Redis Streams: https://redis.io/docs/latest/develop/data-types/streams/
- Dagster: https://docs.dagster.io/

Docker builds use requirements.lock, captured from the verified Linux image. requirements.txt is the smaller direct-dependency list for development.


## Testing only

Run `./scripts/start.ps1 -SyntheticTest` to opt into the simulator. The normal startup never launches it. Deterministic incidents and replay benchmarks use explicitly labeled fixtures. See [live demo](docs/demo.md) and [validation](docs/validation.md).

## Additional surveillance features

The live dashboard includes socket state and per-stock last-trade age, one-minute VWAP and relative volume. Compare stocks at /d/market-comparison; daily rankings at /d/market-summary; investigate an alert by clicking its ID. Pipeline includes raw ingress, persistence delay, backlog and recovery-demo evidence. Run `python scripts/recovery_demo.py` on the host for the controlled sink recovery demo. See docs/architecture.md and docs/runbook.md for exact definitions and limitations.
