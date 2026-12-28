# Runbook

Live mode requires a private Finnhub key in `.env`. Synthetic startup is testing-only: `./scripts/start.ps1 -SyntheticTest`.

## Start

Requirements: Docker Desktop with Linux containers, Docker Compose, internet for first image build, and enough free memory for the stack (target at least 10 GB available to Docker). Ports 3000, 3001, 8081, 9000, 8812 and 19092 must be free. This is local single-machine infrastructure.

From PowerShell in the project directory:

```powershell
./scripts/start.ps1
docker compose ps
docker compose logs --tail 60 dagster-daemon collector sinks alerts
```

First startup downloads substantial images and Python dependencies. The Dagster watchdog starts the Flink live job. Windows produce final results after their event-time watermark passes, so allow a full minute window and subsequent event-time progress for candles. A quiet feed can wait longer.

Interfaces:

| Interface | Address | Access |
| --- | --- | --- |
| Grafana frontend | http://localhost:3000 | admin / password in .env |
| Dagster operations | http://localhost:3001 | Local-only demo |
| Flink jobs | http://localhost:8081 | Local-only demo |
| QuestDB SQL console | http://localhost:9000 | Local-only demo |

Grafana default demo password is `market-demo-change-me`. Editing .env after first startup does not rotate an existing Grafana account password; use Grafana user settings or its admin reset command. Services bind host ports to loopback. Share dashboards through local browser access or an approved authenticated deployment; public snapshots are not automatically published.

## Run alongside another local project

If ports 3000 and 3001 are already in use, create `tmp/compose.demo-ports.yaml` with the following Compose override. Check that ports 3100, 3101, 8081, 9000, 8812 and 19092 are available first.

```yaml
services:
  grafana:
    ports: !override ["127.0.0.1:3100:3000"]
    environment:
      GF_SERVER_ROOT_URL: http://localhost:3100/
  dagster-web:
    ports: !override ["127.0.0.1:3101:3000"]
```

In PowerShell, from the project directory:

```powershell
$env:COMPOSE_FILE = 'compose.yaml;tmp/compose.demo-ports.yaml'
docker compose config --quiet
./scripts/start.ps1 -SkipBuild
```

Omit `-SkipBuild` if the project images are missing or need rebuilding. Open [Grafana on 3100](http://localhost:3100/d/market-overview) and [Dagster on 3101](http://localhost:3101). The startup banner and embedded Dagster dashboard links show the default ports. Open Dagster using the alternate address while this override is active. Flink remains on 8081. Use the same Compose configuration when stopping the project, then remove `COMPOSE_FILE` from that PowerShell session before working with another stack.

## Verify

```powershell
./scripts/verify.ps1
docker compose exec -T sinks python -m market quality
```

The integration fixture asserts exact OHLC, quantity aggregation, deduplication, the original price/volume/spread rules, plus a separate VWAP and relative-volume fixture, invalid quote routing, late-event handling, and idempotent alert persistence. It creates isolated test topics and cancels only its own Flink job.

## Historical import and replay

```powershell
docker compose exec -T sinks python -m market import
docker compose exec -T sinks python -m market replay --speed 10
```

For the bundled historical fixture use an explicit `--start` matching the file timestamps; the default replay reads real live trades from the last five minutes. Add `--source-mode synthetic` only for fixture tests. In Dagster, open `replay_job` → Launchpad and use:

```yaml
ops:
  replay_interval:
    config:
      start: "2026-10-20T12:00:00Z"
      end: "2026-10-20T12:05:00Z"
      symbols: "AAPL,MSFT"
      speed: 10.0
      run_id: ""
```

Replace example dates with actual stored data. Empty run_id generates a unique value. Reusing a run ID is rejected. One replay at a time, up to 100000 records and 50 minutes of replay duration. Each run gets isolated topics and a fresh Flink watermark; run provenance remains in QuestDB. Replay jobs close final windows using a filtered watermark sentinel, then wait for persisted results before cancellation.

## Daily report

`daily_summary_job` runs at 02:00 Africa/Casablanca for the previous local date. It can also run manually:

```powershell
docker compose exec -T sinks python -m market summary --day 2026-10-20
```

## Benchmark

```powershell
docker compose exec -T sinks python scripts/benchmark.py
docker stats --no-stream
```

Results are written to `artifacts/benchmark.json`. They include achieved end-to-end throughput, actual elapsed time, and publication-to-persistence delay percentiles. Replay speed is a requested scheduling ratio, not a guaranteed throughput multiplier. Capture machine resources and service versions alongside results.

Additional recovery and fresh-start acceptance checks:

```powershell
python scripts/recovery.py
python scripts/flink_recovery.py
./scripts/clean_verify.ps1
```

The Python host scripts need requests installed. Recovery restarts only this project's services and verifies an unacknowledged alert survives Redis restart and is eventually persisted. The Flink check verifies restoration from a completed checkpoint after TaskManager restart. Clean verification temporarily stops the main project, creates `market-surveillance-cleancheck` with fresh volumes and alternate ports, verifies Dagster automatically starts processing, runs the incident fixture, removes only that temporary project, and restores the main project with its data retained. It requires Compose support for `!override` (Compose 2.24.4 or newer).

## Stop and restart

```powershell
./scripts/stop.ps1
./scripts/start.ps1 -SkipBuild
```

Named volumes retain market history, broker data, Redis AOF, Flink checkpoints, Grafana settings, and Dagster execution history. Flink task failures use checkpoints within an active job; a full JobManager loss is a different recovery case. A newly submitted job reads retained broker history and sinks deduplicate logical records. Do not claim checkpoint restoration after a completely new submission unless explicitly restoring a checkpoint/savepoint.

An ordinary `docker compose down` retains volumes. `docker compose down --volumes` destroys this project's data; it is deliberately excluded from the normal stop script.

## Troubleshooting

- Docker API unavailable: start Docker Desktop and enable its Linux engine.
- Port conflict: inspect the listener; change the project's host mapping instead of stopping unrelated applications.
- No indicators: check Flink job status, Dagster sensor evaluations, and whether events advance the watermark.
- No alerts: real market activity may not cross a configured threshold. Check rule values, baseline warm-up, pending Redis entries, and alert consumer logs. Synthetic fixtures provide reproducible alert cases.
- Flink SQL error: inspect SQL gateway logs and job exceptions before resubmitting. Generated SQL is in `sql/`.
- Database rejects a record: inspect sink logs and schema; broker offsets remain uncommitted for retry. Invalid provider payloads go to quarantine.
- Replay shows no data: set Grafana time range to the original event interval and select the replay run.
- No live events: verify market hours, provider key, subscriptions and account entitlements. Check freshness indicators; no data is never reported as healthy market activity.

Quality checks monitor the configured SYMBOLS and active feed mode. Test instruments and inactive source modes do not produce false stale-feed alerts. Telemetry heartbeat failures are best-effort and do not restart collection.

## Retention and limitations

Live broker topics retain seven days. Replay topics retain one day; topic metadata itself is not automatically removed. Redis trims only entries older than one day and strictly below the oldest pending/group-delivered boundary. A 100000-entry backlog blocks additional alert publication until processing catches up, leaving events in Redpanda. Redis deduplication keys expire after seven days. QuestDB history and Dagster logs require a storage management policy for longer deployments.

Use at-least-once delivery language. Duplicate suppression and database deduplication are bounded/identity-dependent; they do not create a cross-system transaction. Finnhub fallback IDs can collapse genuinely identical trade messages because that payload lacks a unique exchange trade ID. This is a documented provider limitation.

## Enhanced views and controlled recovery

Use Market for connection state, last-trade age, minute VWAP and relative volume. Compare shows all observed stocks. Daily summary shows the most recent recorded local day. The daily Dagster job still runs at 02:00; run daily_summary_job with an explicit day for a provisional current-day view.

Click an alert ID in Alerts or Replay to open Incident Investigation. The linked window is five minutes before and after the event; source mode and run are preserved. Processed indicates persistence, not human review.

Run `python scripts/recovery_demo.py` from the host project directory. It stops only sinks, queues 50 labeled replay records, waits ten seconds, restarts sinks in a finally block and verifies every record is stored. The Pipeline recovery evidence table shows the measured drain. This is broker/sink recovery, not a claim about exchange traffic or checkpoint recovery. Existing flink_recovery.py separately tests Flink checkpoints.

`./scripts/verify.ps1` now includes the VWAP and relative-volume fixture. Set RELATIVE_VOLUME_THRESHOLD in .env to change the ratio threshold and resubmit Flink deliberately; merely refreshing Grafana cannot alter SQL job configuration.

## Source archive

Run `python scripts/package_project.py` to package tracked source and selected verification evidence. Credentials, local environments, raw logs, and generated reports are excluded. Use `--include-deliverables` only when local academic documents should be included in a private handoff.
