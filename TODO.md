## Live project revision

- [x] Verify real Finnhub trades locally.
- [x] Make live the default and opt the simulator into a testing profile.
- [x] Replace candle window joins with one aggregation; verify sparse multi-symbol fixture.
- [x] Remove live collector-session filtering; fix daily summaries.
- [x] Final live candle cross-check (all five symbols), updated report and editable presentation.

# Implementation checklist

Mark a part complete only after its acceptance checks pass. Record actual measurements; never substitute estimates for test results.

## Part 1 — Scope and architecture
- [x] Include every required technology and define its responsibility.
- [x] Define live, synthetic, and replay modes and separate their results.
- [x] Define data contracts, dashboards, and delivery stages.
- [x] Inspect local Docker availability.

Acceptance: architecture and event contracts documented. Docker CLI/Compose are installed; Docker Linux engine was unavailable during inspection.

## Part 2 — Local infrastructure
- [x] Verify compatible pinned container, library, and Flink Kafka connector versions.
- [x] Create Docker Compose for Redpanda, Flink JobManager/TaskManager, QuestDB, Redis, Grafana, Dagster webserver/daemon, and application services.
- [x] Add health checks, persistent volumes, configuration examples, and ignored secrets.
- [x] Bootstrap live/replay topics, QuestDB tables, and Redis consumer groups.
- [x] Provision Grafana data source and startup/stop scripts for PowerShell.
- [x] Verify infrastructure starts and retains data across an ordinary restart.

Acceptance: all required services healthy; basic broker, database, stream, and UI checks succeed. Document actual local resource usage.

## Part 3 — WebSocket collection
- [x] Implement normalized event validation and stable event IDs.
- [x] Implement a seeded synthetic equity WebSocket server with injectable anomalies.
- [x] Implement collector reconnect/backoff and publication to Redpanda.
- [x] Select and document a real stock provider; implement its adapter and subscription configuration.
- [x] Label provider delays and distinguish trades from quotes.
- [x] Verify malformed, duplicate, disconnected, and reconnect scenarios.

Acceptance: synthetic WebSocket events reach Redpanda; malformed payloads are quarantined and reconnect is verified. Finnhub adapter normalization is tested.

- [x] Demonstrate an authorized live-equity connection with user-owned Finnhub credentials (all five symbols verified).

## Part 4 — Flink SQL analytics
- [x] Define event-time processing, watermarks, idle partitions, and late-event policy.
- [x] Route invalid events and handle duplicates with bounded state.
- [x] Calculate one-minute OHLC, trade volume, and price changes.
- [x] Calculate moving averages and configurable price/volume/spread anomalies.
- [x] Publish indicators, alerts, and quality events to Redpanda result topics.
- [x] Configure checkpointing and verify restart behavior.

Acceptance: known fixtures produce expected windows, indicators, and alerts; quote-only input never fabricates trade volume.

## Part 5 — Storage and alert lifecycle
- [x] Persist normalized events, indicators, and quality events in QuestDB.
- [x] Publish alert events into Redis Streams.
- [x] Implement consumer-group processing, acknowledgment, pending recovery, and bounded retention.
- [x] Persist alert creation and handling status in QuestDB.
- [x] Design retry/idempotency behavior and verify duplicate delivery does not duplicate logical records.

Acceptance: history is queryable and alerts survive a consumer restart; acknowledgment happens after successful persistence.

## Part 6 — Dagster orchestration and replay
- [x] Submit/check Flink jobs without duplicate submissions.
- [x] Implement historical import with source provenance.
- [x] Schedule freshness/quality checks and daily market summaries.
- [x] Implement replay with symbol/time-range/speed/run-ID parameters.
- [x] Route replay through separate Redpanda topics and Flink jobs, reusing SQL templates.
- [x] Bound concurrent replays and preserve original event timestamps.

Acceptance: Dagster launches a reproducible replay and daily summary; replay leaves live indicators and alerts unchanged.

## Part 7 — Grafana frontend
- [x] Market dashboard: symbols, candles, moving averages, volume where supported.
- [x] Alerts dashboard: severity, rule, history, handling status, price context.
- [x] Pipeline dashboard: throughput, event age, processing delay, failures, stale feeds, late/rejected data, heartbeat freshness.
- [x] Replay dashboard: run selection, results, load and latency comparison.
- [x] Provision dashboards as versioned JSON and document local sharing/access.

Acceptance: dashboards populate automatically, label synthetic/replay data clearly, and show actionable empty/error states.

## Part 8 — End-to-end validation and delivery
- [x] Add deterministic integration scenarios for anomalies, duplicates, late events, and outages.
- [x] Run baseline and accelerated replay benchmarks; report throughput and latency percentiles with hardware/configuration.
- [x] Verify recovery and document delivery guarantees and limitations.
- [x] Document clean startup, shutdown, reset, provider setup, troubleshooting, and demo steps.
- [x] Prepare final architecture, evidence for every required tool, and university report using saved UIR preferences.
- [x] Run complete demo from a clean environment and record results.

Acceptance: reproducible demonstration covers collection, SQL analytics, alerts, history, orchestration, dashboards, replay, and measured performance.

## Verified evidence — 21 October 2026

- 24 tests passed, including actual WebSocket, Redpanda, Redis and QuestDB component checks (artifacts/final-tests.xml).
- Full incident fixture passed on the main stack and again on a separate fresh-volume stack: exact OHLC/volume, all alert rules, duplicates, late events and invalid quotes.
- All 20 Grafana panel queries executed without errors through the real data source; populated charts were inspected in the browser.
- Dagster import, quality, summary and replay jobs completed successfully. A fresh deployment automatically submitted the live Flink job through the watchdog.
- 10x and 100x replay experiments completed; previously closed live candles remained unchanged. Measured results are in artifacts/benchmark.json.
- QuestDB history and a pending Redis alert survived restart; the alert was recovered and acknowledged, and the feed session was preserved.
- Flink TaskManager restart restored checkpoint 38 in the same job and resumed database writes (artifacts/flink-recovery.json).
- Fresh-volume startup and teardown passed (artifacts/clean-start.json); primary demo data was retained and the main stack restored.
- All required technologies are implemented. The sole external-access milestone is real Finnhub equity reception, which needs user-owned credentials.
- UIR report and source archive include setup, architecture, data contracts, demo instructions and verification evidence.
