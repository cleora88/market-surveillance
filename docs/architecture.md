# Architecture

## Required tool mapping

| Requirement | Tool | Responsibility |
| --- | --- | --- |
| Collection | WebSocket | Receive live equity trade/quote updates |
| Collection / transport | Redpanda | Durable event buffering and replayable topics |
| Orchestration | Dagster | Submit/check jobs; imports; scheduled quality checks; reports; replay |
| Relational storage | QuestDB | SQL time-series history for events, indicators, alerts and operational samples |
| NoSQL storage | Redis Streams | Alert event persistence and consumer-group distribution |
| Processing | Flink SQL | Event validation, windows, indicators and anomaly rules |
| Visualization and sharing | Grafana | Four provisioned dashboards |

QuestDB is a specialized SQL time-series database. Redis Streams is an event log, not a replacement for the historical analytics store. Flink performs continuous processing; Dagster coordinates discrete operational jobs rather than processing each market message.

## Live flow

```text
Equity provider / synthetic WebSocket server
  -> Python collector
  -> Redpanda market.live.raw
  -> Flink SQL
       -> market.live.normalized -> history sink -> QuestDB market_events
       -> market.live.indicators -> history sink -> QuestDB indicators
       -> market.live.quality -> history sink -> QuestDB quality_events
       -> market.live.alerts -> alert publisher -> Redis Streams
                                                    -> alert consumer
                                                    -> QuestDB alert_events
                                                    -> Redis acknowledgment

QuestDB -> Grafana market, alerts, health and replay dashboards
Dagster -> Flink job submission/checks, historical imports, quality checks,
           daily summaries, historical replay
Service heartbeat and operational samples -> QuestDB -> Grafana
```

Raw invalid payloads are preserved with an error reason in a quarantine topic; validated records are retained for investigation and replay. Do not log provider credentials.

## Enhanced behavior

- One-minute trade OHLC, traded quantity, and price changes; configurable moving-average periods.
- Quote bid/ask spread analysis, separate from trade analytics.
- Price movement, unusual trade-volume, and spread alerts with severity and rule versions.
- Required-field checks, stable IDs, stale-feed checks, bounded deduplication and explicit late-data handling.
- Redis alert consumer records handling status; this means pipeline processing, not human acknowledgment or external notification.
- Dagster daily summaries store movements, alerts, quality counts and processing performance in QuestDB for Grafana.
- Measure throughput, rejected events, duplicates, late events, ingestion delay, processing delay, service heartbeats and replay performance. A missing heartbeat is shown as unknown/down, not healthy.

## Replay flow

```text
Dagster replay(interval, symbols, speed, run_id)
  -> read normalized history in event-time order from QuestDB
  -> Redpanda market.replay.<run_id>.raw
  -> separate Flink replay jobs using shared SQL templates
  -> market.replay.<run_id>.{normalized,indicators,quality,alerts}
  -> storage/Redis consumers with mode=replay and run_id preserved
  -> QuestDB -> Grafana filtered by run_id
```

Initial replay concurrency is one run. Each replay has its own topics and a fresh Flink job so earlier experiments cannot advance its watermark. Live and replay use separate Redis streams; QuestDB rows carry mode/run_id and dashboard queries filter explicitly. Replay preserves event time and adds a separate publication timestamp for meaningful speed and latency measurements. Replay event IDs derive from the original mode, session and ID to preserve distinct source records across collection sessions.

## Analytics definitions

- OHLC uses event-time ordered first/last trades within one-minute windows; event ID breaks equal-timestamp ties deterministically.
- `sma5` is the arithmetic mean of trade prices over a five-minute hopping window with a one-minute slide. It is not VWAP and not an average of five candle closes.
- Price alerts compare window close with window open in percent. This version does not alert on a transient spike that fully reverses within the same minute.
- Volume alerts compare one-minute traded quantity with a configured absolute threshold. This is a transparent demonstration rule, not a statistically learned baseline.
- Spread alerts use `10000 * (ask-bid) / midpoint` for each valid quote.
- Deduplication keeps the first observed event ID per mode/session with 24-hour state TTL. Late events behind the current watermark are routed to quality output rather than retroactively updating closed candles.
- Prices use DOUBLE for this educational analytics prototype. Exact accounting or trading execution would require a reviewed fixed-point decimal contract end to end.

## Reliability boundaries

Plan for at-least-once transport and idempotent sinks; do not claim end-to-end exactly-once delivery. Commit broker offsets after durable sink writes. Acknowledge Redis messages after alert-history persistence. Use stable record identities and tested database deduplication/upsert semantics selected in implementation. Bound Redis retention and deduplication state without removing unprocessed alerts. Persist Flink checkpoints and test restart recovery. Local Compose is a single-machine demonstration, not a highly available production deployment.
