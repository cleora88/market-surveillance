# Architecture

## Required tool mapping

| Requirement | Tool | Responsibility |
| --- | --- | --- |
| Collection | WebSocket | Receive live equity trades; quotes are supported by test fixtures |
| Collection / transport | Redpanda | Durable event buffering and replayable topics |
| Orchestration | Dagster | Submit/check jobs; imports; scheduled quality checks; reports; replay |
| Relational storage | QuestDB | SQL time-series history for events, indicators, alerts and operational samples |
| NoSQL storage | Redis Streams | Alert event persistence and consumer-group distribution |
| Processing | Flink SQL | Event validation, windows, indicators and anomaly rules |
| Visualization and sharing | Grafana | Seven provisioned dashboards |

QuestDB is a specialized SQL time-series database. Redis Streams is an event log, not a replacement for the historical analytics store. Flink performs continuous processing; Dagster coordinates discrete operational jobs rather than processing each market message.

## Live flow

```text
Finnhub WebSocket (synthetic server in testing profile only)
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

- One-minute trade OHLC, traded quantity, price changes, and a fixed five-minute hopping average.
- Quote bid/ask spread analysis, separate from trade analytics.
- Price movement, unusual trade-volume, and spread alerts with severity and rule versions.
- Required-field checks, stable IDs, stale-feed checks, bounded deduplication and explicit late-data handling.
- Redis alert consumer records handling status; this means pipeline processing, not human acknowledgment or external notification.
- Dagster daily summaries store observed movements, volume, VWAP, alert/quality counts and rankings in QuestDB.
- Monitor throughput, quality events, ingestion/processing delay, service heartbeats, broker backlog and replay performance. A missing heartbeat is shown as unknown/down, not healthy.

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
- Fixed volume alerts remain available. Relative volume compares the current one-minute quantity to the mean of up to five preceding nonempty minute windows for the same source, symbol, mode and collector/replay run. At least three prior windows and a positive baseline are required; default ratio threshold is 3. This is a transparent observed-data rule, not a learned statistical model.
- Spread alerts use `10000 * (ask-bid) / midpoint` for each valid quote.
- Deduplication keeps the first observed event ID per mode/session with 24-hour state TTL. Late events behind the current watermark are routed to quality output rather than retroactively updating closed candles.
- Prices use DOUBLE for this educational analytics prototype. Exact accounting or trading execution would require a reviewed fixed-point decimal contract end to end.

## Reliability boundaries

Plan for at-least-once transport and idempotent sinks; do not claim end-to-end exactly-once delivery. Commit broker offsets after durable sink writes. Acknowledge Redis messages after alert-history persistence. Use stable record identities and tested database deduplication/upsert semantics selected in implementation. Bound Redis retention and deduplication state without removing unprocessed alerts. Persist Flink checkpoints and test restart recovery. Local Compose is a single-machine demonstration, not a highly available production deployment.

## December enhancements

Flink carries window_time through the one-minute aggregate into an event-time OVER window. The relative-volume baseline excludes the current window. A new relative-volume-v1 alert carries the ratio as observed_value and baseline quantity as reference_value through the existing Redpanda/Redis alert path. VWAP is SUM(price*quantity)/SUM(quantity), null for zero total quantity. Existing absolute volume, price and quote-spread rules remain.

QuestDB migrations add nullable indicator fields vwap, volume_baseline, relative_volume and baseline_count, and summary volume/vwap/ranks. Historical rows are preserved; old indicators without these fields remain null until reprocessed.

The collector reports connecting, connected/waiting and disconnected states through Redis heartbeats. Monitor writes a numeric feed status to QuestDB (0 disconnected, 1 recent reception, 2 connected/waiting, 3 connecting); Grafana treats monitor data older than 60 seconds as unknown. This does not infer market opening hours. Per-stock last-trade age is independent of socket status.

Monitor measures live result-topic lag with committed offsets from the existing sink consumer group, and raw ingress rate from broker offset deltas. Missing probes are unknown, not zero. Persistence throughput and publication-to-persistence delay are separate measurements and include catch-up work.

The comparison dashboard summarizes finalized Flink candles over the selected interval across all stocks. Its return is last observed close / first observed open - 1, not an official exchange return. Daily summaries rank received volume and absolute observed movement per mode and local calendar day. A summary for today is provisional.

Alert IDs link to a focused incident dashboard with mode, symbol, run and a ten-minute event-time context. Replay/test events stay separate. The host-only recovery_demo.py pauses the sinks service, queues labeled replay fixture records in an isolated normalized topic, restarts the sink and measures drain. It neither invents live prices nor grants containers access to the Docker socket.
