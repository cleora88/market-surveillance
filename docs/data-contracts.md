# Data contracts

Timestamps use UTC. Grafana can display them in Africa/Casablanca. Market, indicator, alert, and quality records preserve `instrument`, `source`, `mode`, and `run_id`. Collector runs identify connection sessions; replay runs identify isolated experiments.

## Normalized market events

| Field | Definition |
| --- | --- |
| `event_id` | Deterministic identity for provider or fixture data |
| `event_type` | `trade` or `quote` |
| `event_ms` | Provider event time in epoch milliseconds |
| `ingested_ms` | Local collector reception time |
| `published_ms` | Publication time, refreshed during replay |
| `price`, `quantity` | Trade values; null for quotes |
| `bid`, `ask` | Quote values; null when unavailable |
| `instrument`, `currency` | Stock symbol and explicit currency; Finnhub adapter uses USD |
| `source`, `mode`, `run_id` | Provenance; mode is `live`, `synthetic`, or `replay` |
| `schema_version` | Envelope version, currently 1 |
| `feed_delay` | Delay/fixture provenance; no assumed exchange latency guarantee |

The validator rejects unsupported types, invalid envelopes, nonfinite numbers, negative quantities, nonpositive prices, and timestamps outside the supported range. Quotes never contribute traded volume. Crossed quotes and events behind the watermark are routed to quality output.

QuestDB derives designated `ts` from event time and adds `persisted_ms`. Replay retains event time but refreshes publication time so historical age is not mistaken for replay processing latency.

## Indicators

`record_id` identifies a window, source, stock, mode, and run. `window_ms` and `end_ms` bound the window; `ts` uses its end. `indicator_type` is `ohlc` or `sma5`.

Fields include `open_price`, `high`, `low`, `close_price`, `volume`, `trade_count`, `average_price`, `change_pct`, `processed_ms`, and nullable `vwap`. One-minute rows additionally contain `volume_baseline`, `relative_volume`, and `baseline_count`. Definitions and warm-up rules are in [architecture.md](architecture.md).

## Alerts and quality

Alerts carry `alert_id`, rule ID, severity, event time, observed value, threshold, reference value, creation time, and provenance. QuestDB stores `created` and `processed` status rows. Processed means persisted by the pipeline, not reviewed by a person. Relative-volume alerts use the ratio as the observed value and mean prior quantity as the reference value.

Quality rows carry event identity, reason, observed time, event time, and provenance. Quarantine separately retains malformed raw envelopes. Operational samples store numeric measurements with service, metric, unit, mode, and run dimensions.

## Daily summaries

Rows identify a Casablanca calendar date, mode, and stock. They contain observed open/close, percentage movement, quantity, VWAP, trade count, alert count, quality count, generation time, and volume/movement ranks. They combine collector sessions within that date. Rankings are not official exchange-wide statistics.

The authoritative column definitions and migrations are in `market/storage.py`.
