# Planned data contracts

All timestamps use UTC; dashboards may display Africa/Casablanca. All records include schema_version, mode (live/synthetic/replay), run_id, source, and instrument. Live/synthetic run IDs identify collection sessions; replay run IDs identify independent experiments.

## Normalized market event

| Field | Meaning |
| --- | --- |
| event_id | Stable provider event identifier or documented deterministic fallback |
| event_type | trade or quote |
| event_ms | Provider market timestamp as UTC epoch milliseconds |
| ingested_ms | Collector reception timestamp as UTC epoch milliseconds |
| published_ms | Current publication timestamp, including replay publication, in epoch milliseconds |
| instrument | Provider-qualified instrument identifier |
| price, quantity | Trade price and quantity; null for quote events |
| bid, ask | Quote prices; null where unavailable |
| currency | Explicit currency; never inferred from the symbol alone |
| source, mode, run_id | Provenance and isolation |
| schema_version | Contract version, initially 1 |
| feed_delay | synthetic, unknown or provider entitlement dependent |

Flink derives an event_time TIMESTAMP_LTZ(3) and a five-second watermark from event_ms. QuestDB adds its designated ts from event_ms and a sink-side persisted_ms for processing-delay measurement.

Reject invalid timestamps, unsupported event types, negative quantities and nonpositive prices. Crossing bid/ask values produce a quality event according to a documented rule. Missing optional data stays null. Monetary precision and SQL types must be chosen explicitly during implementation.

## Derived records

- Indicator: record_id, instrument, window_start/end, OHLC, trade_volume, trade_count, moving_average, change_pct, processed_at, provenance fields. Window boundaries and moving-average basis must be documented and fixture-tested.
- Alert: alert_id, rule_id/version, instrument, event/window time, severity, observed_value, threshold, reference_value, created_at, provenance fields.
- Alert lifecycle: alert_id, status (created/processed/failed), attempt, status_time, error category, provenance fields. Persist events so status history is retained.
- Quality: event_id, reason, observed_at, original event timestamp where valid, provenance fields. Quarantine retains the raw envelope separately.
- Operational sample: service, metric, value, unit, sampled_at, mode/run_id when relevant. Use bounded metric dimensions.
- Daily summary: market_date, timezone, instrument, movement, alert counts, quality counts, throughput/latency statistics, generated_at, provenance fields.

No model prediction or financial advice is generated. Thresholds are demonstration configuration, not trading recommendations.
