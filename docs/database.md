# Database structure

The authoritative schemas and idempotent additive migrations are in market/storage.py. QuestDB tables use designated UTC ts timestamps, daily partitions, WAL and deduplication keys. Migration reads table_columns and adds only missing columns; it never deletes existing data.

- market_events retains normalized trade/quote events, provider event time, local ingestion/publication/persistence times and provenance (source, mode, run_id).
- indicators stores finalized one-minute ohlc and five-minute sma5 rows. New nullable fields: vwap (quantity weighted), volume_baseline (prior observed minute quantity mean), relative_volume (current / baseline), baseline_count (number of prior windows). Ratios require at least three previous nonempty windows and positive baseline. Identity and existing columns are unchanged.
- alert_events stores created and processed rows under stable alert identities. Relative-volume-v1 uses observed_value for the ratio, threshold_value for the configured ratio and reference_value for the baseline quantity.
- daily_summaries combines sessions by instrument, mode and Casablanca date; new fields volume, vwap, volume_rank and movement_rank describe received trades only. Current-day output is provisional. Ranks are separate per mode; ties use symbol ordering.
- operational_samples stores numeric monitoring measurements, including feed state, live sink lag, raw ingress and recovery-demo evidence.
- quality_events and quarantine preserve rejected/late records and invalid payload evidence.

Redis alerts:live and alerts:replay use the persist consumer group. Processing acknowledgment occurs after QuestDB persistence. A consumer heartbeat is separate from actual event activity. No API keys belong in these tables or exported artifacts.
