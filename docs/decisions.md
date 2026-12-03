# Design decisions

## Assigned stack

Retain WebSocket, Redpanda, Dagster, QuestDB, Redis Streams, Flink SQL, and Grafana. Python provides adapters and service integration. Grafana remains the frontend; a separate web application is outside the project scope.

## Live source and testing

Finnhub trades are the default input. Synthetic data is an opt-in test profile and is labeled separately from live data. Replay defaults to previously collected live trades and uses isolated topics, a fresh Flink job, and its own run ID.

## Event-time analytics

Use UTC event timestamps, a five-second watermark, and first-observed event-ID deduplication with a 24-hour state TTL. Late events are recorded as quality events rather than changing finalized candles. A single aggregation computes OHLC to avoid joining independently finalized window outputs.

VWAP is weighted by received trade quantity. Relative volume uses the mean of up to five preceding nonempty minute windows for the same source, stock, mode, and run. It excludes the current window and requires at least three prior windows and a positive baseline. The default alert ratio is 3.

## Persistence and recovery

Use at-least-once transport with stable identities and idempotent sinks. Commit Redpanda offsets after successful persistence and acknowledge Redis alerts after their history is stored. Schema migrations add missing nullable columns without deleting existing data.

Task failures restore checkpoints within the same Flink job. A newly submitted job reprocesses retained broker history. This local deployment does not claim cross-system exactly-once delivery or high availability.

## Monitoring and comparison

Report connecting, receiving, waiting, disconnected, and unknown telemetry states without inferring market opening hours. Compare only the trades received by this feed. Daily rankings use observed volume and absolute first-to-last movement per Casablanca calendar day; current-day results are provisional.

## Controlled recovery demonstration

Pause only the sink and queue labeled replay records in an isolated normalized topic. Run Docker control from the host instead of granting containers access to the Docker socket. This demonstrates broker buffering and sink recovery; checkpoint recovery is tested separately.

## Source and deliverables

Keep application code, verification utilities, current documentation, and selected dated evidence in Git. Generated academic exports and local authoring helpers remain outside the public source tree. Source archives use tracked files by default; adding local deliverables requires an explicit option.

## Verification maintenance

The clean acceptance overlay sets synthetic mode explicitly so it does not depend on Finnhub access. The storage recovery script checks the collector session rather than requiring the optional synthetic feed.
