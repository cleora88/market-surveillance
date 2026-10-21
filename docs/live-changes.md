# Live project correction

The candle implementation now computes min/max, quantity, count and event-time-ordered open/close in one window aggregate. Open/close ordering packs a fixed-width nonnegative epoch timestamp and a padded event ID before the price, then takes MIN/MAX. This removes three-branch window joins. Event IDs are bounded to 256 characters by the contract; timestamps use a 20-character numeric prefix.

The regression fixture includes single-trade and interleaved out-of-order stocks, duplicate suppression, crossed quotes, late events and all alert rules. Simulation is allowed only for these tests.

The normal Compose stack does not include the testing-profile simulator. Live Market and Alert panels ignore collector-session filters, use real mode explicitly, and list symbols observed in live data. Daily summaries filter by mode/symbol rather than the nonexistent collector session `daily`. The latest-received-trade table is independent of the time range.

A five-second event-time watermark still controls finalization. During a quiet feed, windows can wait for subsequent timestamps; the system does not invent heartbeat trades. Real-market completeness and exchange latency are not guaranteed by the adapter.
