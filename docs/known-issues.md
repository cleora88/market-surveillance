# Known boundaries

- The Finnhub adapter supplies trades, not bid/ask quotes. Spread-alert fixtures are tests only.
- Five-second event-time watermarks intentionally reject late events; quiet feeds can delay finalization. No synthetic heartbeat trades are inserted into live topics.
- Relative volume needs at least three prior nonempty minutes in the same collector/replay session; old indicator rows may not have the newly added fields.
- Connection status is global; the last-trade age belongs to the selected stock. Waiting does not diagnose market hours or guarantee account entitlements.
- Market comparisons/rankings summarize received observations, not complete exchange activity. Current-day summaries are provisional.
- The single-machine Compose deployment is not highly available. Full job resubmission replays retained broker history and can require catch-up.
