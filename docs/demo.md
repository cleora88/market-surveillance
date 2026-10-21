# Live demonstration

1. Start Docker Desktop. Put your own Finnhub key in the ignored `.env` and run `./scripts/start.ps1`.
2. Open http://localhost:3000/d/market-overview. Main panels query real live trades only. Select AAPL, MSFT, NVDA, AMZN or GOOGL.
3. Use Last 1 hour if activity is sparse. Check the last stored trade timestamp; empty minutes mean no observed trades, not zero prices.
4. Explain latest trade, one-minute OHLC, traded quantity, five-minute arithmetic mean and close/open change.
5. Open Pipeline: heartbeats, Flink activity, throughput, backlog and pending alerts. Infrastructure charts apply to the whole pipeline.
6. Open Alerts. A real incident is not guaranteed during a short demo; never call a fixture a real alert. Bid/ask spread alerts are unavailable from this trade-only provider adapter.
7. Open Flink and inspect the live SQL graph/checkpoints, then Dagster schedules and jobs.
8. Show today's provisional daily summary (explicit date), or a completed prior day. Summary rows combine collector sessions.
9. Optional: replay stored Finnhub events through Dagster (source_mode defaults to live; never switch it to synthetic for the presentation) with explicit dates and symbols. Label this historical real-data replay, not live reception.
10. Explain that synthetic incidents, sparse-window regression and benchmark data are testing evidence only.

Never show `.env`, provider tokens, or Docker configuration containing credentials during the presentation.
