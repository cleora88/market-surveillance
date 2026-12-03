# Demonstration guide

## Preparation

Start Docker Desktop, configure a private Finnhub key in `.env`, and run `./scripts/start.ps1`. Verify the Market connection status and the live Flink job. Keep credentials and environment dumps out of the presentation.

## Walkthrough

1. **Market:** select a stock and time range. Explain the connection state and last-trade age, then read a finalized one-minute candle, volume, price change, five-minute average, and VWAP.
2. **Compare:** show all five stocks. The table compares first observed open with last observed close and sums received volume over completed candles in the selected interval.
3. **Alerts:** inspect a price, fixed-volume, or relative-volume alert. Explain the rule, observed value, threshold, and reference value. Click its alert ID to open the ten-minute incident context.
4. **Pipeline:** show raw ingress, persistence throughput, delay, consumer backlog, and pending alerts. Infrastructure metrics apply to the whole pipeline rather than one stock.
5. **Daily summary:** inspect volume and movement ranks, trade counts, VWAP, and alerts for the most recent recorded Casablanca day. A manually generated current-day summary is provisional.
6. **Flink and Dagster:** show the live SQL job, checkpoints, schedules, and job executions.
7. **Recovery:** optionally run `python scripts/recovery_demo.py` on the host and show the recorded backlog/drain evidence. The 50 fixture records are labeled replay; live collection continues.
8. **Replay:** if the live feed is quiet, launch `replay_job` for a stored real-trade interval with `source_mode: live`. Select its run and the original event-time range in Grafana. Identify it as historical replay.

There may be no alert during a short demonstration. Spread alerts use test quotes because the Finnhub adapter receives trades only. Synthetic fixtures and benchmark measurements are validation evidence, not live market observations.
