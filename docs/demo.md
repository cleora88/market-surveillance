# Presentation demonstration

## 1. Explain the problem

Market data arrives continuously. The project preserves it, computes useful market summaries, detects unusual behavior and makes the processing observable. The frontend is Grafana and operations run through Dagster.

## 2. Show collection and transport

Open the Grafana overview with `mode=synthetic`, a symbol, and the last 30 minutes. Explain that synthetic equities are being sent over a real WebSocket connection. Show the collector logs and broker topics:

```powershell
docker compose logs --tail 15 collector
docker compose exec -T redpanda rpk topic list
```

Show one raw event using `rpk topic consume market.live.raw -n 1`. Explain event time, ingestion time, event type, source, mode and run ID. Live equity collection uses the Finnhub adapter and requires a key; do not imply that a synthetic price is an exchange price.

## 3. Show Flink processing

Open http://localhost:8081 and show the running `market-live-analytics` job and checkpoints. Open `sql/live.sql` to show the SQL definitions. Explain one-minute windows, five-minute hopping averages, a five-second watermark, bounded deduplication and rejected late events.

## 4. Trigger and investigate alerts

Synthetic incidents include a periodic price jump, high trade quantity and wide spread. Use Grafana Alerts to inspect rule, observed value, threshold and severity. Show Redis:

```powershell
docker compose exec -T redis redis-cli XLEN alerts:live
docker compose exec -T redis redis-cli XPENDING alerts:live persist
```

An empty pending list after processing is expected; it does not mean Redis was unused. Show the stream event with `XRANGE alerts:live - + COUNT 1`. The consumer acknowledges after persisting alert history in QuestDB.

## 5. Show history and operations

Open QuestDB and query `market_events`, `indicators` and `alert_events`. Open Dagster and show its five jobs, running watchdog, quality schedule and daily-summary schedule.

## 6. Reproduce an incident

Launch `replay_job` from Dagster with a real stored interval and speed. Show its successful execution and run ID. Open Grafana Replay Lab, select the run and original time interval. Explain the separate topics and independently initialized Flink event time.

## 7. Prove the calculations

Run `scripts/verify.ps1`. Explain the fixture: prices 100,104,99,102 and four quantities of 10000 must produce open 100, high 104, low 99, close 102, volume 40000 and a 2% movement. A duplicate must not inflate totals; a quote must not create trade quantity. Demonstrate late-event and invalid-quote routing.

## 8. Discuss performance and limits

Show measured benchmark results and Docker resource usage. Distinguish requested replay speed from achieved throughput. Explain at-least-once delivery, bounded deduplication, single-machine failure limits and the unverified live-provider entitlement if no credentials were used.
