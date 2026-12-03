# Validation

## Current verification

Verified on **3 December 2026** against the local Docker Compose stack.

| Check | Recorded result | Evidence |
| --- | --- | --- |
| Unit and component tests | 27 passed | [JUnit results](../artifacts/final-tests.xml) |
| Flink incident fixture | Exact OHLC/volume, duplicates, sparse stocks, invalid quotes, late events, and alert persistence passed | [Incident result](../artifacts/integration.json) |
| Weighted and relative-volume analytics | VWAP 107.5; expected ratio 5; warm-up, zero quantities, stock isolation, and rolling-window checks passed | [Enhanced analytics](../artifacts/enhancements.json) |
| Grafana datasource queries | 38 targets passed across seven dashboards | [Query results](../artifacts/dashboard-check.json) |
| Controlled sink recovery | All 50 labeled replay records persisted; 3.62 s drain after restart, 15.58 s total including a 10 s pause | [Recovery demo](../artifacts/recovery-demo.json) |
| Runtime snapshot | 13 active services and one live Flink job; recorded live trade age 109 ms | [Runtime snapshot](../artifacts/final-snapshot.json) |

Live VWAP and relative volume were observed for all five configured stocks. Browser checks covered connection state, comparison and daily rankings, weighted indicators, and an actual alert link opening the correct stock, session, and event-time interval. Screenshots are retained in [artifacts/screenshots](../artifacts/screenshots).

These results describe the recorded checks; they are not a guarantee of future feed availability or production capacity. Sample quotes validate spread detection separately from live Finnhub trades.

## Run the checks

```powershell
./scripts/start.ps1
./scripts/verify.ps1
python scripts/recovery_demo.py
```

The standard verifier runs tests inside the application container. It uses Redis database 1 for test keys; application alerts use database 0. Named test records and isolated replay topics remain available for inspection in QuestDB and Redpanda.

The two streaming fixtures are separate from the live feed. They close their test windows with a filtered watermark marker, verify stored outputs, and cancel only their own replay jobs. They do not generate live exchange activity.

## Earlier measurements

The following checks were recorded in October 2026, before the December feature additions. They are retained as historical evidence rather than presented as reruns of the current version.

| Check | Recorded result | Evidence |
| --- | --- | --- |
| Fresh-volume startup | Automatic Dagster submission and original incident fixture passed | [Clean startup](../artifacts/clean-start.json) |
| Database and alert-consumer restart | QuestDB records and a pending Redis alert survived restart; the alert was processed afterward | [Recovery](../artifacts/recovery.json) |
| Flink task restart | Checkpoint 38 restored within the same job | [Checkpoint recovery](../artifacts/flink-recovery.json) |
| Live trade/candle cross-check | 185 real trades and 57 candles checked across five stocks | [Live validation](../artifacts/live-validation.json) |

The historical replay benchmark used 360 explicitly synthetic events. Each run produced 15 candles, 35 hopping averages, and three alerts.

| Requested speed | Replay and drain | Achieved events per second | Median delay | p95 delay |
| --- | ---: | ---: | ---: | ---: |
| 10x | 19.96 s | 18.03 | 93 ms | 138 ms |
| 100x | 5.82 s | 61.84 | 1378.5 ms | 2756 ms |

See [benchmark.json](../artifacts/benchmark.json). Replay/drain excludes SQL submission. Delay is publication to persistence. The recorded host had approximately 32 GiB RAM and 16 logical processors, with approximately 15.4 GiB available to Docker. Requested speed is not a guaranteed throughput multiplier.
