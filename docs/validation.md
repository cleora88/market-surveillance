# Validation results — 21 October 2026

The main project uses real Finnhub stock trades with all seven required technologies. Synthetic incident fixtures and historical benchmarks are testing evidence only. The live correction replaces candle window joins with one ordered aggregation and checks sparse multi-symbol windows. See artifacts/live-validation.json for real-data cross-checks.

## Acceptance evidence

| Check | Result | Evidence |
| --- | --- | --- |
| Linux unit/component suite | 24 passed, zero failures, zero skips | artifacts/final-tests.xml |
| Deterministic streaming incident | Passed on main and fresh-volume stacks | artifacts/integration.json; artifacts/clean-integration.json |
| Grafana data-source queries | All 21 panel targets passed | artifacts/dashboard-check.json |
| Historical replay | Completed at 10x and 100x; closed live candles unchanged | artifacts/benchmark.json |
| Dagster jobs | Import, quality, daily summary and replay completed; fresh-start watchdog automatically submitted Flink | Execution history in Dagster; artifacts/clean-start.json |
| QuestDB/Redis recovery | Records retained; pending alert survived, was processed and acknowledged; feed session preserved | artifacts/recovery.json |
| Flink task recovery | Restored checkpoint 38 in the same job and resumed writes | artifacts/flink-recovery.json |
| Clean startup | Separate fresh-volume stack started and passed the incident fixture; temporary resources removed | artifacts/clean-start.json |
| Runtime snapshot | 14 running services; one active live Flink job; fresh market events | artifacts/final-snapshot.json |

The incident fixture proves open=100, high=104, low=99, close=102, volume=40000 and change=2% for four known trades. It also tests a duplicate, a wide-spread quote, a crossed quote, a late event, and repeated alert delivery.

## Measured replay experiments

| Requested scheduling speed | Events | Replay + drain | Achieved throughput | Median delay | p95 delay |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10x | 360 | 19.96 s | 18.03 events/s | 93 ms | 138 ms |
| 100x | 360 | 5.82 s | 61.84 events/s | 1378.5 ms | 2756 ms |

Each run produced 15 candles, 35 five-minute hopping averages and three processed alerts. The fixture spans approximately three market minutes at two historical events per second. Replay + drain excludes SQL job planning/submission and includes publication plus waiting for all expected outputs to reach storage. Delay is replay publication to QuestDB persistence. This small local experiment is not a production-capacity claim.

Host: approximately 32 GiB RAM, 16 logical processors. Docker Linux engine: approximately 15.4 GiB memory available. Resource samples and table counts are recorded with the final snapshot; counts continue increasing while the demo runs.

## Reproduce

```powershell
./scripts/start.ps1
./scripts/verify.ps1
```

The verification script runs all 24 tests inside the application image, using Redis database 1 for isolated test keys. Production alert state uses database 0. It then runs the actual Flink incident fixture and all Grafana queries. Clearly named test records are retained in QuestDB; freshness checks monitor only configured instruments and the active feed mode.

Optional deeper checks, from a host Python environment with requests:

```powershell
python scripts/recovery.py
python scripts/flink_recovery.py
./scripts/clean_verify.ps1
python scripts/collect_evidence.py
```

`requirements.lock` captures the verified Linux dependency versions. Container versions and the Flink Kafka connector are pinned in the Dockerfiles and Compose configuration.

## Remaining external step

Provide a user-owned Finnhub key in the ignored .env file and verify exchange/subscription entitlements before presenting real stock reception. Synthetic data must continue to be described as simulated. See provider-setup.md.

## Live revision acceptance

The single-aggregate candle implementation passed the sparse, out-of-order multi-symbol regression and the full incident fixture. Real Finnhub candles were independently compared with normalized source trades, requiring every finalized stored trade window to have a candle. All five configured symbols passed; the dated counts are in artifacts/live-validation.json.

A separate replay of 57 previously received NVDA/GOOGL trades completed at requested 100x speed, producing eight candles and seventeen averages, with zero triggered alerts (not a failure). Its run is real-demo-20261021; actual replay/drain took about 5.28 seconds, excluding SQL submission. This is historical real data, not live reception.

## December 3 enhancements

All eight additions are implemented with the assigned tools. The final suite passed 27 unit/component tests, the existing incident fixture, the VWAP/relative-volume fixture, and 38 Grafana SQL targets across seven dashboards. Tests cover unequal-weight VWAP (107.5), zero quantities, baseline warm-up, symbol isolation, and a five-prior-window rolling baseline (40 with ratio 1.75). One expected relative-volume alert was persisted through Redis in the fixture.

Live indicators contain non-null VWAP and relative volume for all five configured stocks. A real NVDA relative-volume alert was observed. Browser acceptance checked the actual alert link, mode/run selection, event-time bounds, selected alert rows and price/volume context. Link timestamps are strings with the string display unit so Grafana cannot abbreviate them in URLs.

The controlled sink-recovery demonstration paused sinks for ten seconds, queued 50 labeled replay records, restarted sinks and persisted all 50. Latest measured drain time was 3.62 seconds; total execution including pause was 15.58 seconds. No live collection service was stopped for this test and no records were presented as real stock trades. Artifacts: enhancements.json and recovery-demo.json.
