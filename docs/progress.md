# Project status

Last verified: **3 December 2026**.

## Implemented

The live Finnhub pipeline uses every assigned technology. Seven Grafana dashboards cover market activity, stock comparison, daily summaries, alerts, incident investigation, pipeline health, and replay. VWAP, relative-volume alerts, source status, backlog monitoring, and the controlled sink recovery demonstration are implemented.

## Verification

- 27 unit/component tests passed.
- Both Flink incident fixtures passed, including weighted prices, relative-volume warm-up, zero volume, stock isolation, and rolling baseline checks.
- All 38 Grafana query targets passed.
- Recovery persisted all 50 isolated replay records after restarting the sink.
- Browser checks confirmed populated live views and an alert link with the correct stock, session, and time range.

Detailed results are in [validation.md](validation.md). This is a recorded verification snapshot, not a statement that the services are currently running.

## Fresh-clone check

On 28 December 2026, a new GitHub clone built and started under Docker Desktop on Windows using isolated ports and fresh volumes. The Python dependency layer built without cache, Dagster submitted the Flink job, and synthetic trades reached QuestDB without a Finnhub key. The verifier passed 27 unit and component tests, both Flink fixtures, and 38 Grafana queries.

## Next steps

- Rehearse each group member's component and the complete December demonstration.
- Confirm the presentation slot and whether remote dashboard access is required.
- Refresh the academic deliverables after the group review.

## Repository maintenance

Public documentation was consolidated against the implemented schemas and seven dashboards. Setup instructions, validation dates, and recovery guidance were updated. Superseded change notes and generated academic exports were removed from the tracked source tree; local copies of the deliverables were preserved.
