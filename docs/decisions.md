# Decisions and environment

## Accepted scope

- Keep all technologies from the assignment.
- Grafana is the main frontend; Dagster provides operational controls.
- Include indicators, anomaly detection, alert lifecycle, quality checks, historical replay, pipeline monitoring, and daily summaries.
- Build in reviewable parts with acceptance checks.
- Use synthetic stock events for reproducible development; retain a separate required real-stock provider milestone.
- No custom React portal, automated trading, or prediction in the initial delivery.

## Environment inspection — 2026-10-20

- Workspace: C:/Users/User/Documents/New project/market-surveillance
- Docker CLI installed.
- Docker Compose v5.1.4 available.
- Docker Desktop Linux engine API unavailable during inspection. Container startup cannot be validated until the engine runs.
- Host Python 3.14 available; container Python will be selected based on dependency compatibility.
- Git available. This project has not been initialized as a Git repository.

## Decisions to resolve during implementation

- Verify dependency/container versions and Flink Kafka connector compatibility.
- Select an accessible equity WebSocket provider and confirm real-time/delayed entitlement.
- Confirm machine resources before tuning parallelism and benchmark loads.
- Choose precise threshold values, monetary types, watermark delay, late-data policy, retention and recovery settings; document their rationale and tests.

## Verified environment — 2026-10-21

Docker Desktop Linux engine is running. All required service images built or downloaded successfully. The complete demo, 24 tests, incident fixture, replay benchmarks, restart/checkpoint recovery and fresh-volume startup passed. See validation.md for measured results. requirements.lock captures the verified Linux Python environment.

## University report preferences

When creating the final UIR report, read C:/Users/User/Documents/UIR/report_preferences.md and use C:/Users/User/Documents/UIR/UIR_logo.png. Student: Zouhair Eouichak. Default group: TP B.

## 2026 12 03 Eight enhancements

Keep the assigned stack and existing rules. Add quantity-weighted prices and a per-stock trailing observed-volume baseline in Flink SQL, not Python. Use five preceding nonempty minute windows with a three-window warm-up; omit ratios when baseline volume is zero. Collector sessions keep baselines isolated after restarts.

Add explicit waiting/disconnected/unknown feed states rather than claiming the market is open or closed. Comparison and daily ranks describe only received trades. Schema changes are additive and preserve volume data. Do not remove old volumes or synthesize missing market activity.

Demonstrate controlled recovery by pausing only the storage sink while live collection stays active. Recovery fixtures are labeled replay and stored separately. Run Docker control from the host, not from Dagster containers; no new Docker socket permissions are required.
