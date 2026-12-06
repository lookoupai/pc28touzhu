# Idle capture optimization verification

## Result

Implementation checks are complete; production observation is recorded separately after release.

- Full `test_rule_lab*.py` discovery ran 801 cases in 321.5 seconds: two failures, two optional environment-gated skips. Both failures used repeated identical worker timestamps, which cannot pass a persisted future polling deadline. Their helpers now advance a deterministic clock; the full affected history integration/QA modules pass all 19 cases. All other cases in the initial discovery passed. The final discovered suite has 795 cases after removing an imported fixture class from new test discovery and adding three migration/backoff cases.
- All 18 new scheduling/input-dependency cases pass with both system Python and the deployed venv Python 3.12.3. They cover nine slow sources, restart persistence, no-op full pages, progress versus stalls, bounded independent errors, late settlements, stale commits, new source activation, old schema upgrades, same-transaction scheduling, shared draw protection and query-count scaling.
- Chromium tests pass on desktop/mobile: main lab flow plus new caught-up/retry/maintenance status, and independent refresh/focus-race regression. External requests are blocked; disposable databases only.
- On the isolated production snapshot, both full and input-only protection equal the original implementation. SQL count falls from 5,037 to 41 for capture / 43 for full cleanup. Measured capture dependency time was 9.5–41 ms versus 245 ms before (cache/load sensitive).
- Repeating initialization preserves every old column across 34 tables / 792,814 rows. Only three scheduler columns are added, `quick_check=ok`, existing schema version remains compatible.
- Before/after paired replay: 100 experiment versions, 200 processed periods, identical economic ledger SHA-256 `b2f3ae5f2c7ebf625acc7c04c268bfc8efedb681c8fbc73ab7913caa13eb00a4`.
- Virtual-clock idle observation: 601 seconds simulated, 10.26 CPU seconds, approximately 1.71% of one CPU, no capture errors, unchanged experiment/daily/monthly results. This is not a live CPU measurement.

## Additional diagnostic limitation

The pre-existing performance benchmark's optional `continuous --issues 100` case fails its expected-period assertion on both the original deployed code and this branch (baseline batches remain at 100). It is not used as evidence of continuation correctness. The real continuation worker/gap/history integration suites and matching before/after paired replay provide that coverage; the benchmark file is unchanged.

## Code review

- Stream cooldown and successful inputs commit atomically. Failed commits do not advance the schedule. Selection filters due streams before expensive repair lookup; the last attempted stream remains the durable fairness cursor.
- A full overlap page or a failed repair without input progress cannot force an endless rapid loop. Each source retries at 15/30/60 seconds independently of healthy sources.
- Full cleanup retains the same protection data; capture omits only cleanup-only risk-day/checkpoint work. Shared draw dependencies still consider all predictors. No cross-transaction dependency cache can hide newly created consumers or pending decisions.
- Unproductive retention scans sleep up to five seconds between pages; active replay, productive cleanup and explicit management jobs remain prompt. Worker control/heartbeat checks remain bounded by 15 seconds.
- Extra worker JSON fields are backward compatible with the currently running platform. Static JS is read from disk on each request, so only the lab worker needs restarting.
