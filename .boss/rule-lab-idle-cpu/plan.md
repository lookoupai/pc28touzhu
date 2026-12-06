# Rule lab idle CPU optimization

## Evidence and scope

- 2026-12-06: PID 595723 uses 66–74% of one CPU with no running backtest. There are 40 enabled continuation owners sharing 9 capture streams and 4,435 experiment versions.
- A six-second py-spy sample attributed 91.6% of active samples to retention.dependencies called by commit_capture. The 0.5-second capture budget expires before all streams are visited, repeatedly selecting the 0.25-second worker delay instead of the 15-second idle interval.
- main ac2b679 is already on GitHub. The earlier cross-day branch (12 local-only commits, tip 676ad3d) was pushed to origin/codex/cross-day-execution-parity-20261203 before implementation; the remote tip was verified. Incomplete old temporary worktrees are not code deletions to publish.

## Implementation

Keep the single Python worker and SQLite ledger. Add backward-compatible per-stream next_poll_at / poll_failures / poll_state metadata. Select only due streams before running repair discovery. Persist successful capture and its schedule in the same transaction; persist failures with bounded per-source retry delays. Retain the durable round-robin cursor so budget exhaustion and restart cannot starve unvisited streams. Only observed progress with remaining input justifies rapid continuation. A full overlap page or a persistent gap alone must not create an endless busy loop.

Split input protection from the full cleanup dependency report through shared logic: capture needs ranges, points, date boundaries and retained-source settings, but no risk-day runtime decoding or checkpoint protection. Batch pending-decision reads, reuse repeated date-boundary lookups within one transaction and retain fresh reads on every operation. Common draw protection still includes all sources.

Expose capture schedule and housekeeping status in the existing worker summary. Sleep until due work or the bounded control/heartbeat check; keep live polling and daily append semantics. Capture errors must not delay other sources.

## Verification and rollout

Add deterministic multi-source budget/restart/cooldown/retry/progress tests and input-protection parity/query-scaling tests. Run existing archive, gap repair, continuation, history/retention, worker and UI regressions. Measure the existing-size database on an isolated SQLite backup, compare input protection and economic results, then release with a stopped-worker backup and restart only the lab worker. Observe at least ten minutes of CPU and capture progress, with a target below 5% of one CPU when there is no replay work. Retain all configured continuation settings and existing results. Record actual results and material limits.

## Verified refinements

- Input protection now uses 41 SQL statements on the actual-sized snapshot (formerly 5,037); complete cleanup protection uses 43. Both input-only and complete protection match the former implementation on the same snapshot.
- Isolated probing revealed a second hot loop: retention pages containing only protected rows were still forcing 0.25-second worker wakes. Such unproductive scans now run at up to one page per five seconds when there is no other urgent work. Deletions/reclaims, productive cleanup and active replay retain rapid progress. Input-only cleanup phases also omit risk/checkpoint dependencies.
- A 600-second virtual-clock idle probe used 10.26 CPU seconds (1.71% simulated average), with no capture errors and unchanged experiment/daily/monthly rows. This is preliminary; a live ten-minute measurement remains the release gate.
- On an isolated production snapshot, two consecutive initializations add only next_poll_at, poll_failures and poll_state. All old column values across 34 tables / 792,814 rows are identical and quick_check passes.
- The 100-version, 200-period before/after replay has the same ledger digest. Desktop/mobile browser checks include caught-up, retry and maintenance states.
- Release can restart only the lab worker: static assets are read per HTTP request; the already-running platform worker_status returns the saved JSON including extra fields. Additive schema metadata stays compatible with the previous version if a code rollback is needed.
