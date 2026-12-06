# Release verification — idle CPU

Implementation commit: `b3719820f68696b4a719d0d0a3cfb208ed56c16b`, 2026-12-06 UTC.

- The previously unpushed cross-day branch (12 commits, tip `676ad3d`) was uploaded before implementation. Optimized code is on GitHub main and `fix/rule-lab-idle-cpu-20261206`.
- Code was fast-forwarded from `ac2b679`. Only the rule lab worker was stopped/started. Platform, source sync, auto-trigger and settlement service PIDs and resource settings stayed unchanged.
- The first release helper attempt could not find `runuser` on PATH after the fast-forward. Its finally handler restored the worker, which performed the additive schema initialization. A second short stop used Python's explicit service-account execution, made a consistent backup and verified data/plan fingerprints, then restored the worker. Both attempts are recorded in the journal and deployment receipt; they are not reported as a single clean cutover.
- Existing experiment, daily and monthly rows match the pre-optimization snapshot. During the second stop, experiment/batch/study records and all 40 continuation plans match before/after initialization. The original and validated cutover backups are stored under `/var/backups/pc28touzhu/releases/rule-lab-idle-cpu-20261206/`.
- New worker PID: `1612280`; CPU quota remains one full core and memory cap remains 256 MiB. The platform serves the exact updated JS without restarting.

## Live observation

- 600.00 seconds, 10.73 CPU seconds: **1.79% of one CPU on average**; highest 15-second interval 2.07%. Earlier ten-second production sampling was 66–74%.
- Peak observed RSS 28.00 MiB. No running backtests during the observation and no automatic service restarts.
- Each of nine streams completed 40–40 polls and captured 2 new issues. No observed retry or backlog; all nine streams are covered through their latest captured issue.
- Final preservation check: 4,435 experiment versions, 192,111 daily rows, 3,288 monthly snapshot rows, and 40 continuation configurations match the pre-optimization snapshot. All daily schedules remain at 2026-12-06T16:10:00Z (2026-12-07 00:10 Beijing). Global long-term retention remains off; test observation sessions remain stopped.
- Main and feature branches contain the implementation and this release evidence. Source code remains at the tested implementation; this final commit adds verification records only.

STATUS: RELEASED_AND_VERIFIED

