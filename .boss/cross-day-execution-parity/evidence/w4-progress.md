# W4 completed implementation checkpoint

Agent /root/lab; contexts 01a23a44-fd20-7f02-9ff2-7324d057190c and 01a23a46-b2d0-7cb0-af1e-06e48e47e9d6. Workdir /tmp/pc28-cross-day-parity-20261203, branch codex/cross-day-execution-parity-20261203. W1 41822f9 / W2 80fdde2 / W3 03384a0. Source code is stable and ready for root independent gate. No commit, production write, network/send/deploy or subagent occurred.

## Changed files

- domain/rule_lab_entry.py: execution_opportunities derives finite observation times from known predecessor draw, source prediction availability, previous result/feature visibility, midnight and configured window starts. Forecast cutoff is predecessor open + 170 seconds, inclusive; no target actual future open fallback.
- rule_lab_worker.py: explicit v2-only opportunity loop, per-opportunity durable cursor and accepted-decision dedup; live retries same unaccepted target after midnight without recounting source skip/processed-period totals; source timing preserved for ordinary as well as timed plays; pending availability outside the 100-row feature window included; v2 settlement never immediate on legacy risk mode; v1 remains original scheduler. v2 settlement passes trusted draw open, max(open, source-created), and logical processing time. Study evidence still hashes source/history independently of candidate account state.
- domain/rule_lab_risk.py: v2 day limits use shared exact-cent daily_stop_reason with explicit financial counts; old branch unchanged.
- services/rule_lab_store.py: v2 decision day is checked independently at commit, pending barrier applies even without round/funding policy, outcome visibility/date validation happens before financial mutation. Existing results-only persistence retained.
- services/rule_lab_service.py: explicit boolean current_execution_contract=True is consumed at new creation and freezes execution_contract_version=2, stat_date_basis=draw, admission_date_basis=decision. Low-level normalizer unchanged; amount replay carries exact original policy.
- tests/test_execution_lab_calendar.py + test_execution_lab_version.py: 16 focused tests, real temporary source + SQLite worker path, first opportunity, old -40 schedule, no borrowed future day, midnight retry, delayed/older-than-history result, no early credit, draw-day statistics, restart dedup, missing direction/predecessor, entry window funding, source-created before open, explicit creation, legacy shape, amount replay version preservation.

No changes were necessary in domain/rule_lab.py or domain/rule_lab_staking.py. All seven touched source/test files chmod 0644. Existing dirty tasks.md and waves.json belong to root; this agent did not edit them.

## Evidence

- evidence/w4-red.log: behavioral red record (first available vs -40, future-day live admission, midnight opportunity, late actual draw extending forecast, valid current-contract creation rejected by old schema). The first draft live test seeded a risk row that retention could remove; final live test instead creates and settles an actual worker decision, no seeded risk ledger. Creation red shows an actual valid request rejection, not an import/setup failure.
- evidence/w4-green.log: final command below ran 90 tests in 16.042 s, OK.
- git diff --check: exit 0.

PYTHONPATH=src python3 -m unittest tests.test_execution_lab_calendar tests.test_execution_lab_version tests.test_rule_lab_risk tests.test_rule_lab_worker tests.test_rule_lab_results_store tests.test_rule_lab_results_replay tests.test_rule_lab_staking_worker -q

## W5 handoff limitations

The creation opt-in is `current_execution_contract: true`; false/absent preserves existing low-level/default behavior. It is validated as strict boolean. `_resolve_definition` currently rejects this flag whenever `original_batch_id` is provided, with `execution_contract_locked` 409. This intentionally protects edit/ordinary-save; W5 must distinguish an explicit new-version fork from ordinary edit if that fork should opt in to v2. Full conversion/favorite/template/management/UI propagation belongs to W5 and has not been altered here. Existing amount replay preserves both v1 and v2 exactly, proven with current-source verification and 100-row warm history. No migration/production switch performed.
