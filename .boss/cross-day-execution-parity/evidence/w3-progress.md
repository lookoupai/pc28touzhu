# W3 checkpoint (internal, exclude from commit)

Workdir /tmp/pc28-cross-day-parity-20261203; parent /root; worker /root/repository.
Window 01a23a3a-9f17-7aa2-81c2-d133ba24d380; W1 commit41822f9; W2 commit80fdde2.
No production, no sending/network, no subagents, no commit. Parent owns root verification and wave docs.

W3 implementation complete in allowed files, uncommitted. Prior checkpoint details superseded by actual diff.
- Real routed/no-route settlement freezes trusted draw and observed dates before any economic mutation, waiting truthful; frozen contract, original runtime and progression preserved.
- V2 separate money and complete-group risk sums, receipt idempotency; terminal no-send status sync safely binds existing SQLite connection and finalizes complete group.
- Daily stop records blocked date/scope/cause, closes only correct route/current rule scope; late old results do not overwrite new runtime or manual stops. Cycle finish uses accounting/completion day; sibling route stop does not promote to whole-rule stop.
- Versioned current getters, explicit threshold resume clears only v2 day gate and never reopens old stopped runs. Route metadata inherits version/draw/decision; old v1 recovery semantics retained. Cycle-scoped resume dynamically chooses v2 day ledger, preserves other scopes.
- Dispatch + claim recheck current day and pending exposure. Exact group/parent sibling exemption plus explicit per-evaluation random batch permits same-trigger multiple subscriptions without exempting arbitrary same-issue new rounds. Batch travels via private repository copy and transaction copies, persisted in execution_snapshot.dispatch_batch_id after config hash calculated. Executor reads frozen token. Parent-only exemption includes COALESCE to avoid SQL NULL bypass.
- V2 ordinary route job idempotency adds subscription; v2 no-route adds subscription+rule. This fixes two actual same-signal subscriptions otherwise creating two events but reusing only first job. V1 keys unchanged.
- Pending scope SQL uses indexed open-event + sending/unconfirmed UNION, not full-history correlated OR.
- Profit reporting v2 accounting date, v1 untouched; additive report triggers upgrade idempotent no historical recalculation. Migration fixture drops dependent new report triggers before simulating old schema.

Evidence:
- Durable initial red w3-red-settlement.log (5 tests,6 failures); final red w3-red-final-boundaries.log (sameissue, explicitresume, multiroute continuation). Last case initially test called evaluation (new-round gate) instead of actual dispatch; fixed test path and it proves existing implementation route-scope guard.
- 14 admission+cycle tests GREEN /7.805s (w3-boundaries-progress.log). Includes real 2subscription batch, sameissue denial, queued-yesterday todaygate, pending-unsent wait, explicitresume, multi-route roll continuation.
- FULL final W3+W1W2 GREEN 160tests/66.136s log w3-green.log, process6163 exit0. Modules: execution_contract,risk_ledger,contract_migration,settlement_dates,admission,cycle_dates,profit_reporting,cycle_runtime,cycle_qa,cycle_recovery_qa,group_dispatch,execution_acceptance.
- Legacy regression process29544 GREEN 122tests/61.056s, exit0: unittest auto_trigger_service,cycle_risk_parity,auto_trigger_funded_dispatch,rule_lab_auto_trigger_parity,cycle_api,auto_trigger_always; stdout+stderr w3-legacy-green.log. Reported to parent.
- git diff --check green. New W3 test files chmod0644 done. No source newfile in W3.

All assigned W3 work complete. Root independent W3 gate process78244 running; root owns commit. Historical date-to-version UI selection remains W5; current list uses current rule version, explicit repository getters preserve v1 history. Do not start W4 or rerun tests without new changes/failures.
