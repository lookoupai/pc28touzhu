# W5 backend checkpoint

Agent /root/lab, window 01a23a46-b2d0-7cb0-af1e-06e48e47e9d6. Parent assigned W5 backend after W4 commit08d1bee. Workdir /tmp/pc28-cross-day-parity-20261203; never write production. No subagents/commits/deploy/network/send. Allowed files W5 backend; UI remains root next owner.

## Implemented so far

- rule_lab_auto_trigger.py VERSION4, optional strict boolean top-level current_execution_contract on preview/create, flag in preview binding/request hash. v2 source always maps v2 draw/decision. v1+flag full/reuse blocks execution_contract_mismatch. v1+flag conditions-only allowed with clear difference. absentflag legacyAPI retains v1/settlement + legacy_execution_contract difference. No old scores upgraded.
- rule_lab_service.py: `_resolve_definition(...,new_version=False)` permits current flag only new creation and explicit management fork; editflag rejects. Missing risk on clone/edit inherits original. Rule risk presets retain execution metadata; financial gate basis stripped because lab has financial outcome counts; explicitly enabled prediction-basis presets skipped rather than relabeled. Favorites/templates existing freeze/hash already preservefullrisk; realtests prove.
- db_repository.py: ExecutionContractError scoped409. `_guard_execution_contract_update` inside record update blocks eventfulversion/legacybasis changes; missingv1basis equals trigger; v2route inheritsparentmetadata semantically. History ownership checks through directrule+route+rule-run FKs. Minimal additive `auto_trigger_execution_contract_switches` audit table with request/dayuniqueness survivesruledelete.
- Preview opens existingSQLite mode=ro/query_only/BEGIN, noinitialize and consistentboundrepo snapshot. FutureShanghai day only. Manifesthash includes explicituser/rule/dbidentity/request, source/targetcontract, rule+routeconfig hash and inheritedsubscription/sourceconfig hashes (rawcredentialsneveroutput). Oldschema yields explicit blocker beforev2queries.
- Apply transaction: validate exactmanifest/hash/owner/db/plannedlaterday; recheckconfig/inactive/pendingplaced/sendingunconfirmed/retry/openriskgroup/activeruntime/cycleplan/samedayeventsandmoney. Onlyswitchversion/datefields; writespolicy+routeoverride+audit atomically; remainsinactive, idempotentreceipt. No scheduledautoapply/backfill. Newv2eventcontextrejectsdecisionearlierthaneffectiveday.
- `get_auto_trigger_daily_stat_for_date` newselector + `execution_contract_for_day` audithistory. Existing lowlevel dailygetter defaultv1 and explicit2 unchanged. listserviceusesselector, addsselectedmetadata and execution_contract_switch. APIcatchesonlyExecutionContractError structuredstatus/code.
- scripts/maintenance/switch_execution_contract.py: explicit preview/apply subcommands, required db/user/rule/output andeffective-date/request-id ormanifest. ExistingDBonly/noinitialize/newoutputonly; result0success,2blockedpreview,3invaliderror; uses realcurrentclock, noCLIclockoverride.

## Tests/evidence

New tests/test_execution_conversion.py and test_execution_contract_switch.py.
- w5-backend-red.log contains initialconversionbehaviorreds plus initialswitchfixture method-namecollision (notaccepted switch evidence).
- w5-switch-red.log correctedswitchfixture:5behaviorfailures0errors, realAPIwronglyreturned200instead409 and missingcapabilities explicitassertions.
- w5-preset-red.log: validv2riskpresetwasomittedduetogatebasis, meaningfulredfixed.
- w5-backend-green.log:72tests35.974sOK (then two newfocused cases added forfreshmoneyrecheck/backdatednewadmission; noimplementationchanges).
- Currently running affectedregression gate session49621: tests.execution_conversion,execution_contract_switch,execution_contract,execution_contract_migration,execution_settlement_dates,execution_admission,execution_cycle_dates,rule_lab_management,rule_lab_templates,rule_lab_api. Output evidence/w5-backend-regression.log; poll. Covers26newtestsplusaffectedoldpaths.

## Final freeze

Source is frozen. All eight changed implementation/CLI/test files are 0644; git diff --check exit0. No favorites/management/templates file edit was needed because existing full-policy freeze/hash behavior already preserved version; new tests verify those paths. No UI changes, no commit, no production actions.

Final validations:
- Required W5 backend gate: 72 tests in35.974sOK, evidence/w5-backend-green.log.
- Affected repository/runtime/lab regression:122tests35.280sOK, evidence/w5-backend-regression.log. Command: PYTHONPATH=src python3 -m unittest tests.test_execution_conversion tests.test_execution_contract_switch tests.test_execution_contract tests.test_execution_contract_migration tests.test_execution_settlement_dates tests.test_execution_admission tests.test_execution_cycle_dates tests.test_rule_lab_management tests.test_rule_lab_templates tests.test_rule_lab_api -q
- Final review added per-route historicalidentity freezing+409-prevalidation and semantic inheritanceguard. Final switch suite17tests10.874sOK, evidence/w5-switch-final.log. Command: PYTHONPATH=src python3 -m unittest tests.test_execution_contract_switch -q. The full72/122gatespre-date these smallfinalreviewedchanges; rootindependentgatepending.
- There are now27focused W5 tests (10conversion +17switch), all exercised via the gates above.

Final review fixes:
- Manifest stores source_route_contracts; execution_contract_for_day acceptsroute_id and beforeboundaryreturns oldrouteidentity (e.g parenttrigger/routesettlement) ratherthanoverwritingwithparent. V2routesalwaysparentdraw/decision. get_auto_trigger_daily_stat_for_date passesrouteid; lowerlevelgettersremainunchanged.
- Generic eventful ruleversionchange checked before route validation so downgrade cannot return generic400insteadof409. Precheckuses currentvalidatedroutes; ordinarymalformedroutepayload stillgetsnormal400. Finalrecordguardremainswithintransaction and comparesold/new effectiveinheritance.
- Switch fingerprints inheritedsubscription strategy/status/launchmode andsource identity/config hash; secretsneverappear inmanifestoutput.
- Actual CLIpreview test hashesDBbeforeafter and forbidsinitialize; explicitlaterday applytestedwithpatchedclock, remainsinactive.

## UI / next owner contract

1. Lab newcreate and explicit management fork config can send current_execution_contract:true. Ordinary edit must omitthatflag and preserveoriginalriskpolicyexecutionmetadata. Absentflaglegacycopies remainv1; amountreplay unchanged.
2. Auto-trigger preview/create accepts optionaltop-level strictboolean current_execution_contract. UIshouldsendtrueonbothrequests; flagchangesinvalidatepreviewandrequestidempotency. v2source maps2regardlessflag. Legacyfull/reuseblocked codeexecution_contract_mismatch; condition-only allowedwithdifferenceexecution_contract_condition_only. LegacyAPIabsentflag keepsv1withlegacy_execution_contract difference.
3. RulesAPIlist returns daily_stat.execution_contract_version/stat_date_basis/admission_date_basis (admissiononlyv2); eachroute.daily_stat separatelyselectedbydate. item.execution_contract_switch isnullor effective_stat_date/applied_at/source_contract/target_contract/request_id. Current item.daily_risk_control remainscurrentruleversion; donotlabelhistoricaldayfromcurrentrulealone.
4. Save eventfulchangedversion/datebasis raises409 {error,code:execution_contract_locked}. Routeoverridev2mayomitmetadataorincludematchingparentfields; contradictorymetadata400. Missingv1stat_date_basis semanticallytrigger.
5. CLI needs PYTHONPATH=src. Preview: python3 scripts/maintenance/switch_execution_contract.py preview --db /explicit/copy.db --user-id 1 --rule-id 1 --effective-date YYYY-MM-DD --request-id unique --output /new/preview.json. Apply: same script apply --db SAME --user-id SAME --rule-id SAME --manifest /new/preview.json --output /new/apply.json. Realcurrentclock used; applyonlyontheplannedlaterShanghai day, noautomaticlateraction. Preview0eligible/2blocked; errors3. Do not runagainstproductioninthis task.
