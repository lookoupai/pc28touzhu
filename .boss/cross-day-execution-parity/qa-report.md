# 跨日执行契约 QA 报告

## 摘要

- 验证范围：显式v2时间契约、独立日风险账、整期金融结果、实际派单与结算、旧版兼容、实验可见机会、转换保存、受控切换、只读对账工具。
- 七日真实双引擎已通过：大小单双各2880个候选期，共5760期；比较字段差异0。大小实际接受2880期，单双实际接受146期（日风控停止后保留未接受候选）。两组均覆盖7个上海自然日。
- 新共享核心行覆盖率94.94%（150/158）；本次新增／修改可执行行覆盖率90.93%（1414/1555）；总测量语句覆盖率84.83%。没有未测量的变更Python文件。
- 完善后的工具／双引擎／周期／切换覆盖门禁66项通过；真实浏览器新建、保存、旧版提示、复制新版及转换通过。
- 最终主回归1881项：1879通过、0失败、2跳过，696.080s，退出0。新增专项19项通过；独立用例合计1898通过、0失败、2跳过。代码及隔离验收通过，发布观察保留为后续门槛。
- 未部署、未切换生产规则。72小时线上观察仍待发布；两个依赖指定旧生产快照的历史续算测试按原条件跳过。

## 实际执行记录

所有命令在 `/tmp/pc28-cross-day-parity-20261203` 执行。表中通过／失败／跳过仅为该命令结果，重叠用例不重复汇总。

| 范围 | 完整命令或可复现入口 | 退出码 | 通过/失败/跳过 | 失败详情 |
|---|---|---:|---|---|
| W1时间与日风险 | `PYTHONPATH=src python3 -m unittest tests.test_execution_contract tests.test_rule_lab_risk tests.test_win_streak_roll -q` | 0 | 63/0/0 | 无 |
| W2账本与迁移 | `PYTHONPATH=src python3 -m unittest tests.test_execution_contract tests.test_execution_risk_ledger tests.test_execution_contract_migration tests.test_auto_trigger_funded_ledger -q` | 0 | 57/0/0 | 无 |
| W3派单结算与周期 | `waves.json` W3 `greenGates[0]` 完整argv | 0 | 107/0/0 | 无，57.157s |
| W4真实实验worker | `waves.json` W4 `greenGates[0]` 完整argv | 0 | 90/0/0 | 无，16.332s |
| W5转换切换后端 | `waves.json` W5 `greenGates[0]` 完整argv | 0 | 97/0/0 | 无，53.189s |
| W6A计账及原轮回归 | `evidence/w6a-progress.md` 中完整命令 | 0 | 136/0/0 | 无，84.224s；额外直派持续轮1项通过 |
| 最终稳定版本覆盖门禁 | 下方“补充覆盖命令” | 0 | 66/0/0 | 无，69.759s |
| 七日两引擎 | `PC28_PARITY_EVIDENCE_DIR=/tmp/pc28-cross-day-final-evidence PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_seven_days_of_big_small_and_odd_even -v` | 0 | 1/0/0 | 无，399.915s；含2个玩法子场景，5760逐期比较 |
| DOM及真实Chromium | `node tests/test_execution_contract_ui.cjs && node tests/test_execution_contract_browser.cjs && node tests/test_rule_lab_auto_trigger_browser.cjs` | 0 | 3脚本/0/0 | 无；真实WSGI/API往返，零派发副作用 |
| 独立P1复验 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src:. python3 /tmp/pc28-cross-day-late-delivery-probe.py` | 0 | 1/0/0 | 无；原金融账0变为-1000分，miss=1，stopped |
| 独立方向审查复验 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src:. python3 -m unittest tests.test_execution_parity_audit -q`（独立审查当时版本） | 0 | 13/0/0 | 无，2.496s；后来增加第14项未知时间区间拒绝测试，包含在最终66项中 |
| 主回归最终复跑 | 下方“主回归命令” | 0 | 1879/0/2 | 无，696.080s；跳过原因见后文 |

补充覆盖命令（coverage工具位于已有临时工具目录，无项目依赖变更）：

```sh
COVERAGE_FILE=/tmp/pc28-cross-day-final-supplement.coverage PYTHONDONTWRITEBYTECODE=1 \
PYTHONPATH=src:/tmp/pc28-cycle-test-tools python3 -m coverage run \
  --source=pc28touzhu,scripts/maintenance -m unittest \
  tests.test_execution_parity_audit \
  tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_four_modes_across_midnight_use_actual_engines \
  tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_delayed_results_and_worker_restart \
  tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_visible_prediction_streak_condition \
  tests.test_cross_day_execution_parity.CrossDayExecutionParityTests.test_refund_rules_with_13_14_and_triplets \
  tests.test_win_streak_roll_stop tests.test_execution_cycle_dates \
  tests.test_cycle_risk_parity tests.test_execution_contract_switch -q
```

主回归命令：新W6模块已有独立门禁，包括耗时七日回放；以下重新执行原完整发现集。

```sh
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 - <<'PY'
import unittest
suite=unittest.defaultTestLoader.discover('tests',top_level_dir='.')
def flatten(suite):
    for item in suite:
        if isinstance(item,unittest.TestSuite): yield from flatten(item)
        else: yield item
selected=unittest.TestSuite(t for t in flatten(suite) if t.__class__.__module__ not in
    ('tests.test_execution_parity_audit','tests.test_cross_day_execution_parity'))
result=unittest.TextTestRunner(verbosity=0).run(selected)
raise SystemExit(not result.wasSuccessful())
PY
```

## 红测、失败与修复记录

- 原始午夜失败：实验提前用目标开奖日准入；实跑用处理日记迟到开奖损益。W1–W4分别有真实行为红测，非导入失败。
- W6实际双跑发现：持续财务轮被重复记为新触发而刷新冷却；单轮金额停止关闭财务runtime却不收口过关周期。均先失败，修复后四玩法实际记录和每日金额一致。
- 独立审查P1：超时void→迟到delivered后整期组已完成缓存导致金融损失漏记。修复重开风险组、撤回原整期金融汇总再计算；原始单腿金额不重记，日停／人工停不自动恢复。独立诊断与单腿、多腿、重复回执回归通过。
- 独立审查P1：旧对账字段未比较方向及腿，可能相反方向净额相同也通过。已将玩法、方向、实际腿集合及金额列为必需；反例返回different，缺字段返回incomplete；最终七日证据重新生成。
- 初次全量覆盖运行：1881项，1876通过、3失败、2跳过，1358.093s。历史缓存隔离测试在纯Python coverage下触及100×0.5秒测试预算；正常复跑通过，业务断言未放宽。另两条旧过关停止原因失败已在基线3f124ae独立复现（2失败/0错误，0.977s），修复仅保留周期自身的目标／爆仓原因，不改变日停标记。既有测试断言未改，31项相关回归通过。
- 本轮修复通过后执行最终主回归，不把初次失败运行记为通过。

## 证据真实性与范围

实验侧实际 `RuleLabWorker`、源SQLite和实验SQLite；通过临时库插入触发器记录真正接受的决策，从成功commit后的真实结果及持久化日账核对结算。实跑侧实际规则创建、派单、任务回执、结算及周期服务，无测试替身替换金额、风险或决定函数。仅时钟、外部预测统计和网络投递被替换。

密集回放使用一个外层临时数据库事务，内部生产事务和savepoint仍执行；断点恢复、重启、幂等、多腿局部完成与回滚另有实际提交测试。每个候选期比较接受状态；已接受期比较玩法、方向、各子注金额、决定时间、条件截止期、总金额、准入／归账日、净额以及日／单轮停止作用域和原因。两边逐期结果均与实际持久化每日净额和笔数勾稽。

未下注期仅比较接受状态和日风险停止。条件未满足、冷却、窗口、等待结果等内部跳过原因未全部归一，不宣称这些内部标识逐项相同。七日对照是合成但真实执行的输入样本，不证明旧生产规则历史已经与实验重合；旧实验终态已清理时capture明确证据不足。

覆盖边界包括：午夜、迟到与乱序可见结果、worker重启、未知时间等待、多路由相互隔离、同组局部发送、13/14及豹子退款、倍投、杀组、过关、旧历史版本、API所有权和参数校验。多目标通过专门集成测试验证金额及停止范围，不把一个实验金额冒充多个目标的合计敞口。

## 覆盖率与未覆盖说明

本目录保留 `evidence/pc28-cross-day-final-coverage-summary.json`；完整 `pc28-cross-day-final-coverage.json` 与逐期轨迹、测试日志随发布证据包提供。新增核心至少70%的门槛通过；变更行整体超过80%。CLI比较覆盖100%，切换CLI89.13%，对账模块88.63%。每个文件的未覆盖行在JSON中列出。

`dispatch_service.py` 整文件89.55%，其中本次修改行78.26%（18/23），未覆盖157、1396、1399、1400、1510，属于另一条直派兼容分支的v2传播／闸门／幂等键；主直派与路由真实路径另有执行契约及持续轮测试。没有为覆盖率构造无意义断言。`pc28_auto_settlement_service.py`整文件69.15%、变更行100%；`platform_service.py`整文件78.65%、变更行100%，未全面触达的旧外围轮询／错误分支列在JSON，未调用线上外部服务补覆盖。

合并覆盖时，时间线后期改动的对账与自动结算文件只采用最终稳定版本补充数据，避免旧行号漂移虚增覆盖；其余未变文件合并全量与补充实际执行数据。纯Python tracer的性能提示不是测试失败。

两个原有跳过项依赖明确提供的2026-11旧生产快照及只读来源环境变量：`ContinuationProductionSnapshotQaTests` 两项。没有设置这些变量或伪造该特定历史快照。当前v2旧schema迁移、重复初始化、旧列保护和切换均在可复现临时数据库测试中完成。

## 契约矩阵与发布限制

CM1–CM6分别由 execution_contract、risk_ledger、settlement_dates、admission、cycle_dates、lab_calendar、lab_version、conversion、switch及真实浏览器落实；CM7由 parity_audit 与 cross_day_execution_parity落实。生产补丁只做 `git apply --check`，26个源／工具路径与基线只读核对无差异；未应用。

线上至少72小时、3个午夜、大小单双各1000候选、完整输入、0内部差异的观察仍为 pending。后续发布步骤及回滚约束见 `release-preparation.md`。

**STATUS**: DONE_WITH_CONCERNS
**REASON**: 本地代码、主回归、专项双跑与可审查证据已完成；已声明的跳过原因范围、指定旧快照审计和线上72小时观察不伪报完成。
