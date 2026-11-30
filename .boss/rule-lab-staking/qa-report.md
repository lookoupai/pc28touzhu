# 资金策略最终 QA

## 摘要

- **验证结论** 资金策略的当前专项 Python、DOM、Chromium、迁移副本和旧收益基线均通过。当前全仓 Python 门禁未通过。
- **测试范围** `main@03141f85665378035e8980ae5905d82c2af6d9bc` 上的资金策略、单玩法过关和资金策略与开奖时段集成。
- **专项通过率** 73 项 staking Python 测试和 89 项覆盖率测试通过，资金策略 DOM/Chromium 及开奖时段 DOM/Chromium 各 1 个流程通过。
- **覆盖率** 当前两个 Python 资金核心模块行覆盖率 87.65%，不包含分支或 JavaScript 覆盖率。
- **全仓结果** 1552 项中 1369 通过、155 失败、26 errors、2 跳过。失败来自自动触发、周期/续算、来源同步和 PC28 开奖等非 `rule_lab_staking` 测试模块。
- **遗留风险** 全仓失败根因尚未追查，当前 checkout 不能获得全仓 QA 通过结论。专项证据与逐项 traceback 见 [当前主线验收证据](current-mainline-evidence.md) 和 `/tmp/pc28-staking-release/current-mainline-qa/python-current.json`。

本次 M1 真实本金/有限倍投及 M2 单玩法过关均已完成。当前复验针对主仓库现有实现，未修改产品源码或测试。

## 2026-11-28 历史验收基线

- 完整 Python 发现集：1447 项，1445 通过，0 failures，0 errors，2 个原有外部快照条件跳过；耗时 319.837 秒，112 个模块。
- 全量运行前后 src/tests/scripts 指纹相同：`bc50001ed231d273ffd001cf0ffcb450b76d249bce78ada4035ab292fbfbb9dd`。正式发布接受记录在提交后绑定精确 SHA。
- 资金专项 73 项通过；两个新核心 Python 模块可执行行覆盖 450/477=94.34%。不包含分支或 JavaScript 覆盖率。
- 14 组最终 UI/浏览器检查通过：资金 DOM、资金 Chromium、研究 Chromium、刷新 Chromium、续算 Chromium，以及 final-legacy-ui.json 内 9 组金额/结果/自助/研究/布局/管理/观察回归。
- 生产 schema8 一致副本升级 schema9 两次通过：30 张旧表、191943 行所有原列未变，9 个续算配置哈希、6 个收藏哈希保持，外键和完整性检查通过，基线副本未变。
- 原 round/legacy 跨月及晚到结算经济基线逐项相等，SHA256 `50cae7ec49413197c65a446a857cfaa70a9ef39df865e0fcb42e1ad0b04b77ef`。
- git diff --check 通过；变更 JS 语法检查、Python 编译及核心事务/归一化/权限路径审查通过。

## 历史关键行为证据

| 合同 | 已验证内容 | 测试 |
| --- | --- | --- |
| CM01 | 空配置旧语义、原表值/hash、可重复迁移 | migration、旧经济基线 |
| CM02 | 占款/可用/结算守恒，金额精度与限额 | contract_qa、domain、worker |
| CM03 | 10→20→40、退本、封顶、余额25停投保留15 | contract_qa、worker、qa |
| CM04 | 来源快照、2/3对照、并发幂等及整体回滚、权限 | api、qa、browser |
| CM05 | 待结算暂停重启、跨日/跨月、分段与连续等价 | continuation、roll、worker |
| CM06 | 收藏/fork/排名分组、实际资金/月度/CSV | reports、browser |
| CM07 | 日风控优先、停止期号稳定、旧风险重开等价 | qa、worker、contract_qa |
| CM08 | 空本金、字段随策略、精确重试、dirty/焦点、390/768/1440 | ui、browser |
| CM09 | chain/all_in、净利加关/退本保持、尾差/结束动作、无效轮 | roll、continuation、browser |

## 历史修复记录与测试限制

首次全量1447项出现7个维护脚本schema白名单错误，实际修复两个维护脚本后10项专项及最终完整全量通过。旧续算浏览器发现原风控文案被替换，已按研究类型区分并复验。先前失败日志 python-full.json、final-continuation-browser.log 保留，不计为成功。

两个跳过项要求显式提供旧的外部源快照；本次没有伪造该环境。另行执行上述本项目当前生产副本迁移，以及临时源的真实跨月续算与资金断点等价验证。过时的早期通用 test_rule_lab_ui.cjs 不声明通过，当前界面由列明的专项真实检查覆盖。

## 历史同输入性能

使用独立临时源和账本，100条预热＋120条目标开奖、12个冻结版本，旧/新代码交替串行各3次；worker耗时不含造数。旧经济结果和新资金均注经济结果一致。

| 路径 | wall中位秒 | CPU中位秒 | 列表毫秒 | 峰值RSS MiB |
| --- | --- | --- | --- | --- |
| 原均注旧代码 | 1.3828 | 1.2667 | 2.43 | 37.25 |
| 原均注新代码 | 1.4022 | 1.2838 | 2.547 | 37.62 |
| 真实本金均注 | 1.6272 | 1.4923 | 3.008 | 37.71 |
| 有限倍投 | 1.5917 | 1.444 | 3.486 | 37.62 |
| 单玩法过关 | 1.6059 | 1.4905 | 3.932 | 37.61 |

原均注 CPU 比率 1.0135；这是本机确定输入样本，不是生产分位或长期容量承诺。既有工作预算、保存/运行数量及256MiB资源配置保持。

完整原始证据位于 `/tmp/pc28-staking-release/`：python-final.json/log、final-legacy-ui.json、final-*.log、coverage.json、migration-final-precommit.json、legacy-economics-final.json、benchmark.json；波次红绿证据见各 W*-evidence.md。

**历史状态（2026-11-28）**: PASS

## 2026-11-30 当前主线复验

| 范围 | 实际结果 | 退出码 | 通过/失败/跳过 |
| --- | --- | --- | --- |
| 全量 Python 发现 | 1552 项，耗时 356.498 秒 | 1 | 1369/155/2，另有 26 errors |
| 资金策略专项 Python | 域、迁移、合同、QA、worker、API、报告、续算及过关 | 0 | 73/0/0 |
| Python 行覆盖率 | 两个资金核心模块 603/688 行 | 0 | 89/0/0，87.65% |
| 资金 DOM / Chromium | 编辑器 DOM 与临时 WSGI/SQLite 真实浏览器流程 | 0 | 2/0/0 |
| 开奖时段集成 DOM / Chromium | 资金策略入口的时段默认、编辑、worker、结果及响应式流程 | 0 | 2/0/0 |
| schema8 存档副本迁移到 schema10 | 30 张旧表、191943 行、9 个续算哈希、6 个收藏哈希保持，重复迁移成功 | 0 | 1/0/0 |
| 旧收益基线 | round 与 legacy 结果及 SHA256 保持 | 0 | 1/0/0 |
| 静态检查 | `git diff --check`、Python 编译、8 个 JavaScript 文件语法 | 0 | 3/0/0 |

全量失败分布为 `test_auto_trigger_service` 47 项、`test_cycle_recovery` 24 项、`test_cycle_recovery_qa` 15 项、`test_cycle_runtime` 与 `test_schedule_window_cycles` 各 14 项、`test_cycle_recovery_api` 与 `test_route_signal_retry` 各 13 项、`test_explicit_start` 11 项、`test_condition_schedule` 与 `test_cycle_qa` 各 8 项、`test_schedule_signal_carry` 4 项、`test_executor_recovery`、`test_pc28_draw_service`、`test_source_sync_service` 各 2 项，以及另外 4 个模块各 1 项。当前 `python-current.json` 中没有 `rule_lab_staking` 测试失败。失败常见表现包括 `triggered_count` 为 0、`signal_not_found`，以及列表索引和空值错误。全量失败根因未在本功能边界内追查。

覆盖率、迁移及收益对照命令与原始结果位于 [当前主线验收证据](current-mainline-evidence.md) 和 `/tmp/pc28-staking-release/current-mainline-qa/`。复验期间 `src/tests/scripts` 指纹前后为 `e17b6dad60f8e37688bd8c3244dc8ee5b26cbd8b1f2c2939b7bf0fe12b99d6a1`，产品代码和测试保持不变。

**STATUS**: REVISION_NEEDED
**REASON**: 资金策略专项门禁通过，但当前主线全量 Python suite 存在 155 项失败和 26 项错误，需在全仓 QA 通过后才能标记整体质量门禁完成。
