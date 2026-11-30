# 当前主线验收证据

## 验收边界

验收时间为 2026-11-30。目标仓库为 `/www/wwwroot/pc28touzhu`，当前提交为 `03141f85665378035e8980ae5905d82c2af6d9bc`，分支为 `main`。验收开始时工作区干净，验证期间没有修改产品源码或测试。全部原始日志和机器结果保存在 `/tmp/pc28-staking-release/current-mainline-qa/`。

## 实际命令与结果

| 范围 | 命令 | 退出码 | 通过/失败/跳过 | 结果 |
| --- | --- | --- | --- | --- |
| 当前全量 Python suite | `python3 /tmp/pc28-staking-release/run_python_checks.py --source-root /www/wwwroot/pc28touzhu --output /tmp/pc28-staking-release/current-mainline-qa/python-current.json` | 1 | 1369/155/2，另有 26 errors | 1552 项运行，耗时 356.498 秒；源测试指纹前后相同 |
| 资金策略域、迁移、API、worker、研究、续算及过关专项 | `env PYTHONPATH=src python3 -m unittest tests.test_rule_lab_staking_domain tests.test_rule_lab_staking_migration tests.test_rule_lab_staking_contract_qa tests.test_rule_lab_staking_qa tests.test_rule_lab_staking_worker tests.test_rule_lab_staking_api tests.test_rule_lab_staking_reports tests.test_rule_lab_staking_continuation tests.test_rule_lab_staking_roll -v` | 0 | 73/0/0 | 全部专项通过 |
| 当前核心模块行覆盖 | `python3 /tmp/pc28-staking-release/current-mainline-qa/measure_coverage.py` | 0 | 89/0/0 | `rule_lab_staking.py` 411/455 行，`services/rule_lab_staking.py` 192/233 行，合计 603/688 行，87.65%；使用标准库行跟踪，不包含分支或 JavaScript 覆盖 |
| 资金编辑器 DOM | `node tests/test_rule_lab_staking_ui.cjs` | 0 | 1/0/0 | 资金编辑器与真实资金展示通过 |
| 资金策略真实 Chromium 流程 | `node tests/test_rule_lab_staking_browser.cjs` | 0 | 1/0/0 | 详情与收藏对照、准确重试、排队、创建及响应式页面通过 |
| 开奖时段 DOM 集成 | `node tests/test_rule_lab_all_play_entry_ui.cjs` | 0 | 1/0/0 | 新建默认值及旧编辑兼容通过 |
| 开奖时段真实 Chromium 流程 | `node tests/test_rule_lab_all_play_entry_browser.cjs` | 0 | 1/0/0 | 三种玩法、两套赔率、草稿编辑、实际 worker、结果和 390/768/1440 布局通过 |
| 旧 schema 副本迁移 | `python3 /tmp/pc28-staking-release/verify_migration.py --source-root /www/wwwroot/pc28touzhu --baseline /tmp/pc28-staking-release/baseline-schema8.db --fingerprints /tmp/pc28-staking-release/baseline-fingerprints.json --expected-schema 10 --output /tmp/pc28-staking-release/current-mainline-qa/migration-copy.json` | 0 | 1/0/0 | 仅在临时副本升级到 schema 10；30 张旧表、191943 行不变，重复初始化幂等，9 个续算哈希和 6 个收藏哈希保持，完整性与外键检查通过，基线文件未变 |
| 旧收益回放对照 | `python3 /tmp/pc28-staking-release/check_legacy_economics.py --source-root /www/wwwroot/pc28touzhu --baseline /tmp/pc28-staking-release/legacy-economics.json` | 0 | 1/0/0 | round 与 legacy 经济结果一致，SHA256 为 `50cae7ec49413197c65a446a857cfaa70a9ef39df865e0fcb42e1ad0b04b77ef` |
| 静态检查 | `git diff --check`、`python3 -m compileall -q src tests`、8 个当前 UI 与测试脚本的 `node --check` | 0 | 3/0/0 | 文档修改前通过 |

全量 suite 的 181 个失败或错误全部来自非 `rule_lab_staking` 测试模块。分布为 `test_auto_trigger_service` 47、`test_cycle_recovery` 24、`test_cycle_recovery_qa` 15、`test_cycle_runtime` 14、`test_schedule_window_cycles` 14、`test_cycle_recovery_api` 13、`test_route_signal_retry` 13、`test_explicit_start` 11、`test_condition_schedule` 8、`test_cycle_qa` 8、`test_schedule_signal_carry` 4、`test_executor_recovery` 2、`test_pc28_draw_service` 2、`test_source_sync_service` 2，以及 `test_cycle_api`、`test_generic_roll`、`test_group_source_contract`、`test_group_triggers` 各 1。全量失败根因未在本任务范围内追查，完整 traceback 保存在 `python-current.json`。

代表性失败详情如下。

| 测试 | 实际差异 |
| --- | --- |
| `tests.test_auto_trigger_service.AutoTriggerServiceTests.test_active_route_continues_when_global_subscription_threshold_is_stopped` | `triggered_count` 期望 1，实际为 0 |
| `tests.test_auto_trigger_service.AutoTriggerServiceTests.test_condition_trigger_skips_when_signal_already_drawn_then_retries_fresh` | `reason` 期望 `issue_already_drawn`，实际为 `signal_not_found` |
| `tests.test_route_signal_retry.RouteSignalRetryTests.test_retry_does_not_depend_on_upstream_returning_the_same_signal` | `IndexError`，列表索引超出范围 |
| `tests.test_cycle_qa.CycleRuntimeQATests.test_increasing_quota_does_not_automatically_unseal_closed_session` | `TypeError`，对 `None` 取下标 |

## 迁移与发布边界

schema 迁移验收只操作 2026-11-28 存档副本的临时复制件，没有访问或迁移生产数据库。没有停止或重启服务，没有部署、外部请求或通知。当前全量仓库 suite 未通过，不能将当前 checkout 记为全仓 QA 通过。
