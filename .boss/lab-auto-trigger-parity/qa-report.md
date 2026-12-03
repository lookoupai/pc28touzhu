# 隔离验收记录

结论：目标样本的实验转换、完整过关执行及跨午夜日风险归属通过隔离测试。测试使用临时 SQLite、模拟开奖与本地测试执行器；未访问生产库，未发送真实投注任务，未部署。

| 验收范围 | 实际命令 | 结果 |
|---|---|---|
| W1 周期生命周期 | `PYTHONPATH=src python3 -m unittest tests.test_cycle_risk_parity tests.test_cycle_runtime tests.test_cycle_qa tests.test_cycle_recovery_qa -q` | 58 tests，OK |
| W2 可选合同 | `PYTHONPATH=src python3 -m unittest tests.test_auto_trigger_funding tests.test_win_streak_roll tests.test_generic_roll -q` | 43 tests，OK |
| W3 账本、转换、API | `PYTHONPATH=src python3 -m unittest tests.test_auto_trigger_funded_ledger tests.test_rule_lab_auto_trigger_parity tests.test_rule_lab_auto_trigger tests.test_rule_lab_auto_trigger_reuse tests.test_rule_lab_auto_trigger_api tests.test_rule_lab_auto_trigger_qa -q` | 61 tests，OK |
| W3 DOM | `node tests/test_rule_lab_auto_trigger_parity_ui.cjs`；`node tests/test_rule_lab_auto_trigger_ui.cjs` | 两项通过 |
| W4 资金派单 | `PYTHONPATH=src python3 -m unittest tests.test_auto_trigger_funded_dispatch tests.test_group_dispatch tests.test_generic_roll tests.test_cycle_runtime tests.test_rule_lab_auto_trigger_parity -q` | 61 tests，OK |
| W5 综合验收 | `PYTHONPATH=src python3 -m unittest tests.test_cycle_risk_parity tests.test_auto_trigger_funding tests.test_auto_trigger_funded_ledger tests.test_auto_trigger_funded_dispatch tests.test_rule_lab_auto_trigger_parity tests.test_rule_lab_auto_trigger_reuse tests.test_rule_lab_auto_trigger_qa -q` | 56 tests，OK |
| 规则页面浏览器 | `node tests/test_rule_lab_auto_trigger_browser.cjs` | Chromium 流程通过；验证创建/复用、幂等重试、编辑、来源漂移、移动布局及零派单 |
| 周期与规则编辑 UI | `node tests/test_cycle_ui.cjs` | 通过；包含有限预算摘要、每份上限、字段编辑往返与旧规则兼容 |
| UI 预览与兼容回归 | `node tests/test_rule_lab_auto_trigger_parity_ui.cjs`；`node tests/test_rule_lab_auto_trigger_ui.cjs` | 两项通过 |
| 完整过关转换与跨午夜日风控 | `tests.test_rule_lab_auto_trigger_parity.LabAutoTriggerParityTests.test_midnight_kill_roll_settles_three_periods_and_resumes_next_day_with_carried_budget`；`tests.test_rule_lab_auto_trigger_parity.LabAutoTriggerParityTests.test_financial_day_risk_is_assigned_to_settlement_date` | 两项通过；三期结算/收工/次日开轮通过；跨日结算记入结算日并于下一自然日重新准入 |
| 补丁格式 | `git diff --check` | 退出码 0 |

本轮发现并修复几处验收问题：条件触发的日统计日期改用调用方提供的评估时间；过关派单在写事件和任务前按总预算及各投注腿单位上限准入；实验转换出的日风控按结算日期统计每日盈亏和财务熔断，启动次数与周期仍按开轮日统计。字段缺省的既有规则保留原日期归属。另补齐规则编辑摘要中的执行预算、投注上限和日风控日期归属说明。

## 生产部署

- 2026-12-02 UTC 部署到当前 systemd 工作目录；重启 `pc28touzhu-platform`、`pc28touzhu-source-sync`、`pc28touzhu-auto-trigger`、`pc28touzhu-pc28-auto-settlement`。
- 第一次启动发现新增的 `auto_trigger_funding.py` 文件为 `0600`，`www` 用户无法导入；已改为 `0644` 后再次协调重启。
- 最终核验：四个服务均为 `active/running`；`/api/health` 返回 `{"status":"ok"}`；来源同步周期 `failed=0`；自动结算运行状态 `success` 且 `last_error` 为空。平台实际返回新版自动规则与实验转换前端资源。
- 无数据库迁移、无历史规则回填；部署没有创建或启用真实规则，也没有调用真实发送。
