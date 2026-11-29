# W3 API及页面闭环

`W3-api-red.log`先验证选项缺杀组、指定赔率未筛选、对照丢执行配置、CSV缺单位；实现后实际WSGI/SQLite创建、批量预览/保存、幂等、权限、编辑、收藏、排名和资金对照通过。对照中同数值“每组合金额/每轮资金”不同，明确为整体方案比较。

`env PYTHONPATH=src python3 -m unittest tests.test_rule_lab_kill_group_api tests.test_rule_lab_realistic_api tests.test_rule_lab_staking_api tests.test_rule_lab_realistic_reports tests.test_rule_lab_staking_reports`：28项、0失败、0跳过，退出0，`W3-api-green.log`。杀组数据质量新增来源combo及较晚抓取时间用例通过。

真实Chromium先在`W3-browser-red.log`因前端固定两套赔率校验失败。实现并修复初始自然风控字段不完整问题后，创建、三笔诊断、草稿编辑、实际worker运行、最近一期三笔、资金对照、390/768/1440无溢出通过，`W3-browser-green.log`。截图已实际查看。

全量UI发现旧`test_rule_lab_ui.cjs`等待已移除的批次列表文案和内联表单，原生产基线1711d6d同样失败（`legacy-ui-baseline.log`）。该测试已改为当前抽屉主路径；覆盖真实表单错误/零创建、50版本保存、分页、系统档位及丢响应核对、实际结算/详情/CSV、临时读取失败保留结果、XSS纯文本、权限和手机/键盘。原复杂月报、队列、比较和自动刷新由现有独立专项继续验证；没有加skip或以旧DOM兼容代码恢复已移除入口。

**STATUS**: PASS
