# M1 页面验收

## 摘要

- 用户最新要求不安排子代理；从本阶段由root独立完成实现及后续所有工作。
- 新资金编辑器、详情/收藏策略对照、实际余额/占款/资金曲线、管理草稿回显与月度导出已实现。
- 新DOM与真实Chromium通过，390/768/1440无页面或抽屉横向溢出。原自助/管理浏览器以及金额/结果/自助/研究/布局DOM通过。
- 仍未部署生产；M1完成后进入M2过关。

## 实际验证

| 命令 | 退出码 | 结果 |
| --- | --- | --- |
| node tests/test_rule_lab_staking_ui.cjs | 0 | 编辑器当前模式字段、空本金/限额、实际资金无输入，通过 |
| node tests/test_rule_lab_staking_browser.cjs | 0 | 真实结果曲线、详情/收藏2/3对照、提交丢响应同key重试、队列、新建/编辑、响应式/dirty/无JS异常，通过 |
| node tests/test_rule_lab_self_service_browser.cjs | 0 | 原模板/批量/队列/对照/XSS/权限，通过 |
| node tests/test_rule_lab_management_ui.cjs | 0 | 原编辑/改名/fork/删除/收据/手机，通过 |
| node tests/test_rule_lab_amount_ui.cjs | 0 | 原估算完整金额与曲线，通过 |
| node tests/test_rule_lab_results_ui.cjs | 0 | 原结果/月报/估算，通过 |
| node tests/test_rule_lab_self_service_ui.cjs | 0 | 原自助DOM，通过 |
| node tests/test_rule_lab_research_ui.cjs | 0 | 原研究DOM，通过 |
| node tests/test_rule_lab_layout_ui.cjs | 0 | 原结果布局与抽屉焦点，通过 |
| git diff --check；node --check变更JS | 0 | 通过 |

红测证据W3-ui-red.log为资金模块不存在断言；W3-browser-red.log为详情缺资金策略入口。浏览器首次实现暴露新抽屉未登记导致遮罩拦截，已在drawerElements登记并修复。第二次测试的uncheck多元素strict错误属于测试定位错误，改为逐个取消后通过，未弱化业务断言。

日志在/tmp/pc28-staking-release/，截图在ui-M1/；已查看390截图。所有fixture为临时SQLite/本机WSGI，未访问生产数据，无外部请求。未测Lighthouse或长期性能，不声明对应指标。
