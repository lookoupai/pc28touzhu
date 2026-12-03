# W4 实施证据

2026-12-03。界面沿用现有实验详情抽屉与样式，未修改业务启停。

- RED：新增DOM测试因实验详情缺少配对入口失败；追加“读取中禁止切换会话”行为测试也先失败。
- GREEN：`node tests/test_execution_observation_ui.cjs`通过；覆盖默认关闭、既有完整生成规则选择、3天默认/7天上限、响应未知后的同request_id和完整payload重试、会话读取锁定、服务返回incomplete不误报开启、首差异、真实时间、导出、停止、XSS与权限清理。
- 原有`node tests/test_rule_lab_auto_trigger_ui.cjs`通过。
- 真实浏览器：`env PYTHONPATH=src node tests/test_execution_observation_browser.cjs`通过。桌面1440×1000与手机390×844；真实临时API开启配对时原规则inactive/实验paused/0jobs保持，测试控制入口随后实际离线执行4期跨午夜，界面双方4笔零业务差异，真实JSONL导出，关闭采集后原业务保持active/running。
- 浏览器无pageerror、无外部网络发送。手机金额/日期三列边界断言通过，抽屉可向下滚到最后事实字段。
- 真实viewport截图：`/tmp/pc28-execution-observation-ui-evidence/desktop.png`、`mobile-facts.png`、`mobile-dates.png`、`mobile-bottom.png`；已直接查看desktop/mobile-dates确认可读。
- `node --check`、Python fixture/API编译与`git diff --check`通过。

实际写集为原计划8文件中的7个：新增UI模块、DOM测试、真实fixture、浏览器测试；修改HTML/CSS/API asset注册。现有`rulelab:detail/detail-close`事件已足够，`rule_lab.js`未改。普通界面不展示内部hash/原始JSON；具体停止原因、来源发布时间/本侧观察/实际开奖/结果可用、资金与风险日状态均用中文呈现。

W5独立试跑截止lease尚未开始；没有生产数据写入或真实发送。

Root独立复验：新增DOM、真实Chromium与原转换DOM共3脚本全部通过；日志 `/tmp/pc28-execution-observation-w4-root.log`。手机日期/金额视觉复核通过。
