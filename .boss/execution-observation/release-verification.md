# 默认关闭发布验证

2026-12-03 UTC。运行代码提交 `5a32a6a`，生产目录 `/www/wwwroot/pc28touzhu`。

- 发布前检查没有pending/sending/unconfirmed任务；停止原9个写服务后分别备份平台与实验库。
- 加法迁移由原服务用户www执行。前后规则、跟单方案、金融记录、任务和实验/日账摘要完全相同。
- 原9个服务恢复active。管理员只读API确认配对enabled=false、items为空、独立试跑期限0条；原14条规则保持原状态和版本。
- 新页面、样式和execution_observation.js响应200；实验worker继续使用1核、256MiB限制。
- 首次启动期间新接口曾短暂503；后续直接服务检查、全部只读线上检查均通过。没有用故障响应替代通过结果。
- 真实3天试跑尚未启动；投递目标等待用户选择。未新增调度或外部消息。

备份和发布日志位于 `/tmp/pc28-execution-observation-qa-20261203`。完整指南见 `docs/EXECUTION_OBSERVATION.md`，独立回归证据见同目录qa-report及evidence。

STATUS: RELEASED_DEFAULT_OFF
