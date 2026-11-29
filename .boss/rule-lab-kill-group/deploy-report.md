# 杀组实验室发布

## 摘要

- 已发布运行提交`95494a8600f95b257f448f7e3c28f4410789b72b`，2026-11-29 10:20 UTC上线并完成线上核验。
- 目标页面沿用`https://tg.dca.de5.net/rule-lab`；新增杀组配置、实际赔率及三笔诊断，无新服务/依赖/调度任务。
- 数据升级仅schema9→10两列；实际冻结发布30表203493行原列哈希全部保持，初始化两次、完整性/外键通过。
- 沿已有受控脚本发布；运行提交与最终验收指纹绑定。

## 操作与恢复方案

`/tmp/pc28-kill-group-release/release.py`默认只读preflight。apply要求生产main和开发分支干净、目标为已验收精确提交、路径白名单、当前schema9、API及实验worker健康、旧批队列服务停用。观察实际执行器主线程位于两轮间sleep后临时冻结其cgroup并再次核对syscall，停止实验worker/API，备份SQLite，快进代码，www身份初始化两次，核对全部原列及业务配置哈希，服务就绪后解除冻结。finally确保解除冻结。

仅在写入未恢复时允许用冻结备份恢复实验库；服务已恢复后不得覆盖新数据。其他服务PID/重启次数及worker资源限制必须保持。本次不修改实盘派单、执行器代码和自动规则。

## 实际发布与验收

执行器在10:20:19～10:20:23 UTC约4秒临时冻结后解除，MainPID=2076360及NRestarts=187保持，FreezerState=running，心跳online、近期连续失败0。API/实验worker恢复active，其余业务服务PID/状态和资源配置保持。备份位于`/var/backups/pc28touzhu/releases/kill-group-20261129T102019Z/rule_lab-schema9.db`。

GET健康、管理员页面/新静态文件、options、队列和收藏均200；匿名接口拒绝。原53批次、1780实验冻结定义与已完成成绩、staking_policy、9续算控制、6收藏及19队列成员保留。三个只读情景POST证明部分退本总投30/返10/净亏20且覆盖命中；过关9→12→15净利15.84；10%拨款100实际三注99；对象数量前后相等。

线上Chromium仅GET/HEAD，杀组/固定排除/比例资金/开轮时段和390/1440均验证；0写请求、0外部请求、0JS错误、无横向溢出，手机截图已查看。外部域名通过具名健康检查User-Agent核对健康/静态文件200、匿名页面401；默认Python User-Agent曾被入口403拒绝，未改网关规则。

原始收据`/tmp/pc28-kill-group-release/20261129T102019Z/rollout.json`；`acceptance.json`绑定精确运行提交与源码，`online.json`、`online-preview.json`、`online-ui.json`及`completion.json`记录真实核验。文档另行提交，不改变已验收源码。

**STATUS**: DEPLOYED_VERIFIED
