# 杀组风控对照发布

运行提交 `6ffa8c7ce703127771b851ab0590280e992c6532` 于2026-11-29 13:36 UTC发布，13:37 UTC通过线上核验。

线上GET批次83 comparison-preview返回39条件/2套赔率，原基准可用、未开启的止盈止损快捷项正确标记不可用。只读POST自定义“每轮最多两期”预览返回2方案/2版本。原批次和78项结果、对象数量、续算配置及实盘业务定义均保持，未保存或运行新的生产对照。

受控发布沿用已有流程，schema10保持；全部冻结原表哈希一致，其他服务PID/重启次数与资源限制保持。执行器临时冻结后已解除。

备份：`/var/backups/pc28touzhu/releases/kill-risk-20261129T133643Z/rule_lab-schema10.db`。
收据：`/tmp/pc28-kill-risk-release/20261129T133643Z/rollout.json`。
验收与线上记录：`/tmp/pc28-kill-risk-release/acceptance.json`、`online.json`。

STATUS: DEPLOYED_VERIFIED
