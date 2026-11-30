# 资金策略部署验收

## 2026-11-30 当前主线预检

- **本次状态** 已完成仓库内发布预检与回退准备，没有执行部署。
- **当前 checkout** `/www/wwwroot/pc28touzhu`，`main@03141f85665378035e8980ae5905d82c2af6d9bc`。检查开始时与 `origin/main` 同步且工作区干净。此次仅更新 `.boss/rule-lab-staking/` 文档。
- **最近一次有记录的生产版本** `f39871e3bc2a53ac517cbd8184df4423b8621694`，2026-11-29 15:04 UTC，schema10，systemd/SQLite。该记录来自 `.boss/all-play-entry/deploy-report.md`，本次没有访问线上服务或数据库核验当前运行状态。
- **主线差异** 当前 checkout 比最近一次有记录的生产版本更新，包含后续 PC28 执行校验等提交。本轮没有部署这些提交，也没有把它们并入资金策略的功能验收。
- **本地门禁** 资金策略专项 73 项、相关 DOM/Chromium、schema10 临时副本迁移及旧收益基线通过。当前全量 Python suite 有 155 项失败和 26 项错误，完整门禁未通过，当前 checkout 不具备全仓发布签字。
- **运行方式** 仓库部署记录使用 systemd 与 SQLite。没有读取生产 `.env`，没有检查生产服务状态，没有发送外部请求或通知。

### 回退准备

最近记录的代码回退目标为 `f39871e3bc2a53ac517cbd8184df4423b8621694`，该版本使用 schema10。若未来获准回退代码，应保留当前 SQLite 数据并先确认版本兼容，不能把旧数据库覆盖到已有新写入的环境。

已存档的最近一次备份为 `/var/backups/pc28touzhu/releases/all-play-entry-20261129T150428Z/rule_lab-schema10.db`。该快照在 15:06 创建并启动 12 个批次、72 个实验版本之前，因此不包含这些后续实验数据，不能作为当前完整数据库恢复点。将来执行发布时应在停写快照阶段创建新的备份，并在写入恢复后只做代码回退或向前修复。

本次没有停止或重启服务，没有生产迁移、数据库恢复、代码切换或外部通知。全量测试失败详情、迁移副本和功能专项结果见 [当前主线验收证据](current-mainline-evidence.md)。

## 2026-11-28 历史资金策略生产部署

**状态：已部署并完成线上核验。** M1 真实本金/有限倍投/均注对照与 M2 单玩法过关已同时可用。

- 运行代码提交：`aef89ae75dece7bac66cbe178d56ab9b1be464bf`，原提交 `c4396d146a776eca9ced6a1b11c2ced2a6143c21`。
- 切换时间：2026-11-28 21:31 UTC；最终核验：2026-11-28T21:33:54+00:00。
- 页面：<https://tg.dca.de5.net/rule-lab>，按既有管理员权限访问。
- 实验库备份：`/var/backups/pc28touzhu/releases/staking-20261128T213126Z/rule_lab-schema8.db`。
- 精确提交验收文件：`/tmp/pc28-staking-release/acceptance.json`；其Python/UI/迁移/经济/性能门禁均通过。

## 生产切换与数据

先停止实验worker及API，冻结后备份实验库，代码快进到验收提交，以www用户两次执行schema9初始化。在恢复写入前对原30表的193427行全部旧列做哈希核对，结果相同；完整性和外键检查通过，业务订阅/规则/路由配置哈希保持。

只读线上核验通过：原53个批次、1780个实验冻结定义及完成成绩保持，9个续算配置/启停/时间保持，收藏及队列成员关系保持。没有通过验收操作创建新资金实验。API、页面、三个模式options、新资源均正常，未登录API按预期拒绝；公共域名健康200，新资源200，未登录规则页401。

1440与390真实Chromium在线验证通过，初始本金保持空白、过关默认3关、字段/布局无溢出、无JS异常；线上验证0个写请求，0个外部请求。截图已查看：online-funding-1440.png、online-funding-390.png。

## 发布期间影响及恢复

API停止的短暂窗口内，Telegram执行器请求平台时连接被拒绝，现有systemd Restart=always使其自动重启两次（NRestarts 185→187）。发布脚本的“其他服务PID/状态不变”检查因此失败，初始rollout.json的failed状态原样保留；没有将其改写成无异常发布。

API及实验worker已经恢复后，保留新数据库并完成后续只读复核，没有用旧备份覆盖新写入。执行器于21:31:31 UTC恢复；截至最终核验重启计数稳定187，心跳online/延迟1秒、近期失败连续数0，恢复后69条日志中无cycle error/Traceback/进程退出。最终完成记录completion.json明确记载此事件和恢复状态。

来源同步、自动触发、自动结算服务PID及状态保持；旧批量队列仍inactive。实验worker维持1核CPU额度、256MiB内存、0swap，其他资源配置均未变。

本次不扩大到执行器断连容错修改；后续平台发布须将其API依赖纳入可用性判断，不能再次假定共享API短暂停机会保持执行器PID。

## 证据与回退边界

`/tmp/pc28-staking-release/20261128T213126Z/rollout.json` 保留原始切换和异常；`completion.json` 是最终已部署核验记录；`online.json`、`online-ui.json` 为业务及页面证据。最终记录文档另行提交，不改变已验收运行源码。

写入恢复前可以回退冻结实验库及原提交；当前已恢复写入，后续回退必须保留新增数据并做向前修复或专项迁移，不能直接覆盖旧库。此次未向远端推送。

**历史 STATUS**: DEPLOYED_VERIFIED_WITH_RECOVERED_RESTART

**当前 STATUS**: PREFLIGHT_ONLY_NOT_DEPLOYED
