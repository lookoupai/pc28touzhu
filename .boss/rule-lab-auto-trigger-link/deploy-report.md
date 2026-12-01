# 发布记录：实验创建自动触发规则

## 摘要

- **已部署并完成线上只读验收。** 功能提交 `a04b9a27c939fa521357a1019f6af929513b6300`，2026-12-01 04:14:55～04:15:01 UTC完成正式代码切换、最小迁移及API核对；之后真实桌面/手机浏览器预览通过。
- 访问地址沿用 `https://tg.dca.de5.net/rule-lab` 和 `https://tg.dca.de5.net/auto-triggers`。平台及自动触发worker均active，健康接口200；没有创建、启用或发送任何生产投注规则用于验收。
- 原60批次、2158实验版本、37续算系列及21来源、20跟单、13规则的配置指纹保持；实验库仍schema10，实验worker、来源同步和结算服务PID保持。
- 主库一致备份采用受控DELETE-journal只读快照，SHARED锁实际5.247秒；实验库使用在线SQLite备份。副本迁移两次通过，旧定义、结果及游标保持。
- 发布前两次脚本环境错误均在生产迁移和代码切换前恢复旧服务；修复外置脚本后成功。三次API短停伴随执行器连接拒绝与systemd自动重启，最终已恢复，无持续错误；未对执行器执行手动控制。

## 发布收据与备份

正式证据目录：`/var/backups/pc28touzhu/releases/rule-lab-auto-trigger-link-20261201-snapshot/`。

| 文件 | 实际结果 |
| --- | --- |
| `receipt.json` | `deployed_verified`，绑定上述40位提交，记录每次失败与最终服务状态 |
| `business-before.db` | 2,164,285,440 bytes，完整一致备份，quick_check=ok |
| `lab-before.db` | 58,507,264 bytes，在线一致备份0.513秒，quick_check=ok |
| `migration-before.json` / `migration-after.json` | 主库副本两次最小迁移，原业务定义、实验定义/结果/游标保持 |
| `immediate-before.json` / `after-migration.json` | 正式切换前后配置及schema保持核对 |
| `online-verification.json` | 10个真实HTTP读取/预览请求通过，0业务变更请求 |
| `online-browser.json` | 桌面/手机4条真实预览路径通过，64请求、0变更、0JS或console错误 |
| `executor-observation.json` | 脱敏时间/错误分类与当前执行器健康，不保存日志原文或凭证 |

备份目录权限0700、数据库与证据0600，位于实验目录及其1GiB预算之外。没有恢复旧数据库覆盖新结算，也没有执行VACUUM或历史回填。

## 备份与迁移事实

主业务库使用DELETE journal且有持续写入。最初按1024页在线backup及随后目标OFF/synchronous OFF、32768页的优化在线backup各遇写入重扫，达到180秒deadline后中止并清理partial；没有停止服务或产出不完整备份。这两次失败的收据分别保存在同目录前缀的 `-20261201` 与 `-20261201-fast` 目录。

root授权受控fallback后，先以既有离线2.13GB副本测得cp8.639秒，再对生产主库确认DELETE模式，执行BEGIN与真实SELECT取得SHARED读锁，在10秒硬预算内 `cp --reflink=auto` 复制主文件。实际复制5.246秒、锁持有5.247秒，finally立即回滚/关闭只读连接；fsync与quick_check在锁外完成，总8.936秒。未改变源库pragma或持有无限读锁。该方式只适用于已确认的rollback journal，不用于WAL实验库。

迁移调用精确提交内 `DatabaseRepository._ensure_auto_trigger_lab_origins(conn)` 的纯DDL，仅增加出处表、唯一约束和3个索引，不调用完整旧 `initialize_database()` 迁移路径。副本先执行两次并验证旧表定义及内容；生产迁移按www身份执行，实验库无迁移。

## 正式切换与异常处理

外置脚本 `/tmp/pc28-rule-link-release/release.py` 在启动时检查生产与开发树clean、精确HEAD和fast-forward关系，核对准备期间没有定义变更。仅控制 `pc28touzhu-platform.service` 与 `pc28touzhu-auto-trigger.service`，不改变已有规则/方案状态或后台计划。

1. 04:11:40第一次尝试在迁移前因PATH不包含runuser失败；已恢复原平台与自动触发服务，代码仍为基线，出处表尚未创建。
2. 04:12:28第二次尝试使用runuser绝对路径，但www无法读取0700隔离工作树，解释器回退导入旧安装模块而找不到新增方法；仍在迁移前失败并恢复服务。
3. 外置脚本改为root从精确源码AST提取唯一纯DDL方法，通过无凭证的 `-c` 参数以www运行；临时www数据库两次迁移验证通过。没有把整个私有工作树开放给www。git fast-forward及代码回退子进程单独umask022，备份/报告仍077；发布后逐一确认产品src文件www可读。
4. 04:14:55第三次开始，最小迁移、代码快进、服务恢复、健康与只读API核对均通过，04:15:01收据标记deployed_verified。原业务/实验定义保持检查在平台重新开放前完成，避免把用户正常并发修改误判为迁移破坏。

平台PID3249372、自动触发PID3249367，均active/running、NRestarts=0。来源同步PID2753047、实验worker PID2987598、结算PID2753051保持。没有push远端或修改unit、依赖、环境配置。

执行器原NRestarts=43，期间升至46。脱敏日志显示04:11:40、04:12:30、04:14:57三次Connection refused与平台短停同时间，随后systemd自动恢复；工具没有显式重启执行器。最终PID3249386，自04:14:59至04:16:30观察无进一步重启/其他错误，active/running。这是短暂停API带来的恢复行为，不应描述为执行器完全未受影响；本次未扩展修改执行器容错逻辑。

## 线上真实验证

`verify_readonly.py` 的会话cookie在进程内读取本机配置并生成，只请求loopback平台，不打印/保存cookie，不跟随外部重定向。实际核对：

- `/api/health` 200、未登录预览401；实验页、自动规则页、新JS资产200。
- 批次72、实验1782、预测器15的预览及关联查询200，识别1个同源接入和1个现有跟单。
- 新建均注和existing过关条件采纳预览均能读取；规则列表及出处详情200。
- 前后业务及实验定义hash一致，出处数量保持0，0变更请求。统计是单次实际采样，不作为API P99承诺；旧完整规则列表本次约1.99秒。

`verify_browser.cjs` 使用实际Chromium，1440×1000和390×844两种视口，从真实批次72“预测连错≥7期”版本进入：选择实际投递目标，预览普通均注新建，再切换已有同源过关方案，仅预览不确认/保存。检查两条预览的真实API返回、实际策略和差异文案，Escape关闭后焦点回到批次选择。

- 64个实际请求；网络仅允许本机平台GET以及明确只读preview/links POST。
- 0被拦截请求、0pageerror、0console error、0变更请求；cookie仅内存、未写认证状态或trace。
- 页面与抽屉在两种视口均无横向溢出，触控关闭按钮高度≥44。
- 业务/实验定义hash保持，origin_count从0到0；没有创建“演示规则”。
- 六张截图：`online-form-1440.png`、`online-new-preview-1440.png`、`online-existing-preview-1440.png`、`online-form-390.png`、`online-new-preview-390.png`、`online-existing-preview-390.png`，均位于正式证据目录。

以上线上验证不替代隔离临时数据库的真实创建/幂等/权限/回滚测试；该类写入测试及完整回归证据见qa-report、backend-evidence和frontend-evidence。

## 可复跑工具与回退边界

- `/tmp/pc28-rule-link-release/release.py`：inspect/snapshot/prepare/deploy/rollback；正式发布与回退要求root显式 `--execute` 和精确收据。
- `/tmp/pc28-rule-link-release/verify_readonly.py`：真实HTTP只读验收。
- `/tmp/pc28-rule-link-release/verify_browser.cjs`：真实桌面/手机只读预览、截图和前后指纹核对。

代码回退只允许生产处于精确发布HEAD且干净，不覆盖用户文件；两个数据库保持最新，新增兼容表保留。若用户已创建关联新规则，工具拒绝自动退回不支持新条件的旧引擎，需先审查兼容性。备份恢复需要单独审查，不能用旧备份覆盖发布后的真实交易。

**STATUS: DONE**

**REASON:** 精确提交已上线，副本迁移、旧配置保持、真实HTTP与桌面/手机只读预览均有实际通过证据；未创建或启用生产规则。
