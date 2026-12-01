# 发布记录 — 比较区间与实验输入长期保留

## 摘要

- **已部署并完成线上验证。** 精确提交 `29d952e1e0766ede8c4df464a0d1374d967b7d8b`，2026-12-01 12:49:32～12:49:40 UTC完成发布与只读HTTP验收。
- 访问地址 `https://tg.dca.de5.net/rule-lab`。平台与实验worker均active/running，HTTP健康200；真实桌面及390px手机浏览器验证通过。
- 停写窗口内30张旧表、482,503行全部旧列指纹保持一致，schema版本仍10；默认长期保留关闭、1024 MiB预算，新增准备/采集表为空且未写storage_policy。
- 只读HTTP共9请求（其中1次只读预览），真实浏览器30请求、0变更请求、0JS错误；未创建生产比较、未修改任何续算计划或真实投注设置。
- 平台短停期间执行器观察到3次连接拒绝后的systemd自动重启；未手动操作执行器，最终active且12:51:20 UTC心跳online。来源同步、自动触发和结算服务PID保持。

## 已完成的预发布

工具位于 `/tmp/pc28-history-release/`，证据与一致备份位于：

`/var/backups/pc28touzhu/releases/rule-lab-history-retention-preflight-20261201T1230Z/`

| 验证 | 实际结果 |
| --- | --- |
| 生产代码基线 | `370bd3b7c78c9bb3e0924a2180dd8daff853aa96`，正式源码无修改；仅本功能设计文档未跟踪 |
| 服务状态 | 平台及实验worker均active/running |
| 实验库在线备份 | 60,186,624字节；0.580秒；SQLite `quick_check=ok` |
| 旧数据指纹 | 30张旧表、481,288行；逐表全部旧列计数、SHA-256加总及异或指纹 |
| 第一次副本加法迁移 | 0.159秒，通过 |
| 第二次副本加法迁移 | 0.037秒，通过，证明可重复执行 |
| 原数据保持 | 两次迁移后30张旧表全部旧列指纹及schema版本完全相同 |
| 新状态默认值 | `lab_history_jobs=0`、`lab_history_sources=0`、`storage_policy`不存在（默认关闭/原预算） |
| 发布工具测试 | 5通过、0失败、0跳过；退出码0 |

命令：

```text
python3 -B /tmp/pc28-history-release/test_release.py -v
python3 -B /tmp/pc28-history-release/release.py preflight --run-dir /var/backups/pc28touzhu/releases/rule-lab-history-retention-preflight-20261201T1230Z
```

副本迁移只提取两个新模块的 `init_schema` 纯DDL函数，不调用业务主库初始化、历史采集或实验运行函数。备份及副本均位于实验预算目录之外，目录0700、文件0600。没有复制上游数据库或业务主库，也没有替换正在运行的SQLite文件inode。

## 精确提交发布过程（已执行）

1. 接收QA通过的精确提交，校验开发树与生产树均干净、生产仍为预期基线。编排代理将原未跟踪设计文档安全移至 `/tmp/pc28-history-release/original-design-docs`。
2. `prepare --head 29d952e1e0766ede8c4df464a0d1374d967b7d8b` 对最终提交的两个schema函数执行两次副本迁移，旧列指纹一致，默认状态保持；记录精确源码哈希。
3. 收到编排代理GO后执行 `deploy --execute`。仅停止 `pc28touzhu-rule-lab.service` 与 `pc28touzhu-platform.service`。
4. 停写窗口再次记录全部旧列指纹，制作 `lab-cutover-before.db`（60,289,024字节，0.365秒，quick_check=ok）。以www身份对原实验库执行加法DDL；30张旧表、482,503行旧内容保持。
5. 生产代码fast-forward到精确提交，采用umask022并逐一核对产品文件www可读；启动两个服务，检查HTTP健康与服务状态。
6. 执行只读HTTP验收：未登录storage拒绝、管理员页面/资产、默认保留与预算、批次17的已完成区间、只读比较预览。不得创建比较、打开长期保留或修改计划作为线上验收。
7. 实际平台与实验worker于12:49:37 UTC进入active；执行器在12:49:32～39 UTC观察到3次连接拒绝/自动重启，之后恢复online心跳。没有手动重启其他服务。

## 线上证据

所有证据位于上述独立发布目录：

| 证据文件 | 实际结果 |
| --- | --- |
| `receipt.json` | `deployed_verified`，绑定精确40位提交与开始/结束时间 |
| `immediate-before.json` / `after-migration.json` | 全部旧表旧列指纹完全相等 |
| `online-verification.json` | 9次HTTP请求全部符合预期；未登录storage为401，管理员读取/预览为200；默认日期2026-10-01～2026-11-30，2候选/2版本，准备状态required |
| `online-browser.json` | 1440×1000、390×844两视口；30次GET、0变更、0JS错误，日期与默认保留/预算正确，键盘聚焦和无横向溢出验证通过 |
| `online-comparison-desktop.png` / `online-storage-desktop.png` / `online-storage-mobile.png` | 线上真实截图，手机截图已人工检查；不包含凭据 |
| `executor-observation.json` | 执行器最新心跳online，3次自然自动重启，手动重启标记false |

发布命令（两条退出码均0）：

```text
python3 -B /tmp/pc28-history-release/release.py prepare --run-dir /var/backups/pc28touzhu/releases/rule-lab-history-retention-preflight-20261201T1230Z --head 29d952e1e0766ede8c4df464a0d1374d967b7d8b
python3 -B /tmp/pc28-history-release/release.py deploy --run-dir /var/backups/pc28touzhu/releases/rule-lab-history-retention-preflight-20261201T1230Z --head 29d952e1e0766ede8c4df464a0d1374d967b7d8b --execute
```

没有执行数据恢复、VACUUM或主库迁移；数据库主文件未替换，原WAL/SHM机制保持。发布完成时当前新表行数均0，长期保留仍由用户以后显式开启。

## 恢复边界

发布失败时先停止两个受控服务；仅当生产代码仍是精确提交、工作树干净且没有新准备任务/长期采集来源/已保存政策时，允许代码回退到基线。保留当前数据库与新增兼容表，绝不用旧备份覆盖新成绩。

若功能已产生新对象或管理员已保存长期政策，旧worker可能清掉新功能依赖数据，自动代码回退必须拒绝；应保留新兼容代码并修复，或另行评审恢复方案。数据库备份只作为事故恢复材料，不由发布工具自动还原。

## 监控

继续使用现有服务健康、worker状态、存储面板及journal限速。新功能空间不足时应在页面/worker状态显示暂停；默认不开新采集、不添加外部消息或定时告警。

**STATUS: DONE**
**REASON:** 精确提交已上线；数据库保持、默认设置、真实HTTP与桌面/手机只读验收均通过，受影响执行器已恢复。
