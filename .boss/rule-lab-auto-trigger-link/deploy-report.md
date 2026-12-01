# 发布准备：实验创建自动触发规则

## 摘要

- **状态：prepared，尚未部署。** 本阶段只读检查生产服务与数据库，编写外置发布/验收脚本，并在临时数据库验证脚本；没有停止服务、迁移生产库或创建规则。
- 沿用现有 systemd/Python WSGI，平台监听 `35100`；本机 `/api/health` 实测200。功能上线地址沿用 `https://tg.dca.de5.net/rule-lab` 和 `/auto-triggers`。
- 最小发布范围为平台API与自动触发worker；实验worker、来源同步、结算及执行器保持运行。最终发布前仍需核对实际代码差异、QA和root验收。
- 生产主库约2.16GB，DELETE journal；实验库约58MB，WAL/schema10。采用分块在线SQLite一致备份，副本先执行两次最小加表迁移；不对实验库迁移或重算。
- 外置脚本位于 `/tmp/pc28-rule-link-release/`，发布和回退都需要root显式传入 `--execute`；当前尚未执行这两个入口。

## 已观测环境

2026-12-01 03:32 UTC只读快照：生产main为 `f7073c5dd2a640a6d04f28370528d79cc6a399fd`，git工作树干净；磁盘可用约92GiB。解释器入口为项目 `.venv/bin/python`（底层Python3.12），服务运行用户 `www`，工作目录 `/www/wwwroot/pc28touzhu`。

| 服务 | 实际入口 | 本次处理 |
| --- | --- | --- |
| platform | `deploy/systemd/pc28-python.sh -m pc28touzhu.main` | 最终发布重载API及静态页面 |
| auto-trigger | `deploy/systemd/pc28-python.sh platform_auto_trigger.py` | 最终发布重载always及新规则条件支持 |
| source-sync | `platform_source_sync.py` | 不重启；没有本次条件评估模块依赖 |
| rule-lab | `-B -u -m pc28touzhu.rule_lab_worker` | 不重启；回测执行及数据结构不变 |
| settlement / executor | 既有服务入口 | 不重启；运行中的任务继续处理 |

只读快照记录21个信号来源、20个跟单方案、13条自动规则、13条路由、4个投递目标；实验库60个批次、2158个版本、37个续算系列。新增出处表当前尚不存在。

所有观测服务当时均active。执行器已有 `NRestarts=43`，发布工具只记录前后自然变化，不将其既有重启归因于本功能，也不操作执行器服务。该项不是本次发布健康检查通过的替代证据。

## 发布工具与行为

### `/tmp/pc28-rule-link-release/release.py`

- `inspect`：输出代码HEAD、clean状态、数据库大小、空闲空间和服务状态，不读取/输出凭证。
- `snapshot --output PATH`：只读记录业务配置、实验定义、续算配置的逐对象SHA256，以及实验进度/结果hash。大体积信号和历史事件表不扫描；原始凭证、URL、模板内容不落报告。
- `prepare --head COMMIT --run-dir DIR`：要求开发树干净且HEAD等于40位审核提交，生产HEAD是其祖先且干净；在新建0700目录保存主库和实验库一致备份，在主库副本两次调用最小迁移并核对旧定义/表结构。源码和生产数据都不修改。备份按1024页分块复制，busy等待0.05秒、复制最长180秒，未完成则删除partial并停止；无长时间固定读事务。
- `deploy --head COMMIT --run-dir DIR --execute`：只接受已prepare的精确提交，复核代码与配置未漂移，拒绝依赖/环境/unit等越界文件变更。短暂停平台及自动触发，按www用户调用最小迁移，代码fast-forward，启动两服务，检查健康及只读API。原配置保持检查在平台重新开放前完成，避免把用户正常的新操作误判为迁移破坏。
- `rollback --run-dir DIR --execute`：仅允许生产仍处于精确发布HEAD且干净时回退代码；保留当前两个数据库和新增兼容表。若发布后已有新功能关联对象，则拒绝自动退回不支持新条件的旧引擎，要求root先审查兼容性；不擅自停用新规则或覆盖成交数据。

迁移入口是后端提供的 `DatabaseRepository._ensure_auto_trigger_lab_origins(conn)`。它只创建出处空表、3个索引及唯一约束，不调用完整 `initialize_database()`、不回填旧记录。所有失败路径均尝试恢复原有两个服务，不以恢复旧数据库处理代码问题。

执行前提：W1/W2/W3门禁完成，root完成最终代码和迁移审查并给出执行指令。当前只准备工具，不代替root作发布决定。建议正式 `run-dir` 使用 `/var/backups/pc28touzhu/releases/` 下的新目录，保留备份；不要将备份放进有1GiB预算的实验目录。

### `/tmp/pc28-rule-link-release/verify_readonly.py`

发布后执行 `python3 /tmp/pc28-rule-link-release/verify_readonly.py --output RELEASE_DIR/online-verification.json`：

- 在进程内读取已有会话密钥生成临时管理员cookie，只请求本机平台、不写cookie文件、不输出cookie、不跟随重定向。
- 检查健康、匿名访问拒绝、实验与规则页面、新JS资产、规则列表和出处详情。
- 选择真实批次72的具体实验，POST只读预览与关联查询；存在同源过关方案时再预览“仅采用条件”的绑定。不调用create、status、run-once、来源启用、订阅启用或任何发送接口。
- 保存请求状态/耗时和对象数量摘要。请求前后核对配置hash与出处数量；如果期间有其他操作造成变化，报告并要求核查，不宣称必然由该只读请求造成。
- 桌面/手机截图及交互由Frontend/root另行验收；此脚本不把HTTP成功冒充浏览器验收。

### `/tmp/pc28-rule-link-release/verify_browser.cjs`

已准备发布后只读真实Chromium验收：`node /tmp/pc28-rule-link-release/verify_browser.cjs --output-dir RELEASE_DIR --execute`。使用真实批次72的预测连错≥7期版本，分别在1440×1000与390×844中打开创建抽屉、选择实际投递目标、预览新建均注及现有同源过关，并截图；不勾差异确认、不点击保存。通过Escape关闭核对焦点、移动无横向溢出、零JS/console错误。cookie仅经Python子进程匿名管道传入Node内存，禁保存认证状态与跟踪文件。网络仅允许本机平台GET及两个明确只读POST（preview/links），其他方法/地址全部阻止并记为失败。验收前后比较业务/实验定义hash和出处数量，截图/摘要不包含cookie。当前仅执行syntax与help检查，尚未请求生产新UI。

## 已执行验证

| 命令/动作 | exit | 结果 |
| --- | --- | --- |
| `python3 -m py_compile /tmp/pc28-rule-link-release/release.py /tmp/pc28-rule-link-release/verify_readonly.py` | 0 | 两个脚本语法通过 |
| `python3 /tmp/pc28-rule-link-release/release.py --help` | 0 | 命令入口可用，未执行变更 |
| `python3 /tmp/pc28-rule-link-release/release.py inspect` | 0 | 实际环境及服务读取成功 |
| `python3 /tmp/pc28-rule-link-release/release.py snapshot --output /tmp/pc28-rule-link-release/preparation-baseline.json` | 0 | 生产只读指纹快照成功 |
| 临时SQLite副本备份→调用最小迁移两次→核对旧行及源库 | 0 | 旧行保持、来源库未变化、出处表为空、3个索引存在 |
| 本机现有 `/api/health` GET | 0 | HTTP200，`status=ok` |
| `node --check /tmp/pc28-rule-link-release/verify_browser.cjs` 及 `--help` | 0 | 浏览器只读验收脚本语法/入口通过，未启动浏览器 |

正式生产备份、生产副本全库迁移演练、服务切换、新API线上验证均**尚未执行**。没有新安装依赖、变更环境、添加监控计划或通知他人。

## 回退边界与观察

发布失败首先恢复代码及服务，数据库保持最新；备份只用于经过单独审查的数据恢复，不能覆盖发布期间的新结算。旧实验定义和续算不受本次表结构影响。发布后观察现有systemd状态、API健康和错误日志即可，不新建告警任务，不发送测试消息或投注。

**STATUS: DONE**

**REASON:** 发布准备任务已完成，脚本及只读环境证据可审查；实际发布等待QA和root执行指令，未声称上线。
