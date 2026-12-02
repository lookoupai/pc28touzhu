# pc28touzhu

PC28 投注信号平台与 Telegram 执行器。

当前仓库已经不是“骨架”，而是一个可运行的最小闭环实现，覆盖：

- 平台侧来源、原始数据、标准信号、订阅、派发任务
- 用户侧登录会话与基础管理页面
- Telegram 执行器拉取任务、发送、回执、心跳
- 执行异常告警与 Telegram Bot 通知
- Telegram Bot 绑定、手动方案/自动触发分类收益查询、日报与月度排行榜推送
- `systemd` 部署脚本与基础单元测试

## 当前能力

- **双组 / 杀组**：支持两笔或三笔组合下注，整组发送、逐注结算、整组倍投与风控；旧方案不会自动加入新玩法。配置、金额口径和来源兼容见 [双组与杀组](docs/GROUP_PLAYS.md)。

- **平台 API**：WSGI 应用，入口为 `src/pc28touzhu/main.py`
- **Web 页面**：
  - 工作台（合并原首页和总控台）：`/`
  - 执行记录：`/records`
  - 异常提醒：`/alerts`
  - 跟单方案：`/autobet/subscriptions`，自动触发：`/auto-triggers`
  - 资源配置：`/autobet/sources`、`/autobet/accounts`、`/autobet/targets`、`/autobet/templates`
  - 收益 Bot 绑定：`/autobet/bot`
  - 原 `/autobet` 兼容跳转到工作台，旧区块链接映射到对应页面
  - 管理控制台：`/admin`
- **执行链路**：`signal -> subscription -> delivery_target -> execution_job -> executor report`
- **执行器模型**：支持多用户、多 Telegram 账号、多投递目标
- **运行模式**：
  - 本地最小验证：`./pc28 api`、`./pc28 fake`、`./pc28 seed`
  - 真实 Telegram 执行：`./pc28 executor executor-001`
  - 来源自动同步：`./pc28 source-sync`
  - PC28 自动结算：`./pc28 settlement`
  - 收益查询 Bot：`./pc28 bot`
  - 日报与月报排行榜推送：`./pc28 report`
  - `systemd` 托管：`./pc28 up executor-001`

## 按预测表现或连续开奖结果触发

自动触发规则的开始条件及同时达成条件区支持以下四种连续条件，均可选择大小、单双、组合、双组或杀组：

| 条件 | 方向选择 | 统计含义 |
| --- | --- | --- |
| 当前连中 | 不限或指定预测方向 | 来源连续预测正确 |
| 当前连挂 | 不限或指定预测方向 | 来源连续预测错误 |
| 连续开出 | 必须指定开奖结果 | 实际连续开出该结果 |
| 连续不出 | 必须指定开奖结果 | 实际连续没有开出该结果 |

“不限方向”的连中／连挂允许预测大、小交替，只要求连续预测正确／错误；指定“大”则要求连续几期都预测大且都正确／错误，中间预测小或对错状态改变就中断，不跳过其他方向。旧连挂规则未指定方向时仍按不限处理。整体连中／连挂来自来源表现接口；指定方向结合本地已同步的逐期预测记录，按来源最新已结算期向前统计，同期冲突或缺期不拼接，记录不足时只使用已证实的下界，不据此判断小于／小于等于。

连续开出／连续不出的期数范围为 1–100。例如“大双连续开出 ≥ 2 期”要求最新连续两期都开出大双；“大双连续不出 ≥ 3 期”允许小单、大单、小双交替出现，只要三期都没有大双即可，开出大双则归零。大小、单双的“不出”等价于对面连续开出，组合的“不出”允许其余三种结果交替。这两类条件与预测命中率、退本和过关结构无关。

配合过关玩法时，在跟单方案中选择固定结构；规则的“触发后玩法”选“保持原玩法”，路由的“投注”选“继承跟单方案”。方案处于待命触发或满足原有重开条件后，规则才会启动，仍受冷却、收工及风控限制。条件满足后等待尚可投注的新信号，同期开奖不重复启动。纯开奖条件不要求来源提供预测表现接口；与预测条件组合时，二者必须来自同一期。开奖缺期不拼接计数，历史截断时只按已证实的连续期数下界判断。触发记录展示指定方向、实际连续次数，以及是否为“至少”该期数。

## 目录结构

```text
src/pc28touzhu/     核心代码：API、配置、领域模型、服务、执行器、前端静态页
deploy/systemd/     systemd unit 与统一运维脚本
docs/               架构、领域模型、接口契约、产品方案
tests/              unittest 测试
data/               本地运行数据目录（不要提交 session）
pc28                统一命令入口
fake_executor.py    模拟执行器
telegram_executor.py 真实 Telegram 执行器
platform_alert_notifier.py 告警通知 worker
src/pc28touzhu/pc28_auto_settlement_worker.py PC28 自动结算 worker
telegram_profit_bot.py Telegram 收益查询 Bot worker
telegram_daily_reporter.py Telegram 日报推送 worker
seed_demo.py        演示数据注入脚本
```

## 环境要求

- Python `>=3.8`
- Linux + `systemd`（若使用托管部署）
- 可选依赖：`Telethon`（若使用真实 Telegram 执行器）

## 快速开始

### 1）安装依赖

```bash
python3 -m venv ".venv"
source ".venv/bin/activate"
pip install -U pip
pip install -e .
```

如果要运行真实 Telegram 执行器：

```bash
pip install -e ".[telegram]"
```

### 2）准备配置

```bash
cp ".env.example" ".env"
```

默认会从项目根目录 `.env` 读取配置，读取逻辑在 `src/pc28touzhu/config.py`。
对于 Telegram 告警、收益查询 Bot、日报推送，`.env` 现在只作为默认值；上线后更推荐在后台控制台 `/admin/telegram` 里维护，保存后对应 worker 会在下一轮自动热更新，无需重启。

最小必填项通常是：

```env
DATABASE_PATH=pc28touzhu.db
EXECUTOR_API_TOKEN=change-me
SESSION_SECRET=replace-me
```

如果要运行真实 Telegram 执行器，还需要：

```env
TELEGRAM_API_ID=123456
TELEGRAM_API_HASH=your_api_hash
TELEGRAM_SESSION=telegram-session
TELEGRAM_PHONE=+8613800000000
```

如果要运行收益查询 Bot 和日报推送，还需要：

```env
TG_BOT_ENABLED=true
TG_BOT_TOKEN=your_bot_token
TG_BOT_POLL_INTERVAL_SECONDS=30
TG_BOT_BIND_TOKEN_TTL_SECONDS=600

TG_REPORT_ENABLED=true
TG_REPORT_TARGET_CHAT_ID=-1001234567890
TG_REPORT_SEND_HOUR=9
TG_REPORT_SEND_MINUTE=0
TG_REPORT_TOP_N=10
TG_REPORT_TIMEZONE=Asia/Shanghai
```

收益查询 Bot 的统计口径分为两类：手动启动的跟单方案，以及自动触发规则。常用查询命令如下：

```text
/profit                         手动方案今日汇总，无数据时查昨日
/profit 昨天                    手动方案指定日期汇总
/profit 本月                    手动方案本月汇总（也支持“这个月”）
/profit 上个月                  手动方案上月汇总
/profit auto 上个月             自动触发上月汇总
/plan 上个月                   手动方案按方案汇总
/plan 方案名 2026-08            指定手动方案月度汇总
/plan PC28方案单双共识 上个月    单独查询该方案上月的手动投注盈亏
/plan #订阅ID 2026-08           用订阅 ID 精确查询，适用于同名方案
/rule                           自动触发规则昨日列表
/rule 规则名 2026-08             指定规则月度汇总
/rule 单双共识定时跟单 这个月    单独查询该规则本月的自动投注盈亏
/rule #规则ID 2026-08            用规则 ID 精确查询，适用于同名规则
/auto 2026-08                  自动触发月度总览
```

频道榜单包含用户的手动方案与自动触发总盈亏，并列出两类汇总；私聊查询按方案或规则分开。统计统一按北京时间的结算日期归属，跨日、跨月轮次不会全部计入开轮日。

报表使用独立的 `profit_report_daily_stats` 日汇总，按用户、订阅、规则和结算日归并金额与笔数，月报由日汇总计算。结算写入与报表更新处于同一数据库事务；首次升级启动时，只回填一次仍然存在的已结算明细，重复启动不会重复入账。旧版 worker 在升级期间写入的结算也由数据库触发器同步。

当前自动清理策略并非统一保留两个月：

| 数据 | 保留周期 |
| --- | --- |
| 跳过的自动触发事件 | 7 天 |
| 触发成功、失败事件 | 180 天 |
| 自动触发规则运行记录 | 90 天 |
| 自动触发规则风控日统计 | 365 天 |
| 报表日汇总 | 长期保留，不随上述清理删除 |
| 信号及原始采集正文 | 完整保留最近 90 天；超期且业务已结束的正文由独立每日任务归档后清空 |
| 信号记录、关联字段、正文压缩归档 | 长期保留 |

正文维护每天北京时间 04:30 执行，安装、恢复及日志查看见 [正文归档维护说明](scripts/maintenance/README.md)。任务采用独立批次归档、完整性校验和短事务，自动排除未完成业务；日常不执行 `VACUUM`。这项策略减缓体积增长，不保证数据库或备份目录大小固定。

逐笔结算明细目前没有统一的 60 天自动清理策略。即使之后清理明细，已入账的报表日汇总也会保留；长期统计不需要永久保留每笔投注明细。

删除方案或规则会保留其已结算盈亏、原 ID 和删除时的名称，查询结果标注“已删除”，历史金额继续计入用户总盈亏与排行榜。重建同名配置会获得新 ID，查询遇到同名时会列出候选 ID；私聊始终限定在 Telegram 当前绑定用户的数据内。删除前需要先归档；方案有待执行或待结算投注、规则有运行中的轮次或待结算投注时，会要求先停止并完成结算。

升级前已经删除且没有备份的结算明细无法恢复；旧风控日统计可能混合手动与自动，或按开轮日记账，因此不会用它们冒充缺失的结算历史。

日报在设定时间发送前一天的盈利/亏损榜，各取前 10 名（可通过 `TG_REPORT_TOP_N` 调整）；每月 1 日同一时间额外发送上月月度榜。日报和月报分别幂等，重启 worker 不会重复发送。

## 常用命令

统一入口是仓库根目录脚本 `./pc28`：

```bash
./pc28 help
./pc28 api
./pc28 seed
./pc28 fake
./pc28 executor executor-001
./pc28 alert
./pc28 source-sync
./pc28 settlement
./pc28 bot
./pc28 report
./pc28 test
```

`systemd` 运维命令：

```bash
./pc28 up executor-001
./pc28 restart executor-001
./pc28 down executor-001
./pc28 status executor-001
./pc28 logs executor-001
./pc28 sync
```

说明：

- 不传 `executor_id` 时，默认管理 `platform + source-sync + auto-trigger + auto-settlement + alert + telegram-bot + telegram-report + rule-lab` 八个服务
- 传入 `executor_id` 时，会额外管理对应执行器实例
- `./pc28 executor executor-001` 会以常驻模式运行真实执行器

## 本地验证流程

### 平台 API

```bash
./pc28 api
```

默认监听：

- `http://127.0.0.1:35100`

可访问页面：

- `GET /`
- `GET /records`
- `GET /alerts`
- `GET /autobet/subscriptions`
- `GET /auto-triggers`
- `GET /autobet/sources`、`GET /autobet/accounts`、`GET /autobet/targets`、`GET /autobet/templates`
- `GET /autobet/bot`
- `GET /autobet`（兼容重定向）
- `GET /admin`

### 注入演示任务

```bash
./pc28 seed
```

该脚本会根据 `.env` 中的演示配置写入一条可执行任务，用于验证“平台派发 -> 执行器回报”闭环。

### 运行模拟执行器

```bash
./pc28 fake
```

模拟执行器不会连接 Telegram，只会拉取任务、打印内容并回报 `delivered`。

### 运行真实 Telegram 执行器

```bash
./pc28 executor executor-001
```

真实执行器入口是 `telegram_executor.py`，当前基于 `Telethon`。

支持两种会话模式：

- **首次手机号登录**：配置 `TELEGRAM_PHONE`，首次运行时登录并写入 `TELEGRAM_SESSION`
- **直接复用 session**：`TELEGRAM_SESSION` 指向已有可用 Telethon session

注意：

- `TELEGRAM_SESSION` 必须按账号隔离
- 不支持直接使用 Telegram Desktop 的 `tdata`
- `*.session` 文件不应提交到 Git

## 核心业务模型

当前主链路围绕以下实体组织：

- `users`：平台用户
- `sources`：来源配置
- `raw_items`：抓取到的原始载荷
- `signals`：标准化投注信号
- `subscriptions`：订阅规则
- `telegram_accounts`：用户 Telegram 账号
- `delivery_targets`：投递目标，必须绑定到某个 Telegram 账号
- `execution_jobs`：最终待执行任务
- `executor_instances`：执行器心跳与运行状态
- `platform_alerts`：平台告警与通知记录

这意味着当前系统已经切到“多用户 + 多账号 + 多目标”的执行模型，不再是单账号、单群的简单发消息脚本。

托管账号删除采用“归档后删除”策略：没有启用中群组和待执行任务即可删除；有历史执行记录时保留账号墓碑和历史显示，清除手机号、Session 等凭据，并解除停用/归档群组的账号绑定。

用户端与后台共用导航、页面框架与账户弹窗，由服务端注入统一模板。页面地址、名称和菜单分组集中在 `api/ui_navigation.py`，配置页正文分别位于 `ui/workspace_*.html`，详见 [导航与工作台](docs/navigation-workbench.md)。

`auth-panel.js`、`account-menu.js`、`auth-guard.js`、`ui-text.js` 这类共享资源也统一按文件更新时间附带版本参数，避免浏览器继续命中旧缓存。

## API 概览

### 认证接口

- `POST /api/auth/register`
- `POST /api/auth/login`
- `POST /api/auth/logout`
- `GET /api/auth/me`
- `POST /api/auth/change-password`

### 平台接口

按资源分组的主要前缀：

- `/api/platform/users`
- `/api/platform/sources`
- `/api/platform/raw-items`
- `/api/platform/signals`
- `/api/platform/subscriptions`
- `/api/platform/telegram-accounts`
- `/api/platform/delivery-targets`
- `/api/platform/message-templates`
- `/api/platform/execution-jobs`
- `/api/platform/execution-failures`
- `/api/platform/alerts`

普通平台接口默认只允许当前登录用户访问自己的资源；跨用户查询和平台运维能力已收口到管理员接口。

### 管理员接口

- `/api/platform/admin/support`
- `/api/platform/admin/telegram-settings`
- `/api/platform/admin/executors`
- `/api/platform/admin/alerts`

### 执行器接口

- `GET /api/executor/jobs/pull`
- `POST /api/executor/jobs/<job_id>/report`
- `POST /api/executor/heartbeat`

说明：

- 平台管理接口走登录会话
- 执行器接口走 `Bearer Token`

## 关键配置项

来自 `.env.example` 的常用配置分组如下。

### 平台

- `HOST`
- `PORT`
- `DATABASE_PATH`
- `EXECUTOR_API_TOKEN`
- `SESSION_SECRET`
- `EXECUTOR_STALE_AFTER_SECONDS`
- `EXECUTOR_OFFLINE_AFTER_SECONDS`
- `AUTO_RETRY_MAX_ATTEMPTS`
- `AUTO_RETRY_BASE_DELAY_SECONDS`
- `ALERT_FAILURE_STREAK_THRESHOLD`

### 执行器

- `PLATFORM_BASE_URL`
- `EXECUTOR_ID`
- `PULL_LIMIT`
- `ONCE`
- `TELEGRAM_API_ID`
- `TELEGRAM_API_HASH`
- `TELEGRAM_PHONE`
- `TELEGRAM_SESSION`

### 告警通知

- `ALERT_TELEGRAM_ENABLED`
- `ALERT_TELEGRAM_BOT_TOKEN`
- `ALERT_TELEGRAM_TARGET_CHAT_ID`
- `ALERT_NOTIFY_REPEAT_SECONDS`
- `ALERT_NOTIFIER_INTERVAL_SECONDS`
- `ALERT_NOTIFIER_ONCE`

### 演示数据

- `ISSUE_NO`
- `BET_TYPE`
- `BET_VALUE`
- `TARGET_KEY`
- `IDEMPOTENCY_KEY`
- `MESSAGE_TEXT`
- `STAKE_AMOUNT`

## 测试

运行全部单元测试：

```bash
./pc28 test
```

当前测试目录为 `tests/`，基于 `unittest discover`。

### 来源条件请求

`ai_trading_simulator_export` 来源会记录上游 `ETag`，后续带 `If-None-Match` 拉取。
收到 `304` 时跳过重复 JSON 和已解析信号的处理，日志中的 `not_modified` 表示本轮命中次数。
缓存按来源、URL、请求头和抓取配置隔离，有容量上限，最多 60 秒后主动做一次完整验证；
重启后从完整响应恢复。上游不支持 `ETag` 时沿用原有流程。

无信号的空结果也会重新向上游验证，同一期晚到的预测可在下一轮获得。尚未解析成功的
本地记录继续重试，封盘拦截补派和路由补派不受 `304` 影响。轮询间隔与信号去重规则保持原样。
先升级 AITradingSimulator 的条件请求支持，再重启来源同步 worker 即可启用。

## 部署

`systemd` 模板与说明见：

- `deploy/systemd/README.md`

统一运维脚本实际转发到：

- `deploy/systemd/pc28ctl.sh`

## 相关文档

- `PROJECT_BRIEF.md`
- `docs/ARCHITECTURE.md`
- `docs/DOMAIN_MODEL.md`
- `docs/API_CONTRACT.md`
- `docs/SIGNAL_PROTOCOL.md`
- `docs/AITRADINGSIMULATOR_INTEGRATION.md`
- `docs/PRODUCT_UX_REDESIGN.md`

## 安全说明

以下文件默认不应提交：

- `.env`
- `*.db`
- `*.session`
- `.ace-tool/`
- `venv/`

如果仓库用于公开托管，先确认本地 `data/` 目录下不存在任何敏感 session、账号或运行时数据。

## 手动与自动过关分别管理

过关方案仍设置投注结构、每轮起始金额、拆注比例、滚仓方式和目标关数。手动开始后的余额、关数、每日轮数、停止与重置只属于手动运行；不会解封或改变自动规则。

新建的过关投注将同一期、同一方案和投递群组的主注与辅助注合并为一条 Telegram 消息，主注在前、空格分隔，例如 `双70 大单30`。每笔仍按群组模板生成文案、独立记账和结算；两笔共用发送回执，失败时在原发送窗口内一起重试。普通投注和升级前已创建的分开发送任务保持原方式，历史任务不会重新发送。升级需初始化数据库，并统一更新派单及执行器 API 所在服务后生效。

自动规则的“过关轮次管理”独立设置：

- 每个方案每天最多启动 1–1000 轮；同一规则关联多个方案时各自计次，同一轮投递多个群只计一次。
- 过关成功或本轮资金耗尽后，分别选择“等待条件”“直接续开”“当天收工”。等待条件必须使用本轮完成期之后的新开奖证据，并遵守触发冷却；直接续开不重新等条件和触发冷却，仍受日次数、风控、规则启停和投注窗口限制。
- 每次自动新轮从方案的起始金额开始，本轮使用启动时的投注与结束配置快照。进行中修改方案不会改变已运行轮的投注结构、金额或关数。
- 规则卡片显示各方案的已用次数和各投递的过关状态。“恢复本方案待命”只作用于该规则和该方案，不立即派单、不清空已用次数或当日盈亏。次数已满需先明确提高上限；未结算、停用或风控仍触发时不能恢复。

启动次数按北京时间启动日归属。跨午夜未结束的一轮继续原进度，结算盈亏仍按原有结算日期统计。没有创建新投注任务的检查不耗次数；“仅开轮、不立即派发”则会认领一次额度，之后首个可投注信号属于同一轮。

升级前的规则显示“沿用原有结束设置”，其旧生命周期会冻结保存，不随之后修改手动方案而变化。普通保存不会解封旧收工；明确切换到规则控制后，可在额度和风控允许时恢复指定方案待命，其他受原整规则收工影响的方案仍保持停止。

存量周期按事件证据分离归属，历史下注与盈亏不改写。旧无路由自动轮继续在原账本完成整轮后，下一次新开轮再使用内部继承投递；其运行中禁止手动重置，避免破坏旧轮。归属证据冲突会保留原始快照并阻止相关运行，需核查后处理。

本功能需要所有访问仓储的服务统一升级。发布时先停止平台、同步、自动触发、结算、执行器及其他访问数据库的进程，备份 SQLite 数据库与对应代码版本，再执行新版本初始化和验证；不能让新旧进程混用。回滚应恢复配对的代码与数据库备份，不回退已产生新任务的数据库到旧代码继续运行。
