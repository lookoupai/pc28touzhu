# pc28touzhu

PC28 投注信号平台与 Telegram 执行器。平台接入预测来源，按跟单方案或自动触发规则派发任务，跟踪发送回执、结算和异常告警。用户可通过收益 Bot 分别查询手动方案和自动规则的盈亏，管理员可配置日报和月度排行榜的推送目标。

管理员可在规则实验室做历史回测、前向模拟和方案对比，再从选中的实验创建自动触发规则。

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
  - [策略直播](docs/STRATEGY_LIVE.md)：`/live`，可选独立进程 `./pc28 live`
  - 原 `/autobet` 兼容跳转到工作台，旧区块链接映射到对应页面
  - 规则实验室（管理员）位于 `/rule-lab`
  - 管理控制台从 `/admin` 进入值班总览，另有来源接入、信号、执行、告警、Telegram 配置和支持查询页
- **执行链路**：`signal -> subscription -> delivery_target -> execution_job -> executor report`
- **执行器模型**：支持多用户、多 Telegram 账号、多投递目标
- **运行模式**：
  - 本地验证可用 `./pc28 api` 启动平台、`./pc28 seed` 写入演示任务、`./pc28 fake` 查看模拟执行器的拉取结果
  - 真实 Telegram 执行：`./pc28 executor executor-001`
  - 来源自动同步：`./pc28 source-sync`
  - 自动触发调度使用 `./pc28 auto-trigger`
  - PC28 自动结算：`./pc28 settlement`
  - 收益查询 Bot：`./pc28 bot`
  - 日报与月报排行榜推送：`./pc28 report`
  - `systemd` 托管：`./pc28 up executor-001`

## 规则实验室

管理员从「平台管理 → 规则实验室」进入。实验在独立的模拟库中记账，可以先保存草稿，也可以把历史回测加入运行队列。新建实验按开奖日统计盈亏，按决策日判断能否入场，按开轮日统计启动次数。

| 想验证什么 | 页面操作 |
| --- | --- |
| 自己配置的一套策略表现如何 | 选「新建实验」，可多选来源，按玩法选择条件、赔率和风控。开启资金模拟后可配置均注、有限倍投或单玩法过关。 |
| 同一来源上，亏损后加注与保持均注的结果差多少 | 选「来源倍投实验」，勾选大小、单双、组合或杀组。每种玩法都用「综合条件 v2」的全部条件和同一套选定赔率，生成两个均注基准和四个倍投方案。「方案对比」按相同层数配对，例如 2 倍 3 层对均注 3 层。四种玩法全选时共 24 个子批次、810 个独立版本。 |
| 哪些结果值得继续观察 | 在结果页查看月度收益、回撤和样本量，可导出 CSV。「研究工作区」提供来源排名、候选收藏、批量管理和数据质量检查。「模板库」可复用条件、风控和倍投对比设置。 |

要延长已完成批次或比较组的回测区间，可在「增量续算」检查历史输入后手动追加，也可以另行开启每日自动续算。对于不带历史命中率门槛的三来源单双多数票，维护脚本可导入平台实际留存的信号快照，接入同一共识配置的后续信号后可继续计算。[增量续算](docs/RULE_LAB.md#增量续算) · [共识来源的固定信号快照](docs/RULE_LAB.md#共识来源的固定信号快照)

在实验详情或候选收藏中选择「创建自动触发规则」，可复用兼容的跟单方案、新建方案，或仅采用实验条件。分段倍投可在预览中核对逐层注额、停段动作和每条路由的执行预算。保存后规则为「未启用」，在自动触发页可查看实验出处，再决定何时启用。[从实验创建自动触发规则](docs/RULE_LAB.md#从实验创建自动触发规则)

**配对执行对账**从尚无执行记录的实验和规则开始。当前支持大小或单双的实时均注实验，采用当前执行口径，触发条件为无条件、连中或连错。与按该实验完整生成的单方案、单目标新规则配对后，可逐期核对方向、金额和结算结果，区分业务差异与证据缺失，并导出 JSONL。采集默认关闭，规则的试跑截止时间单独设置。[配对执行对账](docs/EXECUTION_OBSERVATION.md)

## 跟单方案与自动触发

新建或复制跟单方案后，状态为「未启动」。选择「开始直接跟单」会从之后的新信号开始执行。选择自动触发时，先保存规则，再点「启用规则并让方案待命」。自动待命方案也可以点「手动开一轮」，这轮使用方案自己的群组、金额和风控，结束且在途投注结算后回到待命。[保存与启动流程](docs/EXPLICIT_START_WORKFLOW.md) · [手动开一轮](docs/DISPATCH_ISOLATION_UPGRADE.md#同一方案手动开一轮)

规则可按条件、定时时段或两者组合开轮。「条件 + 定时」只在所选星期和时段内判断是否开新轮，已启动的轮次可跨时段继续。[条件与定时组合](docs/CONDITION_SCHEDULE_TRIGGER.md)

### 按预测表现或连续开奖结果触发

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
platform_auto_trigger.py 自动触发调度 worker
src/pc28touzhu/pc28_auto_settlement_worker.py PC28 自动结算 worker
src/pc28touzhu/rule_lab_worker.py 规则实验室模拟与续算 worker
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

在新检出的项目根目录创建 `.env`。下面的配置使用单独的本机演示库。将两个占位符分别换成独立生成的随机值，平台和执行器共用同一个 `EXECUTOR_API_TOKEN`。

```env
HOST=127.0.0.1
DATABASE_PATH=data/pc28-demo.db
EXECUTOR_API_TOKEN=<执行器令牌>
SESSION_SECRET=<会话签名密钥>
```

平台默认从项目根目录读取 `.env`，进程环境中的同名变量优先。Telegram 告警、收益 Bot 和日报推送的默认值可在 `/admin/telegram` 更新，对应 worker 在下一轮读取新配置。

真实 Telegram 执行器还需要 API ID 和 API Hash。手机号和 Session 路径优先取任务绑定的托管账号，后两项用于配置执行器的默认账号。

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

频道榜单包含手动方案与自动规则的总盈亏，并分别列出两类汇总。私聊可以按方案或规则查询。统计按北京时间逐笔归属。采用执行口径 v2 的投注按实际开奖日记账，例如 11 月 30 日开奖、12 月 1 日才结算，盈亏仍计入 11 月。旧口径的投注按实际结算日记账。

报表使用独立的 `profit_report_daily_stats` 日汇总，按用户、订阅、规则和记账日归并金额与笔数，月报由日汇总计算。数据库在结算事务中同步更新报表，首次升级时一次性回填仍存在的已结算明细。旧版 worker 在升级期间写入的结算也由数据库触发器同步。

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
./pc28 auto-trigger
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
- 规则实验室由 `pc28touzhu-rule-lab.service` 运行。部署时核对平台 API 与模拟 worker 使用同一实验目录（`RULE_LAB_DATA_DIR`）和预测源库（`RULE_LAB_SOURCE_DB`）。[实验室部署配置](docs/RULE_LAB.md#部署配置)

## 本地验证流程

### 平台 API

```bash
./pc28 api
```

按上面的本机配置启动后，浏览器访问 `http://127.0.0.1:35100/` 打开工作台。`GET /api/health` 应返回 `{"status":"ok"}`。程序在未设置 `HOST` 和 `PORT` 时默认监听 `0.0.0.0:35100`。各页面的地址和权限见[当前能力](#当前能力)。

### 注入演示任务

```bash
./pc28 seed
```

在本机演示库首次运行时，脚本会创建演示用户、来源、投递群组和一条待执行任务。演示群组初始为停用，执行器只领取目标已启用且仍在发送时间内的任务。

### 运行模拟执行器

```bash
./pc28 fake
```

模拟执行器领取任务后在终端打印消息并回报 `delivered`。在空库按上述步骤只注入默认演示数据时，预期日志为 `pulled=0 delivered=0`。可在仓库根目录运行以下离线用例，验证领取一条任务、模拟发送和回报送达的流程。

```bash
python -m unittest tests.test_executor_runtime.ExecutorRuntimeTests.test_run_executor_cycle_reports_delivered_job
```

### 运行真实 Telegram 执行器

```bash
./pc28 executor executor-001
```

真实执行器入口是 `telegram_executor.py`，当前基于 `Telethon`。

先在「Telegram 账号」（`/autobet/accounts`）选择「手机号登录」完成授权，或选择「导入 Session」导入有效的 Telethon 会话，再将投递群组绑定到该账号。执行器发送前会检查会话的授权状态。

注意：

- `TELEGRAM_SESSION` 必须按账号隔离
- 不支持直接使用 Telegram Desktop 的 `tdata`
- `*.session` 文件不应提交到 Git

## 核心业务模型

当前主链路围绕以下实体组织：

- `users`：平台用户
- `signal_sources` 保存来源配置
- `source_raw_items` 保存抓取到的原始载荷
- `normalized_signals` 保存标准化投注信号
- `user_subscriptions` 保存跟单方案
- `auto_trigger_rules` 和 `auto_trigger_rule_routes` 保存自动触发规则及投递路由
- `telegram_accounts`：用户 Telegram 账号
- `delivery_targets`：投递目标，必须绑定到某个 Telegram 账号
- `execution_jobs`：最终待执行任务
- `executor_instances`：执行器心跳与运行状态
- `platform_alert_records` 保存平台告警与通知记录

规则实验室使用独立的 `rule_lab.db`，其中 `lab_batches`、`lab_experiments` 和 `lab_studies` 分别保存批次、实验版本和方案比较组。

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
- `/api/platform/auto-trigger-rules`
- `/api/platform/auto-trigger-events`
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
- `/api/platform/rule-lab` 下提供实验批次、比较组、队列、续算、生成规则和配对执行对账接口

### 执行器接口

- `GET /api/executor/jobs/pull`
- `POST /api/executor/jobs/<job_id>/validate` 在发送前校验任务
- `POST /api/executor/jobs/<job_id>/report`
- `GET /api/executor/reconciliations/pull` 和 `POST /api/executor/jobs/<job_id>/reconcile` 用于核对原任务的投递结果
- `POST /api/executor/heartbeat`

说明：

- 平台管理接口走登录会话
- 执行器接口走 `Bearer Token`

## 关键配置项

平台和执行器的配置名称及默认值见[配置读取代码](src/pc28touzhu/config.py)。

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

该命令通过 `unittest discover` 运行 `tests/` 下的 Python 用例。浏览器交互回归使用单独的 Node 脚本，运行方式见[页面回归说明](tests/README.md#导航与页面回归)。

## 来源条件请求

`ai_trading_simulator_export` 来源会记录上游 `ETag`，后续带 `If-None-Match` 拉取。
收到 `304` 时跳过重复 JSON 和已解析信号的处理，日志中的 `not_modified` 表示本轮命中次数。
缓存按来源、URL、请求头和抓取配置隔离，有容量上限，最多 60 秒后主动做一次完整验证；
重启后从完整响应恢复。上游不支持 `ETag` 时沿用原有流程。

无信号的空结果也会重新向上游验证，同一期晚到的预测可在下一轮获得。尚未解析成功的
本地记录继续重试，封盘拦截补派和路由补派不受 `304` 影响。轮询间隔与信号去重规则保持原样。
先升级 AITradingSimulator 的条件请求支持，再重启来源同步 worker 即可启用。

## 部署

多进程部署使用 systemd。仓库根目录的 `./pc28` 将生命周期命令转交给运维脚本。[systemd 部署说明](deploy/systemd/README.md) · [运维脚本](deploy/systemd/pc28ctl.sh)

### Docker 部署规则实验室

基础 Compose 启动平台 API。启用规则实验室时，叠加实验室配置，用同一版本的镜像启动模拟 worker。网页负责保存实验，worker 负责回测、前向模拟和续算。[基础配置](docker-compose.yml) · [规则实验室配置](docker-compose.rule-lab.yml) · [镜像入口](Dockerfile)

| 数据 | 宿主机上的位置 | 容器如何使用 |
| --- | --- | --- |
| 平台主库 | `./data/pc28touzhu.db` | API 读写用户、跟单方案和自动规则 |
| 实验库及配套文件 | `./data/rule_lab/` | API 与 worker 共享整个目录，包括 `rule_lab.db`、导入快照及 SQLite 辅助文件。重建容器后沿用原进度 |
| 预测源库 | `PC28_PREDICTOR_DATA_DIR` 目录中的 `pc28_predictor.db` | API 读取可选预测器，worker 读取逐期预测和开奖。两个容器都将数据库主文件挂为只读 |

在项目根目录的 `.env` 中填入已有预测库的数据目录，例如 `PC28_PREDICTOR_DATA_DIR=/srv/pc28/predictor-data`。两个容器需要该目录的写权限，方便 SQLite 在上游连接关闭后重新创建 `-wal` 和 `-shm`。请使用只存放预测数据的目录，避免把上游项目的代码和凭据一起挂入容器。仅做历史回测时，也可在专用目录放一份通过 SQLite 在线备份生成的一致快照。前向模拟需要持续更新的预测数据。

```bash
docker compose -f docker-compose.yml -f docker-compose.rule-lab.yml up -d
docker compose -f docker-compose.yml -f docker-compose.rule-lab.yml logs --tail 30 rule-lab
```

默认拉取发布镜像。`PC28_IMAGE` 可指定两个容器共同使用的版本。从当前源码验证时可运行 `docker build -t pc28touzhu:local .`，设置 `PC28_IMAGE=pc28touzhu:local`，并在上述启动命令中加上 `--pull never`。

从 systemd 迁移时，核对平台主库位置，保留完整实验目录，同一实验目录只运行一个 worker。容器内的预测库绝对路径与 systemd 模板一致。已有续算实验若使用自定义源库路径，迁移时须保留该绝对路径，以匹配已记录的来源身份。上游若替换数据库主文件，需重建这两个容器以重新绑定新文件。模拟 worker 使用 0.2 核 CPU 和 256 MiB 内存上限，Docker 部署通过 Compose 调整资源。

来源同步、自动触发、结算及 Telegram 执行器按需另行运行。已接入共识持续信号的实验依赖来源同步进程，请让它使用同一平台库、实验目录和预测源库。[共识信号与续算](docs/RULE_LAB.md#共识来源的固定信号快照)

## 相关文档

- [规则实验室使用与部署](docs/RULE_LAB.md) · [实验与规则的配对执行对账](docs/EXECUTION_OBSERVATION.md)
- [跟单玩法与资金策略](docs/GENERIC_PLAY_STAKING.md) · [双组与杀组](docs/GROUP_PLAYS.md) · [定时时段前的有效信号](docs/SCHEDULE_SIGNAL_CARRY.md)
- [系统架构](docs/ARCHITECTURE.md) · [领域模型](docs/DOMAIN_MODEL.md) · [接口契约](docs/API_CONTRACT.md)
- [信号协议](docs/SIGNAL_PROTOCOL.md) · [AITradingSimulator 接入](docs/AITRADINGSIMULATOR_INTEGRATION.md) · [可信开奖校验](docs/PC28_TRUSTED_DRAW_ENFORCEMENT.md)
- [项目背景](PROJECT_BRIEF.md) · [产品设计](docs/PRODUCT_UX_REDESIGN.md)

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

- 每个方案可设每日启动上限，定时或「条件 + 定时」的过关规则还可设每个时段的上限。两项均接受 0–1000，0 表示该项不限。同一规则关联多个方案时各自计次，同一轮投递多个群只计一次。
- 过关成功或本轮资金耗尽后，分别选择“等待条件”“直接续开”“当天收工”。等待条件必须使用本轮完成期之后的新开奖证据，并遵守触发冷却；直接续开不重新等条件和触发冷却，仍受日次数、风控、规则启停和投注窗口限制。
- 每次自动新轮从方案的起始金额开始，本轮使用启动时的投注与结束配置快照。进行中修改方案不会改变已运行轮的投注结构、金额或关数。
- 规则卡片显示各方案的已用次数和各投递的过关状态。“恢复本方案待命”只作用于该规则和该方案，不立即派单、不清空已用次数或当日盈亏。次数已满需先明确提高上限；未结算、停用或风控仍触发时不能恢复。

启动次数按北京时间启动日归属。进行中的轮次可跨午夜继续。只检查条件时不耗次数，选择「仅开轮、不立即派发」会认领一次额度，之后首个可投注信号属于同一轮。

升级前的规则显示“沿用原有结束设置”，其旧生命周期会冻结保存，不随之后修改手动方案而变化。普通保存不会解封旧收工；明确切换到规则控制后，可在额度和风控允许时恢复指定方案待命，其他受原整规则收工影响的方案仍保持停止。

存量周期按事件证据分离归属，历史下注与盈亏不改写。旧无路由自动轮继续在原账本完成整轮后，下一次新开轮再使用内部继承投递；其运行中禁止手动重置，避免破坏旧轮。归属证据冲突会保留原始快照并阻止相关运行，需核查后处理。

本功能需要所有访问仓储的服务统一升级。发布时先停止平台、同步、自动触发、结算、执行器及其他访问数据库的进程，备份 SQLite 数据库与对应代码版本，再执行新版本初始化和验证；不能让新旧进程混用。回滚应恢复配对的代码与数据库备份，不回退已产生新任务的数据库到旧代码继续运行。
