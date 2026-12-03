# 实验转自动触发规则的一致性修复设计

## 摘要

- 沿用 Python WSGI、SQLite、原生 JavaScript 和已有自动规则执行器；不引入依赖，不改实验历史，不创建生产规则。
- 补齐实验开轮时段及次数转换；通过可选 JSON 字段承接有限执行预算、单注上限及熔断统计口径。无字段的旧规则保持原行为。
- 财务风控与过关周期使用明确的结束原因分类；单轮金额停止回到等待条件，日停止可在次日重新判断，人工停止和迁移阻塞不能自动恢复。
- 预算从既有、持久化的下注事件及未确认发送证据计算，按规则／方案／路由隔离，并在派单事务内检查。不新增资金充值动作。
- 验收以规则 17 的均注配置及批次 83／实验 2350 的凌晨杀组三关配置为离线样本，验证创建、编辑往返、派单、结算、次日和幂等重试。

## 1. 需求和调研证据

需求来源：用户先要求审查，再明确提出“那你开始设计方案开始修改”。本设计承接会话中已复现的问题。未另行创建 PRD；以下 R1–R6 是本次实施契约。

| 编号 | 必须完成的行为 | 对应设计 |
|---|---|---|
| R1 | 00:00–00:59、每日一轮的杀组三关实验能够完整预览及保存未启用规则 | §3、§5 |
| R2 | 单轮风控停止后过关不再卡在 running，日风控次日重新准入 | §4 |
| R3 | 新转换的杀组日熔断与实验的金融盈亏口径一致 | §3.2 |
| R4 | 有限执行预算和每份单注上限在派单前执行 | §3.3 |
| R5 | 普通均注及旧规则的缺省行为、快照和报表口径不漂移 | §3.4、§6 |
| R6 | 创建、读取、编辑保存及实际离线执行都保留新配置 | §5、§7 |

只读代码调研范围：`rule_lab_auto_trigger.py`、`rule_lab_entry.py`、`rule_lab_staking.py`、`subscription_strategy.py`、`win_streak_roll.py`、`auto_trigger_cycle.py`、`auto_trigger_cycle_service.py`、`pc28_auto_settlement_service.py`、`dispatch_service.py`、`db_repository.py`、两个规则页面 JavaScript，以及现有周期和实验转换测试。受本任务范围限制，不访问真实数据库、不使用网络；已有代码和父任务给出的真实配置是事实来源。

已确认：

- `rule_lab_auto_trigger._new_strategy` 阻止全部 `entry.enabled`；`_lab_daily_starts` 只读取 `risk.day.max_rounds`，没有读取时段里的次数。
- 实盘已支持 `condition_schedule`、星期、窗口、时段前信号、信号有效期、过关每日与每窗口额度；实验和实盘均采用半开窗口 `[start,end)`。
- `settle_risk` 按金融 `result_type` 累加胜负；实盘报表 `_prediction_stat_result` 优先采用方向 `prediction_hit`，两者都不能作为另一方的隐式别名。
- 财务 runtime 关闭和过关周期结束由不同链路处理，`closed` 与 `stopped` 判断造成已结财务轮仍保留 running 会话。
- `subscription_progression_events` 保存净盈亏和归属，现有 `idx_progression_events_auto_trigger_rule` 支持规则／用户／日期过滤。普通日清理不删除原始下注事件；预算不得依赖可清理的 runtime 汇总。
- `_cycle_event_terminal` 已识别 cancelled/void 但发送结果仍不明确的事件，预算预占必须复用这个判断。

### 方案选择

| 决策 | 候选 A | 候选 B | 选择理由 |
|---|---|---|---|
| 执行实现 | 扩展既有执行器和字段 | 为实验另写一套实盘执行器 | 选 A：现有均注风控已有运行证据，双执行器会继续造成结算口径分叉 |
| 配置和账本 | 可选 JSON + 原事件聚合 | 新配置列和资金账户表 | 选 A：持久事件足以计算预算和金融胜负，避免 DDL、数据迁移及重复余额一致性维护 |
| 熔断统计 | 显式 basis，双口径共存 | 全局重定义 hit_count | 选 A：不能改变旧规则、报表和历史快照；不同 gate 必须可追溯 |
| 不支持的实验设置 | 具体字段阻止完整创建 | 只提示差异并忽略 | 选 A：有限资金或跨日行为不能在“按实验配置执行”时静默丢弃 |

## 2. Repo Preflight 和边界

父任务已确认：当前 `main`，`origin/HEAD -> origin/main`，开始时工作区干净。项目为 Python 标准库 WSGI/SQLite；`pyproject.toml` 没有本任务需要的新依赖。`PYTHONPATH=src python3 -m unittest ...` 是测试入口。DOM 用现有 jsdom，浏览器用现有 playwright-core/Chromium。CI `.github/workflows/docker-image.yml` 只构建／推送镜像，没有测试门禁。真实 schema 和输入契约分别由 `DatabaseRepository.SCHEMA_SQL` 及各 `normalize_*` 函数定义。

用户已授权本地设计修复和必要的可逆核心代码变更。实施不写真实数据库、不变更运行中规则、不启用发送、不重启服务。所有执行用例采用临时 SQLite 和假发送回执。

## 3. 数据契约和映射

### 3.1 开轮时段

完整配置模式（`subscription_mode=new|reuse`）下，实验 `staking_policy.entry.enabled=true` 且支持其语义时映射：

| 实验字段 | 自动规则字段 |
|---|---|
| 有时段且仍需预测条件 | `trigger_mode="condition_schedule"` |
| `entry.windows[{start,end}]` | `schedule.windows[{id:"lab-1"等稳定标识,start,end}]` |
| `entry.weekdays` 1–7 | `schedule.weekdays` Mon–Sun |
| 固定上海时区 | `schedule.timezone="Asia/Shanghai"` |
| `entry.allow_pre_window_signal` | 同名 `schedule` 字段 |
| `entry.signal_max_age_seconds` | 同名 `schedule` 字段 |
| `entry.max_starts_per_window` | `cycle_policy.max_starts_per_window` |
| `entry.max_starts_per_day` 与启用的日风控 `max_rounds` | `cycle_policy.max_starts_per_day`，默认取两者最小正值；全为 0 则不限 |

`00:59` 是结束边界，不包含 00:59 这一分钟。时段只控制开轮；已经启动的有效周期在窗口结束后仍可按原规则完成。窗口外和时段前被拒绝的信号不得消耗次数。先检查再在既有开轮事务中认领日额度／窗口额度，派单失败回滚额度。

转换预览的 `draft.max_starts_per_day` 同样必须采用上述有效上限；用户显式修改时仍保留现有差异确认机制。条件采纳模式 `existing` 不宣称复制实验执行设置。

当前非过关执行器未完整支持每日开轮上限；此类非过关完整转换继续给出 `max_starts_per_day` 阻止项，不能把 1 改成 0 绕过。`entry.receive_delay_seconds>0` 没有实盘等价字段，继续按精确字段阻止，0 可转换。实验最多下注、附加日保护、倍投 stop_round 等本次不支持的字段继续使用已有阻止项。

### 3.2 命中率熔断

`hit_rate_gate` 增加**可选**字段：

```json
{"enabled":true,"threshold":20,"min_settled_count":20,"basis":"financial"}
```

- `basis` 只接受 `financial` 或 `prediction`。字段缺省时，归一化结果不自动追加该键，保持旧规则实际使用的方向优先口径。
- `financial`：按已结算事件净盈亏对应的金融结果计 hit/miss，净零退本不计入分母；与实验现有 `result_type` 一致。
- `prediction`：按现有 `prediction_hit` 优先、缺失时回退金融结果的口径。保留现有报表 `hit_count`/`miss_count` 的意义。
- 新完整实验转换显式写 `financial`；仅采用条件模式沿用用户选择的现有执行口径。
- 新完整实验转换同时写 `daily_risk_control.stat_date_basis=settlement`；每日止盈止损和财务熔断按已结算日期归属。字段缺省的既有规则继续按所属开轮日期统计。
- 不重算、不改写历史日统计。Repository 按归属／日期从原事件提供 `financial_hit_count`、`financial_miss_count`、`financial_refund_count`；gate 依据 basis 选计数。
- 结算后的 `_apply_auto_trigger_rule_daily_risk`、route gate、触发前两处 `mark_*_day_stopped_if_hit_rate_low`、`_rule_day_stop_reason`、恢复校验必须调用同一计数选择逻辑。
- 真正的预测连中条件仍基于来源方向覆盖；过关进度仍基于整期净盈利；这两者不随 gate basis 改变。

### 3.3 有限执行预算和单注上限

`strategy.staking_policy`（及路由覆盖策略）增加**可选**字段：

```json
"execution_limits": {
  "version": 1,
  "initial_capital": 1000,
  "max_stake": 500,
  "day_transition": "carry"
}
```

字段约束：version 必须为整数 1；金额必须为有限正数、最多两位小数，采用实验金额上限并拒绝 bool/NaN/Infinity；未知字段拒绝；day_transition 本版只接受 carry。对没有过关的 fixed/martingale，carry 表示预算跨日保留。普通策略和过关策略 normalizer 都保留此对象；不存在则不补值。

执行含义：

- `initial_capital` 是本规则此方案此路由的执行预算起点，不读取、不写入任何真实外部账户余额。
- `max_stake` 是每份投注上限；杀组总额分为三份时，比较 `total/3`；不得截断为上限继续下注。
- 预算隔离键为 `(user_id,rule_id,subscription_id,route_id)`。预算起点仅取配置，不能在日切、达标、爆仓、重试、重启、改规则名时充值。
- `available = initial_capital + Σ 已结算事件 net_delta − Σ 非终态事件 stake_amount`。金额计算统一为分或 Decimal，再输出两位金额。
- 未确认发送、sending、placed、归档未对账事件继续预占；void/cancelled 只有 `_cycle_event_terminal` 证明不会再发送／结算时才能释放。不能仅凭 event.status 判断。
- 所有预算检查必须在创建下注事件／任务的同一事务内。一个目标失败不能借用另一目标的预算；同源共享方案的其他规则互不影响。
- 过关每轮固定拨款仍用 `base_amount`，内部 chain/all_in 继续由原算法计算。总预算单独限制其最大可支付金额，不能将 initial_capital 当成每轮起注。
- 杀组起注 10 元实际出单 9 元（3×3），但实验在新轮仍要求可用预算不少于完整起注 10 元；复刻时同时校验基础拨款与实际计划金额。
- 普通固定／倍投同样在派单前检查有限预算及每份上限。直接跟单若尚无上述归属账户，必须明确拒绝带 execution_limits 的派单，不能忽略限制。
- 超上限导致当前轮关闭并等待新条件；预算不足结束当前轮并阻止继续注资。两者都不能被当成自然爆仓套用 `on_bust`，不能只 skip 后留下永久 running。
- 实验 `cycle_funding.mode=equity_percent` 和 `day_transition=restart` 在本版仍精确阻止完整创建；已支持的固定拨款/carry 不再提示“忽略本金/上限/跨日”。

### 3.4 兼容规则

- 无 `execution_limits`、无 `basis` 的规则不改变策略归一化结果和快照比较结果；规则 17 不会因为部署出现 execution_changed。
- 新字段进入路由和当轮 `_strategy_snapshot`，轮中修改方案不改变已开始周期，未结事件继续采用原赔率及金额。
- 编辑器只修改名称或金额时必须保留不可见的可选字段；不能重建 gate 对象时丢失 basis。
- 变更转换版本哈希，使旧预览在新契约下保存返回 stale_preview；既有已提交 request_id 重试仍返回原 receipt。

## 4. 过关状态转换

结束原因必须集中分类；不可将“不是 target”统一解释为爆仓。

| 原因类别 | 当前周期 | 本规则方案会话 | 次日行为 |
|---|---|---|---|
| 自然达标 win_streak_target | stopped | 依 on_target | 按 close_day / quota 正常重新准入 |
| 自然耗尽 balance_depleted | stopped | 依 on_bust | 同上，但仍受有限预算约束 |
| 单轮金额 profit_target_hit/loss_limit_hit | stopped | waiting | 原冷却和条件继续有效 |
| 单注上限 stake_limit | stopped | waiting | 重新符合条件才可开轮 |
| 日止盈／日止损／日熔断 | stopped或等待已发送腿结算 | day_closed | 上海自然日变更后重查当日风控、额度和条件 |
| 人工停止、迁移歧义、外部归属异常 | stopped | blocked | 不随日期自动解封 |

必须从准确的 rule_run/route runtime/day stat 读取停止归属，不能仅凭同名 `profit_target_hit` 区分单轮和日控制。已发送腿结算完再关闭周期，单个路由结束不得擦除其他路由 pending。历史 closed 财务 runtime + running cycle 需在精确归属下恢复同步；不能无条件把旧 blocked 解封。

carry 的当前周期允许跨日继续。实验把每日盈亏与熔断计入结算日，而启动次数和开轮条件仍归入开轮日。新完整转换以 `daily_risk_control.stat_date_basis=settlement` 对齐每日统计；每日开轮配额和周期归属仍使用开轮日期。字段缺省的既有自动规则保留原有开轮日期归属，不回填历史事件。

## 5. API 和用户可见契约

沿用现有 API、Cookie 身份校验、用户归属和响应包装，不新增端点，不更换错误格式。

| 方法 | 路径 | 请求 | 成功响应 | 认证 / 错误 |
|---|---|---|---|---|
| POST | `/api/platform/rule-lab/auto-trigger-preview` | `{origin:Origin,draft?:Draft}` | 原预览对象：origin/source/draft/options/mapped/differences/blockers/can_create/preview_revision/links/links_next_cursor | Cookie；400输入、401/403权限、404来源、409过期、503不可用 |
| POST | `/api/platform/rule-lab/auto-trigger-create` | `{origin:Origin,draft:Draft,preview_revision:string,request_id:string,acknowledge_differences:boolean}` | `{created:boolean,rule_id:int,subscription_id:int,source_id:int,created_subscription:boolean,created_source:boolean,status:"inactive",rule_deleted:boolean,rule_url:string,origin:object}`；重试保持原状态语义 | Cookie；上项及409 unsupported_mapping/request_conflict |
| GET | `/api/platform/auto-trigger-rules/{id}/lab-origin` | URL rule ID | 原 `{origin:object}` | Cookie；原所有权检查 |
| POST | `/api/platform/auto-trigger-rules/{id}` | 原部分规则更新对象 | 原 `{item:Rule}`，包含保留的可选字段 | Cookie；原校验错误 |

`Origin` 为 `{kind:"experiment",batch_id:int,experiment_id:int}` 或 `{kind:"favorite",favorite_id:int,expected_revision:int}`，字段封闭。`Draft` 原字段完整保留：rule_name、subscription_mode(new/reuse/existing)、source_mode(existing/create)、source_id、subscription_id、subscription_name、delivery_target_ids、stake_amount、cooldown_issues、max_starts_per_day、round_risk、day_risk；只有 `day_risk.hit_rate_gate` 接受可选 basis。客户端不得直接注入冻结实验条件、执行预算或来源身份。时段、资金约束和初始 basis 均由服务器冻结定义推导。

预览 `mapped.rule` 使用现有 rule schema；`mapped.subscription.staking_policy.execution_limits` 和相应路由覆盖值遵循 §3.3。`differences`/`blockers` 仍为 `{code:string,field:string,message:string}[]`。失败沿用现有 `RuleLabError` 的 `{error,code}` HTTP 包装，不能新增模板通用 success envelope。

UI 保持已有抽屉。显示实际时段和次数、结束动作、有限预算／每份上限、跨日行为及金融胜负熔断说明。新规则仍保存未启用，用户显式启用之前不会创建下注。

## 6. 文件所有权与安全

建议单文件单 owner，避免同一个巨型 Repository 并发写：

| 责任 | 文件 |
|---|---|
| 生命周期 | `services/auto_trigger_cycle_service.py`、`services/pc28_auto_settlement_service.py` |
| 领域契约 | `domain/subscription_strategy.py`、`domain/win_streak_roll.py`、新增 execution_limits 纯函数模块（若需） |
| 持久账本 | `executor/db_repository.py`，预算／金融计数／精确轮次停止读取接口 |
| 转换与规则服务 | `services/rule_lab_auto_trigger.py`、`services/auto_trigger_service.py` |
| 派单 | `services/dispatch_service.py` |
| UI | `ui/rule_lab_auto_trigger.js`、`ui/auto_triggers.js`，必要既有 HTML |
| QA | 各 owner 的独立测试文件；集成验收测试与测试 fixture 专属 QA owner |

Repository 新方法必须验证归属，参数化 SQL，在同一事务中检查预算和预占。读取凭据不进入日志、快照或 API；新增字段不能改变来源选择和目标权限。无新增依赖、DDL、删除数据或真实发送。

## 7. 渐进证据与停止条件

| Wave | Red（先复现） | Green / Contract Matrix | 停止条件 | 依赖 |
|---|---|---|---|---|
| W1 状态修复 | 单轮止盈、杀组部分亏损止损卡running；日风控次日blocked | R2：单轮等待、日停止次日、人工仍停止、多路由pending、重复结算；既有 cycle tests | 误解封人工／迁移、重复开轮、影响旧周期即停止集成 | 无 |
| W2 配置与计数 | basis丢失、特殊退本实验停而实盘不停 | R3/R5：新financial与旧prediction并存；结算／启动前／恢复全入口一致；正常退款分母 | 改旧报表、旧快照漂移、gate入口口径不一致 | W1可并行，Repository写集串行 |
| W3 有限执行 | 上限10下一注43；预算耗尽重开被补资；void但未确认提前释放 | R4：份额、base拨款、跨日、pending、archive、并发和多路由账户隔离 | 超预算派单、pending释放、事务失败仍耗额度 | 领域+Repo接口就绪 |
| W4 完整转换/UI | 凌晨样本entry被阻止／日额度0；编辑后丢可选键 | R1/R6：预览→未启用保存→编辑→隔离启用→窗口/额度/三关/次日；UI移动端摘要与往返 | 任何字段静默遗漏、旧均注行为变化 | W1–W3绿 |

最低端到端样本：

1. 均注旧规则 17 配置：combo fixed1、recent50>=35、round±10、day±20、gate20% min20、cooldown10。输入不含新字段；验证原字段不漂移、金额风控与日熔断、止损后可重开。
2. 凌晨杀组三关样本：kill_group、hit_streak>=2、pc28_high_regular、base10、capital1000、max500、chain、target3、follow、on_target/on_bust=close_day、carry、00:00–00:59、all weekdays、allow_pre=true、age300、daily1/window1、delay0、round/day disabled。窗口外不启动，首注9=3×3，一天只认领一轮，三关或耗尽当天收工，次日可重开且预算不充值。
3. 特殊退本杀组：方向覆盖但三份合计亏损。入场覆盖计数保持，金融gate按失败、过关连赢归零、倍投按亏损推进。
4. 非等价字段：equity_percent、restart、非零接收延迟、非过关有限开轮数仍返回具体 blocker。

不能用只测 JSON 保存代替运行验收。临时数据库中启用与发送回执是假执行；外部发送和真实账户没有参与测试。

## 8. 风险与交付

| 触发条件 | 应对 |
|---|---|
| 多个规则复用同一方案 | 预算及周期作用域含rule+sub+route，route覆盖冻结，不写共享方案默认值 |
| pending关闭后晚到结算 | 原事件继续归属原轮，预算重算包括历史已结净额，不能改新轮快照 |
| carry周期跨越自然日且启用日风控 | 新完整转换按结算日期归属每日统计；周期与开轮额度仍按开轮日期归属；旧规则不回填 |
| 旧UI重建gate/strategy | 前后端往返测试；缺字段更新须保留原可选属性或明确报错，不静默丢弃 |
| 频繁预算全历史扫描 | 使用现有规则索引，按目标过滤；度量真实临时大样本，必要时再引入可重建缓存，不先造第二份余额 |
| 运行中进程仍是旧代码 | 本任务产物包含发布说明和回滚方式；在用户授权生产发布前只完成本地代码与隔离验证 |

无生产数据迁移需求；回滚是恢复代码，但已有新字段规则不得交给不识别约束的旧执行器继续运行。发布时必须同时更新API和worker，部署前后用离线快照复核。
