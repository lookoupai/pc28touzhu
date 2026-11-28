---
type: architecture
outputFor: [tech-lead, scrum-master, frontend, backend, devops]
dependencies: [prd]
---

# 规则实验室资金策略架构

## 摘要

- 延用 Python WSGI、SQLite 和原生页面；新增纯资金策略模块，复用现有结算、按轮风控、输入档案及队列，不引入依赖或服务。
- schema8→9 仅加列：批次冻结资金配置、实验独立运行状态、待结算冻结上下文、比较组类型与来源快照。空资金配置严格保持旧均注语义及旧配置哈希。
- 每个实验版本维护有限总本金；下注只预占，结算只按实际返还更新。倍投和过关共用该账本；过关本轮余额是总权益的子集，不自动补钱或每日重置。
- 新资金对照沿用 study，固定一条条件、一套冻结赔率、一个均注基准及最多两个候选。新组独立于原候选生命周期。
- 按 M1 资金＋倍投＋页面验收，再 M2 过关推进；主代理与唯一执行子代理串行完成，最后核对生产副本旧值与精确提交。

## 文档信息

功能 `rule-lab-staking`，版本 1.0，2026-11-28。PRD：`prd.md`。基线 `c4396d1`，隔离工作区 `/www/wwwroot/pc28touzhu-lab-staking`。本文定义最终契约；M1 内先实现 fixed/martingale，M2 增加 roll，未到阶段的模式不能被 API 接受后静默降级。

## 1. 调研及架构决策

| 已验证事实 | 证据 | 对本次设计的影响 |
| --- | --- | --- |
| 决策固定取批次注额，store 再强制相等 | `rule_lab_worker._decisions`、`RuleLabStore.commit_step` | 新策略分支须同时改生成与事务验证，不能只改前端 |
| 待结算及风控状态与统计原子提交，批次 revision 每步递增 | `rule_lab_store.py` | 在同一事务扩展资金状态；过期 work 返回未提交 |
| 完成决策删除，统计／日账长期保留 | `rule_lab_store.py`、`rule_lab_retention.py` | 专属指标采用有界累计，不能依赖已清除逐笔记录 |
| 续算保存完整 batch/experiments/pending 快照 | `rule_lab_series._snapshot` | 新列自然进入检查点；配置哈希仅对非空策略加入字段 |
| 生产过关会自动补起始额并按日重置 | `win_streak_roll.apply_period_outcome/ensure_daily_state` | 不直接调用这些生命周期函数；复用结算及取整/关数纯规则 |
| study 清理依次删成员关系、实验、study、batch | `rule_lab_management._cleanup` | 新 study 的 source 可指向新建均注子批次，外部原候选仅存快照 |
| 研究排名／收藏／复制各自有定义指纹 | `rule_lab_research.py`、`rule_lab_favorites.py`、`rule_lab_series.py` | 必须覆盖全部定义传播入口，空配置不能改变旧指纹 |

调研基于本项目现有模块和测试；没有新库或外部服务选型，不引入无关网络文档结论。

| 决策 | 候选 A | 候选 B | 选择与理由 |
| --- | --- | --- | --- |
| 资金计算 | 直接调用生产派单/过关生命周期 | 实验室纯资金状态机＋已有结算函数 | B；生产存在补钱、消息与日重置语义，不适合有限资金研究 |
| 存储 | 新永久逐笔资金流水 | 现有 pending＋独立有界 runtime＋日汇总 | B；支持守恒及恢复，符合已有结果保留策略及资源限制 |
| 对照生命周期 | 全新比较/队列体系 | 扩展原 study kind | B；复用冻结共同截止、单子方案调度、续算、删除与权限 |
| 来源依赖 | 继续引用原 batch | source 指向新 baseline，原来源存快照 | B；旧候选删除不阻断新组；不需重建带 FK 的旧表 |
| 前端 | 增加框架/独立应用 | 原抽屉＋独立资金模块 | B；沿用焦点、dirty guard、请求收据和部署方式 |

## 2. 技术栈与边界

Python 现有运行环境／stdlib unittest；SQLite WAL 独立实验库；WSGI 路由 `src/pc28touzhu/api/app.py`；HTML/CSS/原生 JS；现有 systemd。没有新缓存、服务、依赖、端口、自动日程或实盘调用。

流程：表单 → service 边界校验及冻结定义 → store 事务保存 → worker 读取可见输入 → 纯策略计划 → store 复核风控/策略并预占 → 冻结赔率结算 → 同事务保存资金/风险/统计/游标 → 只读报告。

## 3. 模块及目录

新增 `domain/rule_lab_staking.py`：参数归一化、资金状态、计划/预占/结算/跳过/闭轮/呈现，禁止 I/O。

新增 `services/rule_lab_staking.py`：schema 增量及策略对照预览/创建、冻结出处；延用本项目 service+store helper 模式。

新增 `ui/rule_lab_staking.js`：资金配置控件、对照抽屉、资金指标与枚举文案；通过现有 `RuleLabUI` 注册接口接入。

修改既有 worker/store/service/domain 风控、management/bulk/series/favorites/research/monthly/observation 及 UI 接入点；具体写集见 `tasks.md`。所有产品代码由同一个执行 owner 串行写入，root 独立校验。

## 4. 数据模型与计算契约

### 4.1 schema9 加法迁移

| 表 | 新列 | 默认／说明 |
| --- | --- | --- |
| lab_batches | staking_policy_json TEXT NOT NULL | `'{}'`；空表示旧均注，非空为创建时冻结的 Policy |
| lab_experiments | staking_runtime_json TEXT NOT NULL | `'{}'`；旧保持空，新批次创建时写初始 Runtime |
| lab_decisions | staking_context_json TEXT NOT NULL | `'{}'`；单笔预占上下文，结算后随 pending 删除 |
| lab_studies | kind TEXT NOT NULL | `'risk'`；另允许 `'staking'` |
| lab_studies | origin_snapshot_json TEXT NOT NULL | `'{}'`；新策略组冻结来源定义、原出处与来源修订 |

初始化支持 0～9，完成写 `PRAGMA user_version=9`；重复初始化不修改旧行/JSON/ID/水位。没有旧 runtime 批量回填，没有新长期流水表。有效旧字段、series configuration_hash、收藏 definition_hash 与管理 token 必须保持。

### 4.2 Policy（API 使用元，冻结后保持相同命名）

`staking_policy` 缺失、null 或 `{}` 规范化为空。非空严格按模式白名单校验；布尔值不能作为数字，所有数字有限。

| 字段 | 类型／范围 | 默认／适用 |
| --- | --- | --- |
| version | integer=1 | 1 |
| mode | fixed / martingale / win_streak_roll | 非空配置必填 |
| initial_capital | number，1～100000000，最多2位小数 | 必填，无默认，须≥batch stake_amount |
| max_stake | number，最多2位小数，≥基础注额 | 大小/单双1000，组合500；不得超过对应上限 |
| multiplier | number，1＜x≤10，最多4位小数 | martingale，默认2 |
| max_steps | integer 1～20 | martingale，默认5；首层计入 |
| refund_action | hold / reset | martingale，默认hold |
| cap_action | stop_round / reset / hold | martingale，默认stop_round |
| target_streak | integer 1～100 | win_streak_roll，默认3 |
| roll_mode | chain / all_in | win_streak_roll，默认chain |
| on_target | wait_condition / new_cycle / close_day | win_streak_roll，默认wait_condition |
| on_bust | wait_condition / new_cycle / close_day | win_streak_roll，默认wait_condition |

基础注额只来自 `stake_amount`（数据库 `stake_cents`），不再添加另一份 base_amount。新资金模式基础注额≥1且≤max_stake；允许分币，过关实际下注向下取整到元。资金策略只支持按轮。fixed/martingale 仍要求既有显式退出条件；独立 roll 可自然退出：`normalize_risk_policy(..., allow_natural_exit=True)` 只由已验证 roll 上下文开启，旧调用默认 False。风控模板保存、策略对照均注基准依旧要求显式退出。

### 4.3 Runtime（持久字段为整数分与有界计数）

| 字段 | 含义 |
| --- | --- |
| version=1 | 状态版本 |
| balance_cents / reserved_cents | 总权益／未结算占款；可用=balance−reserved |
| peak_equity_cents / min_equity_cents | 从初始本金开始统计结算后最高／最低权益 |
| max_drawdown_cents / max_drawdown_ratio | 最大逐笔金额回撤／最大相对当时高点的比例；内部比例可保存分子分母对以避免舍入误判 |
| state | waiting / active / continuation / day_stopped / exhausted |
| stop_reason / stop_issue / stopped_day | 最近主停止原因／期号／当日停止日期；无值为空字符串或null |
| last_closed_issue | 最近需新证据的策略闭轮期号；普通fixed/倍投风控闭轮不设置此门控 |
| step / max_step | 倍投当前／曾实际下注最高层，默认1／0 |
| step_counts | 固定20个非负整数，各层实际下注次数；超配置层始终0 |
| cap_hits / max_stake_cents | 封顶次数／历史最大实际单注 |
| insufficient_base_count / insufficient_next_count / stake_limit_stops | 两种永久资金不足和单注上限停止计数 |
| roll_balance_cents / next_roll_stake_cents | 当前过关轮资金（总权益子集）／链条下一注原始返还；无活动轮为0 |
| win_streak / max_win_streak / round_max_streak | 当前关数／历史最高／本轮最高 |
| stage_counts | 固定100个整数，各关曾到达的不同轮数；同轮重复到达不重复计 |
| roll_started / roll_completed / roll_success / roll_bust / roll_other / roll_invalid | 过关轮累计分类；completed只含至少一次有效结算 |
| roll_profit_rounds / roll_loss_rounds / roll_flat_rounds | completed按实际净利分类 |
| best_roll_net_cents / worst_roll_net_cents | 完成轮净利极值；无有效完成轮为null |

可用余额不是另一个独立存储真值。总权益在下注时不变，只改变 reserved。过关拨款仅设置 roll_balance，不重复减少 balance；外部保留本金=balance−roll_balance。闭轮释放本轮属性，不增加余额。初始本金在 Policy 中唯一保存，Runtime 不重复存储累计净利（由 balance−initial 与 stats 交叉校验）。

### 4.4 纯函数接口与事务

内部函数名称可按项目可读性调整，但输入/输出及责任保持：

- `normalize_staking_policy(value, *, metric, stake_cents, risk_policy)` → Policy/{}。
- `initial_staking_runtime(policy)` → Runtime/{}。
- `plan_stake(policy, runtime, *, base_stake_cents, issue_no, feature_issue_no, stat_date, starting)` → `{allowed, stake_cents, reason, next_runtime}`。只计算，不消费资金或日次数；计划超过上限时返回 reason，不把巨大注额写入JSON。
- `reserve_stake(policy, runtime, plan, *, round_no)` → `{runtime, context}`；context含 version、mode、stake_cents、step/关数、round_no及下注前有界 runtime 快照，最多一个 pending/experiment。
- `settle_stake(policy, runtime, context, outcome)` → `{runtime, strategy_close_reason, after_close_action}`；实际结算把 reserved 减掉本金，balance 加 net；skipped恢复该笔预占前资金状态，不记输赢、层级到达或过关关数。
- `close_staking_round(policy, runtime, *, round_summary, reason, issue_no, stat_date, action)` → Runtime；每轮只归类一次。
- `staking_view(policy,runtime,stats,risk_runtime)` → PublicStaking，只读派生，不改变JSON。

worker `_decisions` 仍为每个 matched/active/continuation 的实验生成决策尝试；资金计划使用当前 runtime，允许携带 `staking_plan`（allowed、stake_cents或0、reason）。store 在 batch revision 校验及同事务内根据冻结Policy和当前runtime重算并核对；不能信客户端或旧work的计划。无法下注的尝试不插 lab_decisions、不增加trigger/投注/日开轮；若需要结束已活动轮，保存原因和闭轮摘要。

准入顺序：①已有pending则等待；②原日风控与条件/冷却检查（在纯拷贝上预检查）；③新策略日期/等待证据检查；④计划金额，先合法上限后可用余额；⑤全部通过才采用 admit_risk 产生的日开轮/下注计数并冻结预占。next-cycle 仅绕过条件与冷却，不绕过日控制、上限、同一期及资金。

结算顺序：①幂等查 pending；②资金和策略推进；③原 settle_risk 更新完整盈亏/日风控；④以日风险 > 轮风险 > 策略关闭为主停止原因；⑤本次是否成功过关等事实独立记录；⑥闭轮一次并持久化 stats/daily/risk/runtime/delete-pending/cursor。所有操作同事务；中途异常全部回滚。

若资金/封顶/上限需主动闭轮，抽出原风险模块的 `close_risk_round` 共用计数逻辑，不复制一套completed/profit/loss规则。已冻结但最后判定为skipped时保留原风险模块的 skipped/no_valid_bets 规则，不回滚别的日期记录；新runtime只允许恢复自身唯一pending的资金快照。没有真正插入pending的拒绝不得开空轮。

### 4.5 金额及策略规则

结算仍用 `rule_lab.settle_bet` 的冻结赔率及生产逐注舍入。倍投注额与现有 `round(base * multiplier**(step−1),2)` 在合法金额范围一致；先有界判断将超过 max_stake 的乘法，超限即返回，不向前端暴露20层×10倍的大整数或Infinity。内部累计分值和JSON输出均须安全整数，不裁剪收益掩盖异常。对照生产浮点舍入边界（例如基础1、倍数1.015的第二层）必须与 `_build_stake_plan` 相同，不能另用Decimal舍入替代。

倍投：亏损升层、实赔复位、退本按动作；末层亏损才cap_hits+1。hold/reset仍在当前风险轮；stop_round闭风险轮并等待新证据，下一轮step1。单注上限结束本轮但不缩注；资金不足区分基础注不够/当前注不够并永久exhausted，跨日及续算不解除。

过关：只follow当前玩法预测；chain下一注=floor(上期返还元)，all_in=floor(本轮余额元)，尾差仍属于本轮与总账户。盈利加关、亏损清零、持平保持。成功/耗尽各按动作重开；新轮永远从现有balance拨base；一次过关轮对应一次风险轮。wait_condition要求 `feature_issue_no > last_closed_issue`，不只检查下一下注期；new_cycle要求下一可投注期但可跳条件和冷却。close_day按北京时间解除门控后等待新条件，不重置本金/进行中轮。日风控最高优先。chain本期返还不足1元时即使本轮累积尾差仍≥1元也闭轮，尾差保留总账户；all_in仍可使用本轮余额。

回放截止的活动轮不强关；未完成数从活动轮派生。停止下注后仍读取输入、生成features/evidence并推进批次到共同截止，资金拒绝不写入输入缺失skip_counts，避免不同资金路径被错误判不可比。新鲜证据门控只用于过关wait_condition及资金策略专有闭轮（martingale_cap/stake_limit）；funded fixed与倍投因普通轮/日风控关闭后的重开仍沿旧admit_risk与冷却语义，不额外要求feature_issue大于闭轮期，保证FR-004逐笔等价。

### 4.6 定义与状态传播审计

| 路径 | 必须保留／区别 |
| --- | --- |
| create / bulk / edit / fork | 完整非空Policy；新建runtime从本金开始；已运行禁止改原配置 |
| 风控study旧入口 | 复制原Policy及同本金，只改变risk；自然退出roll需带上下文校验 |
| 策略study新入口 | 复制同一冻结条件/赔率/风控；本金和max_stake共同一致，策略参数允许不同 |
| favorites定义/新建 | 新Policy、当前或保存时资金摘要；旧空Policy不改变definition hash |
| series._configuration / domain.rule_lab_continuation.checkpoint_readiness / management token | 非空时加policy；旧空键完全省略而非序列化{} |
| checkpoints / segments / archive replay | 保留当前runtime及pending上下文；重测新建从初始本金，续算接原余额 |
| replay_amount / UI估算 | 非空Policy禁止沿用金额比例换算；要求明确新建配置实际重测 |
| research ranking | grouping包含完整Policy与原回测start_date；同观察窗口但前史不同会带入不同余额/层级，不混组；旧均注分组保持原样 |
| daily/monthly/observation | 仍由实际动态stake累计；月日结与逐笔资金回撤明确分开；“回撤注数”新模式用基础注额并明示 |
| exports | 添加策略类型/完整参数JSON/本金/限额/当前资金/停止原因/专属计数；旧列值不变 |

## 5. API 设计

基础前缀 `/api/platform/rule-lab`。沿用 Cookie session 管理员鉴权及user_id对象隔离。成功直接返回对象，**不引入 success/data 包装**；失败 `{error:string,code:string}`。新API不接受查询参数，JSON上限131072字节。

| 方法／路径 | 描述／认证 | 请求 | 成功响应 | 错误 |
| --- | --- | --- | --- | --- |
| GET `/options` | 既有选项；管理员 | 无 | 原响应＋`staking`（见下） | 401/403/503 |
| POST `/batches` | 既有单批创建；管理员 | 原payload＋可选`staking_policy:Policy` | 原201响应，batch增加staking_policy | 400/401/403/409/503 |
| POST `/batches/preview`、`/batches/bulk` | 既有自助批量；管理员 | 原payload＋可选顶层`staking_policy:Policy`，对所选全部metric分别校验 | 原结构，preview各batch增加staking_policy | 同上 |
| POST `/batches/{id}/edit`、`/fork` | 既有管理；管理员owner | 原`config`内可选Policy | 原结构，回显冻结Policy | 同上 |
| POST `/staking-studies/preview` | 新策略对照预览；管理员owner | StakingStudyInput | Preview | 同上 |
| POST `/staking-studies` | 新策略对照创建；管理员owner | StakingStudyInput＋`name:string`、`request_id:string`、`preview_revision:string`、`enqueue:boolean` | 201新建／200重试 `{created:boolean,study:Study}` | 同上 |
| GET `/batches/{id}`、`/studies/{id}`、`/batches/{id}/experiments/{eid}` | 既有结果；管理员owner | 原合法观察参数 | 原结构，batch/child/row增加policy，实验增加`staking:PublicStaking|null`，study增加kind与origin | 同上 |
| POST `/favorites/{id}/create` | 按快照新建；管理员owner | 原payload不变 | 原结构，冻结Policy从收藏读取 | 同上 |
| POST `/research/rankings` | 既有排名；管理员 | 原payload不变 | group增加`staking_policy:Policy|null`，items增加策略身份 | 同上 |
| GET `/batches/{id}/export.csv`、`/studies/{id}/export.csv` | 既有导出；管理员owner | 无 | 原CSV增加资金列 | 同上 |

`options.staking`：`{modes:[{id,label}],max_candidates:2,initial_capital:{min:1,max:100000000},stake_limits:{big_small:{min:1,max:1000},odd_even:{min:1,max:1000},combo:{min:1,max:500}},multiplier:{min_exclusive:1,max:10,decimals:4,default:2},max_steps:{min:1,max:20,default:5},target_streak:{min:1,max:100,default:3},refund_actions:[hold,reset],cap_actions:[stop_round,reset,hold],roll_modes:[chain,all_in],end_actions:[wait_condition,new_cycle,close_day]}`。M1暂不列roll。

### 5.1 新策略对照输入

```json
{
  "source": {"kind":"experiment","batch_id":12,"experiment_id":103},
  "start_date":"2026-10-01",
  "end_date":"2026-11-27",
  "initial_capital":1000,
  "max_stake":500,
  "candidates":[{"label":"2倍5层","strategy":{"mode":"martingale","multiplier":2,"max_steps":5,"refund_action":"hold","cap_action":"stop_round"}}]
}
```

`source`为二选一严格对象：`{kind:'experiment',batch_id:positive int,experiment_id:positive int}` 或 `{kind:'favorite',favorite_id:positive int,expected_revision:positive int}`。日期遵循北京时间且最多90天、不得晚于今天。`initial_capital`必填；`max_stake`可省略取玩法上限。candidates数组1～2；label 1～60字符；strategy只接该模式专属字段及mode，候选只允许martingale/roll，不可覆盖共用本金/单注限额。规范化参数去重，重复项列warning；去重后至少1候选。基准固定mode=fixed，共用本金和max_stake。

从实验读取时冻结定义hash作为source_revision；从favorite使用revision和definition_hash；不把实时成绩/游标混入预览身份。收藏源batch删除仍可用已保存冻结定义创建，只要预测来源仍授权可用；快照不要求原实验仍在。逐期模式、基础注不合法或无显式退出风控则预览拒绝并解释，不静默改成新风险。创建只继承单条件单赔率，全部runtime从零开始。

Preview：`{available:boolean,preview_revision:string,source_revision:string,origin:{kind,batch_id?,experiment_id?,favorite_id?,name,predictor_id,predictor_name,metric,condition,settlement_snapshot,risk_policy,stake_amount},variants:[{key:'baseline'|'candidate_1'|'candidate_2',label,staking_policy}],new_experiments:int,batch_count:int,capacity:{...原capacity},blockers:[{code,message}],warnings:[string]}`。非法输入400；合法但容量不足返回available=false。创建事务重读源定义、来源资格、容量和收据，任一不符零写。request_id沿用8～80字母数字下划线短横线；同key不同body409；同key同body返回原组，即使原来源后来删除。

创建顺序：先建baseline batch，随后study(kind=staking, source_batch_id=baseline.id, origin_snapshot_json=冻结出处)，再写全部study成员；同事务完成。study删除仍先删study再删baseline；旧origin不产生FK依赖。不对study child开放独立修改/删除；原候选删除不应列新组依赖。默认保存paused；enqueue=true注册既有study队列；不打开自动续算。

### 5.2 PublicStaking

`null`为旧均注。新对象所有金额以整数分传输，UI负责元展示：

`{mode,label,initial_capital_cents,balance_cents,available_cents,reserved_cents,net_cents,capital_return_percent:number|null,peak_equity_cents,min_equity_cents,max_drawdown_cents,max_drawdown_percent:number|null,state,stop_reason,stop_issue,stopped_day,step,max_step,step_counts,cap_hits,max_stake_cents,insufficient_base_count,insufficient_next_count,stake_limit_stops,win_streak,max_win_streak,stage_counts,roll_balance_cents,roll_started,roll_completed,roll_success,roll_bust,roll_other,roll_invalid,roll_unfinished,roll_success_percent:number|null,roll_profit_rounds,roll_loss_rounds,roll_flat_rounds,best_roll_net_cents:number|null,worst_roll_net_cents:number|null}`。

无结算时本金/余额显示，收益率、胜率/ROI、过关成功率为空；已结算且零回撤显示0。所有百分比字段表示0～100量纲，收益率可负。不同mode无关指标仍可规范返回0/null，但UI不展示。

主新停止原因枚举：`insufficient_base`、`insufficient_next_stake`、`stake_limit`、`martingale_cap`、`roll_target`、`roll_bust`；另保留现有risk reason。day_stopped的停止日期用实际结算日；exhausted不随日期清除。

### 5.3 错误及权限

| code | HTTP | 含义 |
| --- | --- | --- |
| invalid_input | 400 | 未知字段、非法枚举/金额/日期、自然退出上下文不合法 |
| unauthorized / forbidden | 401/403 | 未登录／非管理员；source_forbidden表示来源撤权 |
| not_found | 404 | 本账号无该实验/收藏/比较组 |
| stale_revision | 409 | 源定义或预览配置变化 |
| request_conflict | 409 | 幂等key内容冲突 |
| capacity_exceeded | 409 | 版本或批次数量不足，零部分创建 |
| definition_locked / group_action_required | 409 | 已运行或受组管理，不允许原地修改 |
| storage_limit / source_unavailable / service_unavailable | 503 | 资源/来源/服务不可用，保留既有结果 |

## 6. 安全与一致性

所有外部字段在service/domain边界白名单验证；SQL继续参数绑定；新页面动态文本使用textContent。实验store独立于业务repository；测试外部网络被拦截，禁止创建执行任务或发送信息。同batch revision、唯一(experiment,issue)、单pending与同事务保证一次占款/结算。读取不初始化新runtime或写账；空runtime新实验由创建事务初始化，旧实验保持空。

## 7. 发布与验证

复用现有systemd API＋实验worker；不改变其他服务、CPU/内存和旧定时。开发/测试在隔离worktree，完整门禁后由root决定正式切换。生产只读基线（root 2026-11-28）：schema8、53批次、1780版本、9series；50completed/3paused；API/worker active、NRestarts0，worker1核/256MiB。只读一致副本 `/tmp/pc28-staking-release/baseline-schema8.db`（38678528 bytes）只可再复制到临时目标后初始化，不能覆盖基线。

必须验证：原30表191943行旧值、9个series hash和6个favorite hash、管理token保持；两次schema9初始化等价；原运行队列/续算/资源不变。迁移失败先保留新现场，不覆盖产生过新结果的库；切换操作使用有验收提交绑定和服务恢复保障的脚本，详见后续发布产物。

## 8. 风险、资源与追溯

| 触发条件 | 风险 | 应对／验收 |
| --- | --- | --- |
| new policy空字段被加入旧hash | 旧续算/收藏被判改变 | 条件式附加；生产副本hash逐项对比 |
| 动态计划在worker和store不一致 | 超额/重复扣款 | store同事务重算，revision失败零状态写入 |
| 资金终态停止扫描 | 对照输入签名不一致 | 只停止下注、输入证据照常；耗尽对照测例 |
| source指向baseline | 管理删除潜在自依赖 | child统一管理；study清理顺序FK测试及原候选独立删除 |
| skip回退过度 | 抹掉跨日/其他状态 | 只回退独立资金runtime，risk沿原规则，单pending证明 |
| 超大乘方/累计整数 | Infinity或JS精度失真 | 计算前上限截停，安全整数断言，有界20/100统计 |
| 辅助报告漏Policy | 错误排名或复制 | 全传播审计表＋API/浏览器反例 |

资源保持2000保存版本、100运行、80批次/账号；每次策略对照2～3版本。没有永久逐笔新增表，runtime最多20层/100关直方图，只有当前pending持快照。旧经济golden文件 `/tmp/pc28-staking-release/legacy-economics.json` 覆盖round/legacy跨月续算与晚到pending；用相同输入对新版执行逐项相等验证，不修改golden。性能以基线同输入实测报告，不预先声称生产分位指标。

PRD追溯：FR-001→4.1/4.2/4.6；FR-002～005→4.3～4.5；FR-006/007→4.4/4.5；FR-008→4.4/4.6；FR-009→5.1；FR-010/011→4.6/5.2；FR-012→5与ui-spec；NFR-001→8；NFR-002→6；NFR-003→7。

**STATUS**: DONE

**REASON**: 迁移、资金不变量、完整API、旧口径及生命周期已确定，可据此串行实施并验证。
