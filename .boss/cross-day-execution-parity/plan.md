# 跨日执行契约实施计划

## 摘要

- 保留缺省 v1；显式 v2 为开奖日记账、决策日准入、开轮日计次。旧实验、旧规则和历史账本不自动重解释。
- 先纯契约，再版本账本，再贯穿结算／派单／周期，然后统一实验与转换入口，最后真实双跑、有限轨迹和迁移演练。
- 一次只运行一个编码代理；中央仓储由 repository owner 全程负责，其他 owner 顺序交接。
- 本轮交付可运行代码、测试证据及发布准备；不改生产配置，不部署，不创建真实发送任务，不新建计划。

## 1. 实施策略

所有时间从调用边界显式传入；纯函数不调用当前时间。所有金额在新日风险内核中使用整数分，复用既有赔率和舍入规则。原 `settled_at` 保留处理时间审计语义；新字段独立保存开奖时间／可见时间／归账日。

新版本对照必须跑真实实验 worker 与临时真实实跑账本，不能把同一个测试编排器同时冒充两边实现。外部开奖／预测及发送只在边界模拟，不调用真实网络。

## 2. 模块与里程碑

| 模块 | 职责 | 依赖 | 复杂度 |
|---|---|---|---|
| M1 时间与风险契约 | 纯日期、版本校验、统一日止盈止损／熔断原因 | 无 | 中 |
| M2 版本账本 | 事件冻结元数据、v2 风险账、幂等聚合、显式历史读取 | M1 | 高 |
| M3 执行链 | 可信时间、未结屏障、准入／取消／领取、跨日收工恢复 | M2 | 高 |
| M4 实验执行 | v2 可见性和机会时间、准入日、日账、旧续算版本保持 | M1–M3 | 高 |
| M5 创建与切换 | 新实验、新规则转换、保存保留、受控切换、页面说明 | M2–M4 | 高 |
| M6 一致性证据 | 高频双跑、有界审计、迁移副本演练、发布准备 | M1–M5 | 高 |

M1–M6 对应 W1–W6，W3/W4 的共享代码必须串行；每波实现前先保存失败断言，再绿门禁。

## 3. 冻结的纯函数接口

```python
contract_version(policy: dict) -> int  # absent=1; only integer 1/2, bool rejected
shanghai_day(value: str | datetime) -> str  # aware ISO only; canonical YYYY-MM-DD
resolve_execution_dates(policy: dict, *, decision_at, start_day=None,
                        trigger_day=None, draw_open_at=None,
                        result_available_at=None, processed_at=None) -> dict
daily_stop_reason(control: dict, *, net_cents: int, hit_count: int,
                  miss_count: int, financial_hit_count=None,
                  financial_miss_count=None, settled_count=0,
                  starts_count=0, pending_count=0, starting=False,
                  stopped_reason='') -> str
```

`resolve_execution_dates` 的 v2 返回：`admission_day`、`start_day`、`accounting_day`、`draw_open_at`、`result_available_at`、`reason`。无开奖时可完成准入日计算，但 `accounting_day=None, reason='waiting_draw_time'`；结算调用方必须等待，不得更新金额或状态。错误时间格式、未来可见时间、冲突由边界转换为明确等待／输入错误。v1 调用方继续原日期分支；不通过该辅助函数偷偷改变旧实验。

`daily_stop_reason` 输出空字符串或规范原因：`day_profit_target`、`day_loss_limit`、`daily_hit_rate_low`、`day_max_bets`、`day_max_rounds`，已有停止原因具有粘性。控制参数金额保持现有元单位输入，在唯一边界转分；新账本使用分。金融熔断必须提供金融计数，不能回退预测覆盖计数。实跑适配器可把原因映射成兼容 UI 的旧字符串，但存储必须有明确 scope/day，禁止靠 reason 后缀猜归属。

## 4. 配置与持久化

### 4.1 版本

- 规则：`daily_risk_control.execution_contract_version=2`，同时必须 `stat_date_basis='draw'`、`admission_date_basis='decision'`；v2 不接受 trigger/settlement 混搭。路由继承规则版本，override 只覆盖数值；显式不同版本拒绝。
- 实验：`risk_policy.execution_contract_version=2`；既有 `risk_policy.version=1` 仍是风险 schema 版本，两者不能混淆。
- 低层 normalize 缺省不插入 v2、不改旧字典；新建 UI/API 的“当前执行口径”入口显式补 v2。导入、续算、比较、收藏和金额重放必须携带原契约，无法确认时 v1，不自动升级。
- 普通保存不能更改已有规则／实验的契约。无事件的新草稿可以选择；有历史的规则使用专门预检／切换或新建 v2 副本。

### 4.2 v2 事实与日账

事件加法字段：`execution_contract_version INTEGER NOT NULL DEFAULT 1`、`admission_stat_date TEXT`、`accounting_stat_date TEXT`、`draw_open_at TEXT`、`result_available_at TEXT`。版本、准入日、规则配置和赔率在事件创建时冻结；开奖信息在首次可信结算时冻结。`auto_trigger_stat_date` 保留开轮归属原义，不重写旧行。

新表 `auto_trigger_risk_days`：`user_id, rule_id, route_id, contract_version, stat_date` 唯一（`route_id=0` 表示规则合计），整数分累计收益／亏损／净额、结算事件数、预测 hit/miss/refund、金融 hit/miss/refund、状态／停止原因／停止时间、`revision`。v2 读写显式使用新方法 `get_auto_trigger_risk_day(..., route_id=0, contract_version=2)`，不得落旧日账后再从新账读。

多腿金融聚合需要幂等 marker：使用已存在周期期计划身份，或新增最小 `auto_trigger_risk_groups` 表，唯一键 `(user_id, rule_id, route_id, subscription_id, period_key, contract_version)`；保存成员身份、整期净额及已归账状态。未全部确认终态不增加金融分母。普通单注／杀组三份合并事件按一个逻辑下注组计算。多个目标分别算组，规则日账合计；无法模拟同样目标数量时不声明整个规则与单份实验净额相同。

既有每日查询增加可选 `contract_version` 或独立选择适配器。历史默认查询必须依据已记录生效日期选择旧／新账；明确版本查询不能悄悄回退。API 返回 `execution_contract_version`、`stat_date_basis`、`admission_date_basis`；历史旧日可继续查看。

### 4.3 停止与周期

日停止事实：`scope='rule'|'route'`、`blocked_day`、`cause_event_id`；单轮停止另携 `runtime_run_id`。周期 session 增加 `blocked_stat_date`（可另存 stop_scope/cause ID），保持 `start_stat_date` 只表示开轮日。同日 `day_closed` 以 blocked day 判断；人工 blocked 永不因日期自动解封。

结果计入昨日且今日才到：只关闭该结果所属旧运行轮，保存昨日日停止；不得扫描关闭所有今日新轮。结果计入今日且触发今日规则日停：今日受该风险作用域覆盖的所有活跃运行轮都停止继续准入，即便昨日启动。已发腿结清，未发任务按准入许可和所有权撤销。

## 5. 执行顺序与准入

1. 同一风险范围内按期号先后处理可见的已下注结果，较早未决结果阻挡后一期。规则日风险范围含全部方案／路由；仅路由日风险使用路由范围。
2. 组内多腿／同次触发多目标允许共同建单；屏障判断不得因第一成员 pending 而挡同组剩余成员。不同期必须等待；发送不明持续占用预算。
3. 日账、聚合 marker、原轮状态和停止许可在同一事务提交。派单创建、领取和发送前检查规则、所属轮、当前准入日、风险 revision；不要依赖事务外缓存。
4. 取消待发送任务匹配准入日和作用域，不再拿开轮日替代；人工／单轮停止按原 ID 处理，不扩散。
5. 按当时的 `decision_at` 查询准入，不以目标实际开奖时间预测未来日状态。发出前越过午夜须重验当前日准入并记录实际许可；错过投单窗口按已有窗口规则放弃。
6. 网络接受无法与本地数据库原子化；已经越过发送边界的事实要结算。双跑输入必须带相同接受／拒绝／过期结果。

## 6. 实验、转换与升级路径

v2 实验将 `admit_risk` 使用的日改为决策日，结算日仍是开奖日。普通与 timed 玩法使用同样的预测可见时间、前期结果可见时间及可投窗口；固定“开奖前 40 秒”的旧研究调度属于 v1，不得只改标签。新实验在首次具备条件的可投机会运行，持续观察直到当前可投期关闭，不能用最终开奖数据回填决策机会。

新 v2 实验通过 API 保存版本、收藏、复用、新建、结果展示全链路保留。旧实验完整转换若要求 v2，返回明确 blocker `execution_contract_mismatch`，指向修改并新建 v2 实验后重跑；conditions-only 可保留，但显示不继承完整执行效果。新建规则默认 disabled，禁止测试或迁移路径隐式启用。

普通 update 对已有事件的契约改动返回 409。提供幂等 switch preview/apply（或同等维护命令）：核对 owner、inactive、无 pending/placed/sending/unconfirmed/未结腿、计划生效日、同日是否已有不同契约事件；未来自然日才可生效。保留 `effective_stat_date` 与切换审计，实际新准入前再次复核。日内带钱基线迁移不在本轮首选路径，明确拒绝而非隐式清空。

## 7. 轨迹与验收

实现本地 CLI／可调用组件，指定规则/实验和输出目录；读输入和实际事件只读，输出仅本地文件，无消息发送、无计划创建。轨迹默认 7 天、最多 50,000 条／64 MiB，以先到者为准。到限标 `incomplete` 并停止采集；结果不能显示通过。保存条件截止期、决定、金额、时间、归属、状态与原因；只保存哈希不算明细证据。

离线双跑至少大小／单双 7 日及多个午夜，再覆盖倍投、杀组、过关；输入一致时逐项差异为零。缺来源、无时区、重复、乱序、延迟、重启、局部发送、多目标和旧规则历史是必测边界。72 小时线上影子样本的工具与门槛本轮准备好，运行结果明确 pending release。

## 8. 任务拆解与所有权

顺序角色：core → repository → settlement/dispatch/cycle → lab → conversion/UI → QA → release preparation。同一代码代理可承担连续 owner，但任何时刻只一个编码代理；中央仓储修改集中于 repository owner，其余提交由该 owner 顺序集成。各波详细写集与 argv 见 `tasks.md`/`waves.json`。

每个波的 Stop Condition 包含生产写入、真实发送、未验证绿门禁；发生后立即停止该波并修复，不扩大测试或部署。用户已授权本地修改设计中的核心模块，不重复询问权限。
