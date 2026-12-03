# 实施计划

## 摘要

- 两库同事务保存有界白名单事实，默认无会话即关闭。
- 五个模块按 W1–W5 串行：存储、采集、配对查询、界面、限时试跑。
- 采集开关与规则状态、下注状态、独立试跑截止时间互不混用。
- 完整性优先；时间差、业务差异、发送状态分别呈现，首差异能定位逐期事实。
- 不新增依赖或外部调度；保留现有 256 MiB/1 核 worker 与 results_only 策略。

## 1. 实施策略

### 1.1 整体思路

先提供默认关闭的 additive persistence 和快路径，再挂接当前执行事实，最后提供 owner API/UI。真实配对必须由选定 live 实验完整生成 v2 规则，有有效 provenance 且当前配置无差异。首版限定大小/单双、单订阅/单路由/单目标；其他组合返回明确 unsupported，不降低证明要求。

### 1.2 原则与约束

录制不创建、激活、暂停规则；不调用发送器；不改变实验历史策略。配置/源身份变化、容量满、单侧丢失、采集错误、未解决结算均不能得到 pass。任一实际 HTTP/发送环节仍由原系统负责。

### 1.3 前置条件

隔离工作树已创建；现有 tests/浏览器已可用；用户授权默认关闭上线。真实 pilot 的 target/赔率待定，开发和测试使用临时库及测试目标。

## 2. 模块划分

| 模块 | 职责 | 依赖 | 复杂度 |
|---|---|---|---|
| M-01 | 同库 session/event 存储、白名单、去重、预算、保留 | 无 | 高 |
| M-02 | 实验与执行事实挂点、原事务回滚、故障标志 | M-01 | 高 |
| M-03 | 配对验证/两阶段启停、逐期比较、分页/导出 | M-01/02 | 高 |
| M-04 | 默认关闭开关、状态、详情、首差异、导出 | M-03 | 中 |
| M-05 | 独立限时试跑 lease、入场和发送门禁 | M-03 | 中 |

依赖：M-01 → M-02 → M-03 → M-04 → M-05。仅一个代码 owner，root 独立复核。

## 3. 里程碑计划

| 波次 | 交付物 | 验收 |
|---|---|---|
| W1 | 两库加法 schema 与共享写入契约 | 事务回滚、去重、全局预算、TTL、无秘密 |
| W2 | 真实路径事件 | off/on 业务结果等价，拒绝/未匹配/尝试/结算均可见 |
| W3 | 配对服务/API | owner、幂等、半启动、漂移、缺侧、首差异、流式导出 |
| W4 | 可操作界面 | 真临时 API 浏览器验证，默认关闭、明确开启/关闭反馈 |
| W5 | 独立试跑到期 | 过期拒绝新入场/未发送，已有发送可回执结算 |

## 4. 技术方案细节

### 4.1 数据模型与存储契约

两库均创建 `execution_observation_sessions` 和 `execution_observation_events`，由共用 schema helper 初始化，热路径不建表。session UUID 为字符串主键。

Session 必要字段：`id,user_id,batch_id,experiment_id,rule_id,subscription_id,route_id,metric,side,config_hash,source_hash,config_json,state,started_at,ends_at,expires_at,prepared_until,created_at,updated_at,incomplete_reason,row_count,byte_count,last_observed_at,last_issue_no`。`side=lab|rule`；`state=pending|active|draining|completed|stopped|incomplete`。窗口结束停止新候选，已有候选可补回执/结算到保留到期；未终结展示 draining/不完整。手动关闭变 stopped，并明确“提前停止，未完成预定窗口”。

Event 必要字段：`id,session_id,event_key,issue_no,phase,observed_at,occurred_at,payload_json,payload_bytes,created_at,expires_at`；唯一 `(session_id,event_key)`，索引 `(session_id,issue_no,id)`、`expires_at`。`phase=candidate|admission|delivery|settlement|coverage|integrity`。重复轮询只在白名单事实有变化时追加，不能每 tick 写同一行。

`payload_json` 严格按 phase 逐字段构造：源公开 predictor/issue/metric、published/observed/available 时间、条件值/是否命中、前一期 cutoff、下注方向/计划 legs/整数分、入场/结算日、风险/资金只取必要的整数和状态、日止盈止损/停止原因、内部 job/event ID、attempt_no、reported/effective delivery status、late/ignored/duplicate flags、结果/净额。绝不序列化整个 repository 对象、raw_result、source config、请求体、凭据、chat_id、message_text、远端 message ID 或自由文本 exception。

统一函数契约（实现可补参数，不改变含义）：`initialize(conn)`；`append_event(conn,session_id,event_key,issue_no,phase,observed_at,occurred_at,payload)`；`mark_incomplete(conn,session_id,reason,now)`；`prune(conn,now,limit=500)`。append 只使用 caller conn、不 commit、不跨库。业务事务回滚时审计也回滚。审计局部异常仅撤销审计 SAVEPOINT并标不完整，不能改业务返回；仅捕获明确的序列化/SQLite审计写入错误。

总预算：每库所有未过期事件合计 25,000 行及 32 MiB UTF-8 JSON 编码字节，两库总计 50,000/64 MiB；单 payload 上限 8 KiB。该字节是事件编码预算，SQLite 页/索引/WAL占用另在 QA 测量，不将二者混称。最多4个 pending/active/draining 会话，元数据最多64个未过期会话；满额拒绝新开而不删未过期证据。统一`expires_at=ends_at+7天`，即采集窗口结束后保留7天，以免最长7天采集结束时最早证据已过期；提前停止不动态延长保留。会话元数据同expiry，查询过期证据明确 incomplete。现有 worker每轮最多清500行；不得 VACUUM 或增资源。原 results_only 仍照常删 lab_decisions，审计事实不依赖该表保留。

### 4.2 配对与 API 契约

沿用实验室管理员+owner权限，端点前缀 `/api/platform/rule-lab/execution-observations`。

| 方法/后缀 | 请求 | 返回 |
|---|---|---|
| GET 空 | 可选 batch_id、experiment_id，limit≤50 | 自有会话，默认enabled=false，限制值 |
| POST 空 | `{batch_id,experiment_id,rule_id,duration_days:3,request_id}`，duration 1–7整数 | 201新建/200幂等；session+paired状态；不激活业务 |
| GET `/{uuid}` | cursor、limit≤200 | 配置白名单、两侧进度、complete/incomplete、首差异、按期分页事实 |
| POST `/{uuid}/stop` | `{}` | 幂等停止新采集；保留已有回执、明细及独立lease |
| GET `/{uuid}/export.jsonl` | 无 | 白名单流式 JSONL，metadata/逐期/结论；不静默截断 |

错误沿用 `{code,error}`，401未登录、403非管理员、404非owner或不存在、409不完整配对/配置冲突/并发满、400字段/时长/UUID无效。禁止任意额外字段。

创建时验证实验 live、v2、metric、原生成记录 source IDs、完整 adoption、单路由有效配置与结算相等。允许全新空 live/paused 实验与 inactive 规则先配对采集，再由用户启动双方；不要求先active。首版要求实验processed=0、无pending/既有资金事件，规则侧亦无既有资金/执行事件；已有运行状态若没有显式初始基线则拒绝配对，不能声称从零一致。双方同一开始时刻/起始候选边界写入session；在配对完成前发生业务事件必须标incomplete，不把中途接入隐藏掉。规则/订阅/源/目标 active 等运行前提在只读预检展示，不能自动修改。稳定配置 hash不含轮次运行状态或名称，包含条件/风险/资金/时窗/赔率/方向/目标身份摘要/源身份。只改名称不使证据失效，实际语义变化使会话 incomplete。

两阶段：平台以 `(user_id,request_id)` 保留相同参数哈希的 pending → 实验库创建相同UUID/hash pending → 两侧填相同启动/结束时间并激活。任何中断保留 pending/不完整，不虚报 active；API幂等重试补齐未启动的配对；超过prepared_until或一侧已观察而另一侧未就绪标 incomplete。无法跨库原子提交，必须在服务视图同时检查两侧状态/hash/水位。采集线程只读本库session；无跨库热路径。

### 4.3 前端变更

实验详情“配对执行对账”默认未开启，选择已有由本实验完整生成规则，显示3天默认/最长7天、只观察说明、当前源/赔率匹配结果。开启、停止分别显示成功/失败；非支持组合说明原因。详情显示双方候选/执行接受/远端受理/结算数，采集缺口，首个业务差异，真实时间差；“运行中/已结束/提前停止/证据不完整”不混作通过。导出沿用登录同源接口。无需图表。

### 4.4 比较与限时试跑

比较以 `(session,issue,metric)` 候选并集，保存多次evaluation事实但用最终入场和结算状态作比较；缺一侧必须呈现缺口。比较方向/legs/金额、入场日/结算日/净额/停止原因和资金/风控日快照；条件用`condition_evaluated`区分“真实未评价”与“采集缺失”，仅在双方本期均评价时比较条件值，续轮不重新运行策略、不复制上轮条件。cutoff保留本次真实输入，缺失不推算为issue-1。真实 `decision_at` 等全部保留并另列时间差，不因一般调度延迟自动将业务相同写成完全同刻。一侧发送失败/拒绝/未确认导致业务结算差异要列出；实验无远端发送事实，不能补造发送成功。规则侧`transport_status`与`acceptance_status`分开，legacy的delivered只证明消息送达，受理为unknown；详情与导出必须显示该证据范围。

`comparison_status=collecting|equal_so_far|different|incomplete|equal`，`equal` 仅窗口已结束、两侧健康覆盖完整、无未决、语义相同；时间比较单列 `timing_difference_count`。结果不得升级为“实盘证明永远一致”。源缺期、断线、暂停和丢一侧记录不允许equal。

试跑 lease 独立平台表 `execution_trial_leases`：`rule_id,user_id,run_until,created_at,updated_at`，无记录即无限制。独立 POST `/{uuid}/trial` 请求 `{run_until}`（将来且不超过7天）只给该已验证v2单规则设截止，不激活它；GET详情显示截止。设置lease不取决于captureenabled，stop/delete采集不删除lease。到期检查位于新轮入口及v2统一execution_admission，后者已供派单、领取/发送前复核调用；返回明确trial_expired。已发/未确认继续接收回执和结算，禁止自动重试新发送。不得用删除session使lease失效，不得声称capture窗口到期会自动停规则。真实pilot启用与lease配置由root在用户选择目标后执行。

## 5. 风险应对

R1由M-03双侧状态/幂等/超时处理；R2由M-01/02事务回滚与注入故障测试；R3/4由M-02/03候选水位/真实时间/首差异覆盖；R5由M-01预算TTL及QA资源测量；R6由M-05独立截止门禁；R7由M-03指纹和漂移检测。停滞/重启无法确认连续性时保守不完整。

## 6. 测试策略

unittest验证事务、SQLite两库集成、真实worker/dispatch/receipt/settlement路径及权限；CJS验证UI状态和payload；现有Playwright/Chromium验证真实临时服务，不接外部网络。每波先新增行为失败测试，再实现。复用已有cross-day fixture，验证跨午夜与late callback；off/on对相同业务表快照一致，只有审计表不同。所有边界使用临时DB。

## 7. 部署与回滚

root完成每波独立绿门禁；最终完整Python/CJS回归、浏览器、编译/包构建、受限资源测量。默认无session、无lease，已有14条v1规则保持原样。备份/构建/发布按仓库现有流程，由root执行已授权部署，不新增外部调度。回滚代码保留加法审计表；有lease的真实试跑必须先确认旧代码仍受控停用或先停止该pilot，不能回滚掉截止门禁后留活跃规则。

## 8. 任务拆解指引

每波单代码owner，root只读审查和运行独立门禁。任务和准确写集见tasks.md，机器执行命令见waves.json。真实pilot属于末尾受用户目标选择约束的操作，不阻塞W1–W5。新增源码路径只有共享观测模块、协调服务和UI模块；不建立通用事件总线或额外worker。
