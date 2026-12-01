# 架构设计 — 比较区间与实验输入长期保留

## 摘要

- 沿用原生 JS、Python WSGI、SQLite 独立实验库和唯一实验 worker；不增加运行服务、依赖或定时任务。
- 新比较先后台准备完整输入，再进入原有限队列。准备任务冻结整段截止和输入版本，所有子方案通过同一 `ArchiveSource` 回放；按现有每页最多200期、每tick约2秒断点运行，长区间不接入每日续算，也不另建90天业务分段。
- 管理员可显式开启全服务长期保留并调整目录预算。初始关闭，预算沿用当前值（生产1024 MiB）；开启只保护实验室相关来源的精简输入，关闭经确认后恢复依赖清理。
- 比较缺档校验覆盖起点前100期和整个所选范围。已归档预测不能当作无预测；可校验的现存本地缓存允许迁入版本档案，日/月汇总不能用于重建输入。
- 现有实验、完成成绩、续算系列和每日开关不迁移、不重算。新任务的完整输入保护独立于长期保留开关，暂停、排队或源库清理不会改变已冻结的样本。

## 1. 调研与选择

### 1.1 现有代码证据

| 位置 | 已确认行为 | 本次影响 |
| --- | --- | --- |
| `services/rule_lab_bulk.py::_study_selection/create_selected_study` | 只继承原始起止日期；无完整输入证明 | 增加明确区间、准备任务及预览说明 |
| `rule_lab_worker.py::_inputs` | 无continuation时直接读上游 | 新比较增加冻结档案输入上下文 |
| `rule_lab_worker.py::_history/_advance_history/_settle_pending` | 历史缓存、待结算与逐期取数分支独立 | 必须统一使用比较冻结上下文，不能仅改 `_inputs` |
| `services/rule_lab_archive.py::ArchiveSource` | 支持指定版本、截止、已验证无预测、内容哈希 | 直接复用，补充整段校验和任务保护 |
| `services/rule_lab_retention.py` | 输入只按运行依赖保留；已消费可删 | 增加长期保留来源和新比较准备/运行依赖 |
| `services/rule_lab_queue.py` | 单组逐方案、全服务最多100运行版本、公平队列 | 保留调度；准备未完成禁止子方案获得运行资格 |
| `services/rule_lab_series.py` | 已有实际完成边界和自动续算 | 只读默认区间，保持现有推进语义 |
| `RuleLabStore._connect/_require_space` | 固定构造预算影响SQLite页数和目录门禁 | 改为统一读取持久预算，避免API/worker使用不同值 |

当前源码及生产只读检查还确认：原源预测保留当前月及前两个月，开奖365天；主库清理会删除暖机预测，而实验室暂存的100期记录可能仍存在。因此“只检查上游”会误拒绝可核实的本地副本，“只看已有成绩”则会误允许缺档。

### 1.2 候选对比

| 领域 | 候选 | 取舍 |
| --- | --- | --- |
| 历史比较执行 | 直接延长日期并读主库 | 改动小，但清理与修订可能让后排方案读到不同输入；不采用 |
| 历史比较执行 | 为比较创建continuation系列，扩展90天replay段 | 可复用续算，但引入双队列管理、跨段尾结算与多子方案复杂性；本轮不采用 |
| 历史比较执行 | 完整输入准备 + 原有限队列分页回放 | 全组固定版本，复用原有风控状态和断点；采用 |
| 长期输入保存 | 提高主库保留时间 | 会改变其他项目策略，仍不提供比较固定版本；不采用 |
| 长期输入保存 | 独立对象存储/另一数据库 | 可独立扩容，但增加部署、备份与一致性成本；当前单机无需引入 |
| 长期输入保存 | 原实验库精简版本档案 + 可调预算 | 已有数据模型、压缩、哈希、覆盖和清理边界；采用 |
| 页面 | 新建独立设置页面 | 会增加导航和状态重复；不采用 |
| 页面 | 现有系统面板/比较抽屉增补 | 与已有页面操作一致，改动集中；采用 |

### 1.3 官方资料核对

2026-12-01实际读取 SQLite 官方说明：

- <https://www.sqlite.org/isolation.html>：WAL读事务看到事务起点快照；不能把跨多次API/worker页读取声称为同一上游事务快照。
- <https://www.sqlite.org/wal.html>：WAL仍只有一个写者，长读事务会影响checkpoint；采用短事务与显式版本档案，不持有覆盖一年数据的上游事务。
- <https://www.sqlite.org/pragma.html#pragma_max_page_count>：页数上限属于数据库写入限制；目录预算还必须覆盖WAL/SHM，现有目录门禁继续保留。

本轮不选择新框架、队列系统或第三方库；代码调研及官方语义足以支持上述复用决策。

## 2. 业务契约与状态机

### 2.1 比较区间

`comparison-preview`返回默认区间；有续算的来源优先用最近已确认完整完成日 `completed_through_date`，不能用 `effective_end_date` 或活动段目标。原批次完整完成但尚无series时使用原区间；未启动来源使用已配置区间并标明未验证。活动首段没有完整完成边界时使用已配置区间、明确“待验证”，不能称已经完成。

开始和结束日期均为北京时间日期。前端可以修改；保存时必须带上预览采用的明确日期，避免默认值在源继续运行后暗变。接受成对日期，拒绝倒序、不合法日期和晚于昨天的完整日；范围超过90天不拒绝，仍受真实数据与存储约束。单请求最长3660天，防止明显失控输入；此限额不作用于旧series总长度。修改日期、来源或候选使旧预览失效。

### 2.2 准备与执行

```text
保存草稿 -> pending（不自动读上游）
保存并入队/手动启动 -> collecting -> verifying -> ready -> 原队列运行 -> completed
collecting/verifying -> error 或 resource_paused
暂停/移出队列 -> 保留进度与输入，不继续准备或计算
显式重试 -> 从已有准备水位重新核对后继续
```

准备任务与比较组一同事务创建，所有子方案成绩为零。准备尚未ready时，队列行显示准备阶段，子方案不得启动。`available=true`只表示配置和容量允许保存，不表示历史已完整；页面必须说明先准备再运行。

准备分两遍：

1. **collecting**：确定真实起点、结束日后的边界证据和最终截止期，保存起点前100期及目标范围。每次最多200期，外部读取在事务外，提交检查任务revision。先用可信版本档案，补充可核验缓存或上游；只保存精简字段。
2. **verifying**：冻结最终 `archive_revision`、`cutoff_issue`、`cutoff_at` 和来源身份；从暖机首期开始以同版本逐页验证连续期号、日期边界、内容哈希、预测覆盖和时间字段，累计manifest摘要。全部通过才设ready。后续采集新增版本不能改变该任务输入。

`cutoff_at`是已确认可见输入的冻结时间，所有候选相同；选择历史结束日时，必须有结束日之后的已发布开奖或等价可靠边界证明，不能把只采到一半的日期称完整日。`cutoff_issue`是结束日内最后一条有效期号，不是创建当日最新期号。

准备进入ready后，沿用有限队列按子方案执行整个 `start_date..end_date`。200期分页与事务游标已能支持一年以上，不需要引入90天段。日期变更须新建任务，已有准备manifest不原地改口径。

### 2.3 缺失和来源优先级

- 版本档案使用可验证payload哈希与coverage；`present`必须有对应预测内容，`no_prediction`必须来自上游可靠保留范围证据，`invalid_prediction`必须确有已读取且不可用的源记录证据。
- `archive_gap`、`waiting`、内容损坏、缺少覆盖、未知缺行、来源身份变化均不能通过全段验证。返回首个问题期号/日期和原因，不缩短所选日期。
- 现存 `lab_draws/lab_predictions` 可以迁入，但必须字段可解析、预测/开奖哈希可复算、`conflict/timing_conflict`为false、issue/来源一致。来源配置由服务端控制，核对既有stream身份与当前授权来源；当前源同一期若存在且内容冲突，则阻断，不能无声任选一个。
- 缓存只有开奖没有预测时，不能产生 `no_prediction`；必须读上游或已有可信coverage。已撤回版本/`source_retracted`不能被缓存复活。迁入记录标 `origin=legacy_cache_verified`，描述为“已保存输入重放”，不声称原实验具有此前不存在的完整冻结证据。
- 同一任务可由可核验本地记录补足上游被清理的部分，最终仍写成统一版本视图再验证。日/月汇总只能辅助识别清理边界，不能生成逐期方向或时间。

### 2.4 可比较判定

新任务必须 `history.state=ready`、manifest完整、所有子方案完成、逐期输入证据一致、无未解决冲突，才能显示相对差异。现有旧组不追溯重算，但展示“旧组未经过新完整性准备校验”说明；不能通过迁移凭空标为验证成功。旧组原展示口径保持，不将其旧成绩覆盖。

## 3. 长期保存与资源

### 3.1 作用范围

全服务设置默认 `retain_history=false`。开启后覆盖实验室现存未删除批次引用的预测器（包含已完成、暂停和比较子批次），共用开奖只存一份。每个来源从实验室最早引用日期前100期开始尝试补存可核验输入，同时继续向前采集；旧缺口不会阻止新数据保存。没有实验引用的来源不自动复制。删除最后一个引用后停止新增采集，长期保留模式下已保存历史继续受保护，关闭后才回归依赖清理。

使用原worker预算推进，前向与历史补存公平交替；不新增cron、不开启任何实验计算、不改变series.capture_enabled/compute_enabled。已有实时/续算采集可复用同一stream与版本页。所有采集仍验证来源当前可见权限，不能因长期保存绕过撤销共享。

### 3.2 开关关闭

开启到关闭需要页面明确确认并传 `confirm_release=true`。只改变清理政策，不在请求里执行批量DELETE。原维护worker分批删除不再有依赖的输入；累计成绩不变。下列输入始终保护：活动/暂停/排队比较准备任务的暖机到截止范围、尚未完成的新比较manifest范围、现有series及pending依赖。

新比较完成且无后续任务依赖后，关闭模式允许其已消费全段档案被清理；界面不保证完成组永久可再次复刻。任务删除按现有有界删除流程释放准备记录和保护引用。

### 3.3 可调预算

生产默认1024 MiB，持久化后API和worker使用相同值。管理员输入整数 `budget_mib`，管理接口范围64..1048576；既有构造函数的小预算测试实例继续支持，不能在initialize时改成64或1024 MiB。

拒绝新预算使当前占用超过80%普通写入门槛，拒绝预算承诺超出当前目录占用加实际可用空间减256 MiB系统余量。该检查只代表保存时可用，不保证未来其他项目不会耗盘。每次新增采集/准备仍检查目录预算、实际剩余空间和既有80%/90%门禁。空间不足设resource_paused，不提高预算、不删除受保护档案。

预算从同一个配置解析函数读取：请求及worker tick开始刷新，`_connect(write=True)`和 `_require_space` 使用同一有效值。不能只改页面占用显示或某一个Store实例；避免递归打开连接读取配置。缺少配置时回退原构造预算。清理和只读状态仍可在空间暂停时执行。

设置保存属于解除资源暂停的控制路径，不得先按旧预算执行 `_require_space`，否则满额后无法提高预算。它只写政策与幂等收据的小事务，SQLite页上限至少允许现有已分配页及有限控制余量，且必须检查实际磁盘仍有完成该事务的空间。提高预算和确认关闭的动作不触发大批量写入或同步清理。 实现验证后控制事务余量固定为512 KiB，并要求至少2 MiB实际磁盘可用；100个长中文来源的登记与幂等回执压力测试证明原64 KiB余量不足。

## 4. 数据模型与写集

采用加法迁移，保留原表字段和所有旧行。建议集中新增 `services/rule_lab_history.py`，负责政策、准备任务、冻结来源与保留保护；具体表可用以下最小结构。

| 对象 | 关键字段与约束 |
| --- | --- |
| `lab_runtime['storage_policy']` | `{version:1,revision:int,retain_history:bool,budget_bytes:int,updated_at,updated_by}`；缺省使用旧构造预算和关闭状态 |
| `lab_history_jobs` | `id PK,study_id UNIQUE,user_id,predictor_id,source_key,source_identity,stream_id,start_date,end_date,state,revision,first_issue,through_issue,warm_first_issue,collect_after_issue,verify_after_issue,archive_revision,cutoff_at,manifest_hash,prepared_periods,verified_periods,total_periods,error,created_at,updated_at` |
| `lab_history_sources` | `predictor_id PK,stream_id,requested_start_date,cache_after_issue,source_after_issue,enabled_at,state,error,revision,updated_at`；控制长期补存/前向采集，不替代原series水位 |
| 原 `lab_input_versions/coverage` | 复用内容版本、压缩、哈希和来源身份；不新增原始模型响应 |
| 原 `lab_command_receipts` | 设置保存幂等动作`storage.policy`；比较保存沿用study.create |

`state`准备枚举为 `pending,collecting,verifying,ready,error,resource_paused`；暂停意图沿用队列state，不重复维护另一个pause布尔。worker仅处理已入队且未暂停/移出的任务。

索引：`lab_history_jobs(state,id)`、`lab_history_jobs(study_id)`；sources按predictor主键。删除比较组先标记deleting停止准备，现有删除任务清history_jobs及引用；不得级联清其他任务共享输入。

建议职责边界：

- `rule_lab_history.py`及专项tests：政策、准备状态、可信输入汇合、冻结校验、长期collector、保护范围。
- `rule_lab_bulk.py/store.py/queue.py/worker.py`：比较区间、生命周期及输入路由接入。
- `rule_lab_retention.py/storage.py`：保留保护、动态预算、空间与覆盖状态。
- `api/app.py/services/rule_lab_service.py`：新增管理接口与现有服务契约透传。
- `ui/rule_lab_self_service.js`：比较日期、准备提示、预览失效。
- `ui/rule_lab.html/js/css`：系统面板设置、准备进度和错误、队列说明。

### 4.1 并行实施的模块接口

以下为模块间Python契约，允许实现者在同一责任模块内拆私有辅助函数；跨模块命名/返回字段变更须先同步集成人员。

**history负责** `rule_lab_history.py` 和 `rule_lab_source.py`的必要有界读取辅助：

```python
init_schema(c) -> None
default_range(c, batch) -> ComparisonRange
resolve_range(c, batch, payload, *, now) -> ComparisonRange
register_study(c, study_id, user_id, batch, selected_range, *, now) -> HistoryJob
study_history(c, study_id) -> HistoryJob | None
work_context(c, batch) -> dict | None
archive_source(store, context) -> ArchiveSource
process_jobs(store, source, *, now, limit=200, deadline=None) -> dict
protected_ranges(c) -> list[dict]  # {predictor_id, first_issue, last_issue, start_date?, end_date?}
resolve_input_page(store, source, predictor_id, *, first_issue, last_issue,
                   now, expected_source_identity=None) -> dict
```

`resolve_input_page`范围最多200期，不写库；返回 `{draws,predictions,coverage,source_identity,next_issue}`。复用可信档案/缓存/上游合并规则，保留问题coverage供调用方决定记录或停止。调用方在短写事务中复查自身revision，使用原 `_save_page` 提交并推进游标。缺失开奖不能通过直接跳到返回的下一条有效记录掩盖；coverage需保留首个缺口位置。`process_jobs`负责准备生命周期及ready时写组共同cutoff，`work_context`仅返回ready manifest（`history_job_id,predictor_id,archive_revision,cutoff_issue,cutoff_at,source_key,first_issue,warm_first_issue`），无ready返回None但调度必须拦截。

**policy/storage负责** `rule_lab_history_policy.py`、`rule_lab_retention.py`、`rule_lab_storage.py`及相关tests：

```python
init_schema(c, *, default_budget_bytes) -> None
policy(c, *, default_budget_bytes) -> dict  # 内部含budget_bytes及revision
public_policy(c, *, default_budget_bytes) -> StoragePolicy
set_policy(store, user_id, payload, *, now) -> dict  # {created,storage}
history_status(store, c=None) -> HistoryStorage
process_retained_sources(store, source, *, now, limit=200, deadline=None) -> dict
retained_source_ids(c) -> set[int]
```

policy模块管理长期登记来源集合、补存/前向游标及持久开关。`process_retained_sources`仅在显式开启时执行，调用history的 `resolve_input_page` 统一来源可信规则，自己提交短事务更新long-term水位。开关关闭则无新增长期任务，但既有series采集/比较准备独立继续。保留维护从history取任务ranges，从policy取已登记且被长期保护的source_ids；两种保护取并集。

**central integration负责** store、worker、bulk、service、queue、API：

- Store初始化调用两模块 `init_schema`；在同一connection读取有效budget供写入门禁使用。
- 比较预览/创建调用range函数；创建子方案后同事务register_study；旧兼容创建入口同样注册。
- worker在每tick预算内轮流调用process_jobs/process_retained_sources，不叠加额外2秒预算；准备错误映射原组/队列error或resource_paused。队列展示history，ready前跳过该组继续调度其他组，不能阻塞队首所有任务。
- `get_work_item/get_work_batch`提供独立 `history_input` 上下文；worker的统一冻结路由同时接续算context或history_input，不能把history_input伪装成series。
- `_study`完整性判定含history ready；新组的cutoff已由准备任务固定，原队列不得覆盖；删除组清准备记录；续算接管新完成组仍走原流程和验证。

**frontend负责**前述UI文件，严格采用§5 JSON契约。后端未完成时以临时HTTPfixture验证状态，不改API权限或生产数据。

## 5. API契约

沿用前缀 `/api/platform/rule-lab`，现有管理员session鉴权；成功直接JSON payload，错误沿用 `{error:string,code:string}`，不引入新响应包装。所有GET只读。

| 方法 | 路径 | 描述 | 认证 | 请求 | 成功响应增量 | 错误 |
| --- | --- | --- | --- | --- | --- | --- |
| GET | `/batches/{id}/comparison-preview` | 原比较选项及默认日期 | 管理员session+批次所有权 | 无 | 原字段 + `range` | 401/403/404/409 |
| POST | `/studies/preview` | 配置、日期、容量预览 | 同上 | 原字段 + 可选成对`start_date,end_date` | 原字段 + `range,input_preparation` | 400/404/409/503 |
| POST | `/studies` | 保存新组及准备任务 | 同上 | 原字段 + 可选成对日期 | 原`{created,study}`；study含`history` | 400/404/409/503 |
| GET | `/studies/{id}` | 比较结果与准备进度 | 管理员session+组所有权 | 原查询参数 | 原payload的study含`history` | 401/403/404 |
| GET | `/queue` | 原队列 | 管理员session | 原参数 | 每个新组item增`history` | 原错误 |
| GET | `/storage` | 全局政策/空间/覆盖 | 管理员session | 无 | 原字段 + `policy,history,filesystem_free_bytes` | 401/403/503 |
| POST | `/storage/policy` | 显式更新开关/预算 | 管理员session | 见下 | `{created:boolean,storage:Storage}` | 400/401/403/409/503 |

日期字段省略兼容旧客户端，但服务端预览与提交必须使用相同已解析日期并参与preview_revision。旧只含source_batch_id/name/request_id的创建入口也走新准备逻辑，不能保留一个无校验旁路。

```ts
type ComparisonRange = {
  start_date: string; end_date: string;
  basis: 'completed' | 'configured';
  completed_through_date: string | null;
  partial: false;
  message: string;
};
type InputPreparation = {state:'required';message:string};
type HistoryJob = {
  state:'pending'|'collecting'|'verifying'|'ready'|'error'|'resource_paused';
  start_date:string;end_date:string;
  first_issue:string|null;through_issue:string|null;
  prepared_periods:number;verified_periods:number;total_periods:number|null;
  error:string;input_basis:'preparing'|'frozen_archive';archive_revision:number|null;
};
type StoragePolicy = {
  revision:string;retain_history:boolean;budget_mib:number;updated_at:string|null;
};
type SourceCoverage = {
  predictor_id:number;name:string;first_date:string|null;last_date:string|null;
  stored_periods:number;coverage_state:'unverified'|'partial'|'complete';error:string;
};
type HistoryStorage = {scope:string;source_count:number;sources:SourceCoverage[]};
type StoragePolicyRequest = {
  request_id:string;expected_revision:string;
  retain_history:boolean;budget_mib:number;confirm_release:boolean;
};
```

旧组没有history时返回null。覆盖列表只列当前管理员有权看到的实验引用来源名称/状态；全局source_count和目录占用可展示，不能泄露其他用户私有方案名。`complete`只在完整核对过指定连续区间时使用；仅min/max或计数只能显示unverified/partial。大来源列表限制100项并返回截断说明，或复用现有分页结构；不得无界读取全库payload。

设置POST：字段严格白名单，布尔不能接受数字/string；request_id规则沿用命令收据。同request_id同内容返回原结果，不再写revision；不同内容409。保存前复查expected_revision。true→false而confirm_release非true返回 `confirmation_required`，不修改设置。false状态保存不要求确认。

| code | HTTP | 含义 |
| --- | --- | --- |
| invalid_input | 400 | 日期/参数/预算无效 |
| confirmation_required | 409 | 关闭长期保护必须明确确认恢复清理 |
| stale_revision | 409 | 设置或预览依据已改变 |
| request_conflict | 409 | 同幂等键不同请求 |
| replay_input_unavailable | 409 | 所选区间/暖机无法证明完整 |
| archive_corrupt/archive_conflict/source_changed | 409 | 内容损坏/冲突/身份改变 |
| storage_limit | 503 | 目录预算或实际空间不足 |
| source_unavailable | 503或既有403 | 当前来源不可读或已撤销共享 |

## 6. 完整性、安全与并发

- `_history`、逐期预测、待结算开奖、暖机、`input_evidence`必须走同一个新比较manifest。可提取通用 `frozen_input_context(batch)`，来源为continuation或history_job，禁止借用continuation字段触发现有series行为。
- 新比较准备范围通过retention依赖立即保护，包括尚未转档的可信缓存；准备更新和维护删除同SQLite事务锁串行。关闭开关只能释放长期保护，不能释放任务保护。
- 共享版本输入允许多任务复用；每任务固定revision，后续修订写新版本。校验和保护必须覆盖旧版本，不能只保护“最新一条”。
- 源查询只读、每页短事务，来源身份变化中止准备。后台计算仍执行现有当前来源权限核对。
- 跨管理员保持现有批次和比较归属。全局设置明确显示影响整个实验室；修改记录操作者但不输出凭据。
- 所有新状态和游标在独立实验库中；worker重启、超时与网络丢包均可幂等续行。

## 7. 验证与交付边界

必须覆盖：初始日期与续算完成日不同；活动日不误作完整日；预览变更失效；6条归档预测缺失不得启动模拟；100期暖机缺失阻断；可信缓存补足缺失上游；缓存冲突/撤回不可复活；超过90天一次完成；所有候选冻结相同输入；暂停/重启/关闭开关不丢任务输入；长期开关默认关闭与重启持久；显式启用采集不启动实验或每日计划；空间门禁与动态预算；重复提交/并发409；管理员权限与用户隔离；旧续算、尾期结算、旧结果回归。

部署先备份独立实验库、停止实验worker和平台写者，再加法迁移并启动；不操作主库清理参数。生产验证默认开关仍关、预算仍原值、旧实验成绩/进度和series定时配置一致。未获得用户明确开启指令前，不在生产开启长期保留或更改任何每日计划。

## 8. 风险与PRD追溯

| 需求 | 章节 | 风险触发与应对 |
| --- | --- | --- |
| FR-001 | 2.1、5 | 源继续增长导致默认漂移：明确日期参与预览指纹，完整边界优先 |
| FR-002 | 2.2～2.4、6 | 缺档误作无预测：逐期coverage证明，全段准备ready前零模拟 |
| FR-003 | 2.2、6 | 长任务耗尽请求/资源：200期短事务、独立准备游标、原有限队列断点 |
| FR-004 | 3.1、4 | 漏采未来数据：相关来源独立于series开关采集；历史缺口不阻塞前向 |
| FR-005 | 3.2～3.3、5 | 关闭或磁盘紧张误删：显式关闭确认、始终保护任务依赖、空间不足暂停 |
| FR-006 | 5～6 | 多管理员并发/重试：revision+命令收据+现有归属校验 |
| FR-007 | 2.4、7 | 升级改旧账/定时：只新建任务、新字段默认关闭、逐项快照核对 |
| FR-008 | 3.3、5 | 开关启用但预算仍1GiB：明确可调持久预算，各进程下一请求/tick读同值 |

## 状态

**STATUS**: DONE
**REASON**: 已依据现有代码、官方SQLite语义及PRD确定可分工实现的日期、准备、保留和预算契约，无新增服务和未定项。
