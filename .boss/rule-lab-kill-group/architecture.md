# 杀组实验室架构

## 摘要

- 保留Python纯领域函数、SQLite原子状态、原生JS现有抽屉；新增杀组域适配和开轮时段纯函数，不调用实盘派单生命周期。
- 新配置利用已经完整参与身份/复制/续算的staking_policy JSON，杀组增加play_type、selection和entry。三个模块仍分别处理方向、开轮、资金。
- 一期一个决策/资金预占/汇总结果，内部冻结三笔；特殊退本整组净亏合法，只按净盈亏推进。
- 新预测时间元数据采用可空增量列，旧输入hash及经济计算不变；旧存档没有抓取时间时明确按现有入库时间解释。
- 所有旧配置不增加默认字段、不重写原身份，新增配置与最近结算依据有界保存。

## 调研与选择

|决策|候选A|候选B|选择及依据|
|---|---|---|---|
|结算|另写三笔收益公式|复用resolve_pc28_group_settlement|B，既有跨项目16万余组合案例已核对；保留逐笔舍入与特殊退本。|
|资金状态|实盘完整生命周期|实验室有限账本加组注单位|B，实盘可能续轮注资，不应隐式写入有限账户。纯金额/净利规则做逐期对齐。|
|持久配置|新批次独立列遍历复制链|已有策略JSON下的正交子配置|B，所有身份、收藏、队列、续算已冻结此JSON；单独模块校验selection/entry，减少遗漏字段。|
|决策事件|始终封盘前40秒|来源可用、上一开奖/结算可用与窗口共同限定的最早时刻|B仅用于新杀组，才能区分窗前信号和窗口尾部；旧回放时点不变。|
|界面|独立玩法页面|原创建/资金抽屉按玩法展开|B，保持现有队列与结果流程、无需新路由。|

调研来源：domain/pc28_group_play.py、roll_play.py、settlement_rules.py，AITradingSimulator/services/pc28_simulation_schedule.py和pc28_roll_simulator.py，现有规则12/14脱敏配置。没有新增第三方库，技术选型不涉及外部框架迁移。

## 契约

所有路径沿现有管理员认证及RuleLabError的code/message与HTTP语义。

|方法/路径|请求增量|成功响应增量|失败|
|---|---|---|---|
|GET /api/platform/rule-lab/options|无|metrics含kill_group；四套可选赔率；staking含金额/开轮说明|401/403/503|
|POST /api/platform/rule-lab/batches及现有批次编辑|metric=kill_group，staking_policy如下；可选settlement_rule_ids:string[1..2]|原batch+冻结配置|400 invalid_input；409 stale_revision/capacity|
|POST /api/platform/rule-lab/batches/preview、/batches/bulk|metric_configs项目可选settlement_rule_ids；仍使用共同staking_policy|批次预览包含完整资金及组注诊断|原权限、容量、幂等冲突|
|POST /api/platform/rule-lab/staking-preview|原请求+杀组metric与policy|diagnostics含实际三笔情景，策略路径和金额单位|400/403/404|
|POST 现有staking-study预览/创建|来源冻结selection/entry，候选仍按原资金接口|均注基准及候选保留杀组执行语义|原权限、过期预览、幂等|

杀组资金配置：version=2；play_type='kill_group'由metric验证和规范化；selection={mode:'follow'|'fixed'|'filter',value?:'大单'|'大双'|'小单'|'小双'}；entry={enabled:boolean,windows:[{start:'HH:MM',end:'HH:MM'|'24:00'}],weekdays:[1..7],allow_pre_window_signal:boolean,signal_max_age_seconds:1..86400,receive_delay_seconds:0..3600,max_starts_per_window:0..1000,max_starts_per_day:0..1000}。disabled仅规范为{enabled:false}。时段1..24，排序去重，拒绝重叠。旧玩法拒绝杀组专有配置。新杀组不允许无资金/旧版本绕过。

max_stake为每组合上限；stake_cents固定/倍投为每组合基础额，过关为本轮拨款。planned/reserved/stats中的stake_cents统一为整组实际支出。倍投先对每笔计算生产round口径再×3；过关floor(raw_cents/300)×300；计划上限与本金检查全组原子拒绝。

result_type为hit/net>0、refund/net=0、miss/-stake<=net<0；单玩法旧约束保留。direction_hit独立取开奖号码是否在三组合集合；group_settlement保留三笔。冻结decision的staking_context包含组注集合与金额；重结算检查一致。最近一笔结算摘要写入杀组runtime（最多3笔），不新增永久逐期日志。skipped还原预占前runtime和配额。

## 回放与准入

新增rule_lab_entry.py负责时段规范化、候选时间与开轮配额。runtime仅保留当前配额日及最多24窗计数、最近事件/结算可用时刻。worker按杀组来源组合派生方向，读取历史以候选决策时刻build_features，再检查条件。已在途先按现有事件顺序结算，候选不得早于该笔真正可用的结算时刻。未开始时检查窗口/星期/源信号发布时间/有效期/每日每窗次数；活动轮绕过开轮门控，仍检查封盘、资金和日风控；new_cycle绕过条件和冷却但保留开轮门控。跨日重开先结清pending再关闭旧轮。

entry计数在admit_staking确认风险+资金准入后更新并与决策同事务保存。纯worker预选不能代替store最终准入。冻结上下文包含候选window及发布时间，store重新验证避免绕过。推迟发布或抓取的输入不得在之前决策使用。

## 输入、身份与兼容

新可空预测external_fetched_at列保存源时间；来源没有该列则空。旧input_hash不加入新默认字段，旧经济回放不改时间判定；新杀组用max(created_at,external_fetched_at)判可用、external_fetched_at或created_at判发布。archive payload与history明确传递字段，缺字段按入库时间。新增时序证据仅参与新杀组比较证明，旧证据形状保持。

METRICS/VALUES扩展kill_group。条件预测命中为来源派生覆盖；每个排除方向的draw_streak/absence按集合成员计算，避免使用二元反向归一化。旧build_experiments默认两套OK，杀组默认两套彩28；显式选择最多两套，冻结快照。所有复制路径保留定义中的赔率，无运行时替换。

## 风险和门禁

金额单位错配→三笔合计、特殊退本和实盘kernel逐期对齐；历史窗口前视→时间边界/迟到/窗前发布测试；新JSON在比较时丢失→收藏/对照/编辑/续算/CSV回归；新输入字段改写旧hash→生产副本原列指纹及旧经济golden；资源增长→有界预览、最多24窗、专项性能对照。最终全量Python、既有UI与新增真实API/浏览器、生产副本增量迁移都通过才发布。

**STATUS**: DONE
