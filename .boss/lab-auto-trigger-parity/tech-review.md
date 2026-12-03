# 实验转自动规则技术评审

## 摘要

- 结论：按本文约束有条件通过；可开始生命周期和可选合同的独立红测与修复。
- 已有均注金额风控有实际运行证据，本轮复用其判断，不重写结算规则或报表。
- 核心风险是同一财务事实在周期/账本/派单/编辑页面被不同解释；要求约束单一化、归属隔离、事务准入与旧 JSON 缺省兼容。
- 不新增框架、依赖或数据库列；不执行生产库写入、服务重启、规则启用、真实发送或部署。

## 1. 评审输入及证据

输入来自用户完整会话及根代理与 Architect 已确认的字段合同。设计来源不是推测新的业务需求：用户先要求核查，确认问题后要求开始设计并修改。

代码证据：

- `rule_lab_auto_trigger._new_strategy` 当前拦截所有 entry，忽略有限资本和上限；`_lab_daily_starts` 只读取 risk.max_rounds。
- `pc28_auto_settlement_service._resolve_pending_win_streak_cycles` 只处理父 run 的 stopped，不处理单轮金融关闭，导致 cycle 仍 running。
- `auto_trigger_cycle_service.finish_roll_session` 把非 cycle_* 的停止理由归为 blocked，造成日止盈/止损跨日仍阻塞。
- `rule_lab_risk.settle_risk` 使用资金结果计数；实盘 `_prediction_stat_result` 优先使用方向覆盖。二者需要显式 basis，而非改变旧报表。
- `auto_trigger_service` 已具备 condition_schedule、weekdays、窗口、信号年龄和窗口前信号校验；可以直接映射，不应另写调度器。
- 规则 17 来源快照无偏移；历史三轮分别 +10.89 止盈、-10 止损、-1 命中率熔断。日计数 3 hit/17 miss/5 refund，在有效 20 笔上计算 15% 后停止，证明现有普通均注关键路径有效。

## 2. 技术选择审查

| 决策 | 选用 | 未选方案及原因 |
|---|---|---|
| 生命周期 | 原风控事实驱动过关收口 | 第二套止盈止损引擎会再次出现阈值/优先级漂移 |
| 资金预算 | 可选 execution_limits + 既有持久事件派生账户 | 新余额表/DDL需迁移和双写一致性，超出必要范围 |
| 熔断 | 可选 basis，financial 从原始已结算净额聚合 | 直接改 hit_count 会改历史报表及规则17口径 |
| 时段 | 原 condition_schedule 合同 | 绕过blocker但仍condition模式会使窗口外开轮 |
| 前端 | 既有表单增补摘要与保留字段 | 新管理页不能解决原编辑路径丢约束 |

## 3. 必须满足的实施约束

| 风险 | 等级 | 触发条件 | 必须措施 |
|---|---|---|---|
| 单轮金融停止被当作爆仓 | Blocker | 关闭原因非自然 target/bust | 独立识别金融结束；等待条件或按日停止，不调用用户on_bust来覆盖 |
| 人工/迁移停止被跨日恢复 | Blocker | 将所有blocked视为日止损 | 只恢复有明确日风控证据、日期已变且无在途单的会话 |
| 二次派单突破预算 | Blocker | 准入与写event不在同事务 | SQLite现有BEGIN IMMEDIATE内读取与预占；重试用原event而非重复扣款 |
| 不确定发送释放本金 | Blocker | event看似void但job仍sending/unconfirmed | 用已存在的终态证明；不确定单持续占用预算，不能按过期时间猜测未发送 |
| 资金跨规则/路由污染 | Blocker | 只按subscription汇总或混入手动event | 以user+rule+subscription+route限定；杀组三份同一event总额只算一次 |
| basis只在结算使用 | Major | 触发前/恢复时用另一计数 | 同步覆盖_apply日风控、mark低命中兜底、preview/present及resume校验 |
| 编辑丢失新字段 | Blocker | JS重建gate或后端normalizer投影 | UI与服务端均保留显式basis和execution_limits；旧无字段仍无字段 |
| 存量结果悄悄变化 | Blocker | 全局默认注入financial或自动重设本金 | 无basis保持旧行为，无execution_limits保持旧行为；无回填 |
| 超范围配置悄悄降级 | Major | restart/equity/delay不支持 | preview返回明确blockers；不能创建声称完整等价的规则 |

上表作为绿门禁条件，不代表要暂停向用户重新请示。用户已明确授权本轮核心代码修复；生产执行未获授权也不是本轮必要步骤。

## 4. 合同与页面一致性

- `hit_rate_gate.basis` 仅显式提供时输出，枚举 financial/prediction；不改变既有入场预测连中或过关盈利关数的定义。
- `staking_policy.execution_limits` 是版本1对象，包含策略初始预算、每份金额上限、carry；杀组校验每份为总额除3。
- 新完整实验转换映射 financial 熔断口径；条件仅采用模式保持已有方案设置，并明确不同。
- 新限制必须在派单前执行；当前不存在的 equity_percent/restart/receive_delay>0 支持不作承诺。
- 实验83/2350须形成 condition_schedule、上海时区、00:00≤开轮时间<00:59、每日与窗口最多一次、chain三关、达标/爆仓当天收工、有限预算1000、每份上限500。
- 窗口仅限制开新轮；进入的轮次按既有轮内规则完成，不能在窗口结束时抹掉在途单。

## 5. 放行与测试要求

生命周期可独立先行；可选字段合同可与其并行。账本、转换、页面等待合同绿门禁后集成；派单等待账本API及周期收口接口后集成。

需要保留红测证据：过关单轮停止卡住、次日日风控阻塞、杀组部分退本gate差异、上限下一注超额、entry每日次数丢失。所有测试使用临时数据库及固定时间，不调用真实发送或读取真实账号配置。

通过条件：已有相关测试保持绿；新样本从preview/create到派单/结算/次日开轮通过；同时覆盖拒绝重复请求、预算预占、特殊退本、历史/其他路由隔离、旧表单保存保留新约束。未有实际命令/退出码不得声明通过。

## 6. 评审状态

**STATUS**: DONE_WITH_CONCERNS

**REASON**: 方案可实施；上述核心状态、金额与兼容性风险均转为任务门禁，最终放行以隔离运行证据为准。
