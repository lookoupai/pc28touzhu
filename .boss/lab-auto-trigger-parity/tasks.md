# 实验转自动规则修复任务

## 摘要

- 需求来源：用户在已确认缺陷和真实规则对照后明确要求“开始设计方案开始修改”；不新增产品玩法。
- 任务共 7 组：生命周期、可选合同、资金账本、派单集成、实验转换、页面保存、独立验收。核心路径为合同 → 账本/转换 → 派单 → 验收；生命周期独立先行。
- Blast Radius：高。涉及风控、过关状态和策略 JSON，预计约 12 个生产文件及相应测试；不改依赖、认证、权限，不执行 DDL、历史回填、生产写入或服务重启。
- 风险确认：核心本地可逆代码修改已由当前用户明确授权；遵从上级指令不重复询问。部署、真实规则创建/启用、真实发送均不在本轮执行范围。
- 所有测试必须使用临时 SQLite；旧规则缺少新字段时输出及行为保持原样。任务 owner 不得修改他人写集；新增写集先更新本表。

## Repo Preflight

| 项目 | 已核实事实及证据 |
|---|---|
| Git | 当前 main；origin/HEAD 指向 origin/main；开始修改前 git status --short 为空 |
| 技术栈 | pyproject.toml；Python 标准库 WSGI/SQLite，浏览器原生 JavaScript，无需安装依赖 |
| CI | .github/workflows/docker-image.yml 仅 Docker build/push，无 lint/test 门禁；未发现其他 CI 配置 |
| 测试 | PYTHONPATH=src python3 -m unittest；DOM 使用已有 jsdom；E2E 使用已有 playwright-core 和 Chromium |
| 前端依赖 | /tmp/pc28-draw-trigger-ui-check/node_modules/jsdom；/tmp/pc28-cycle-ui-tools/node_modules/playwright-core；/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome |
| 契约 | DatabaseRepository.SCHEMA_SQL、subscription_strategy/auto_trigger_cycle normalizers、auto_trigger_service.normalize_rule_payload、rule_lab_auto_trigger 的严格 draft 字段 |
| API | /api/platform/rule-lab/auto-trigger-preview、auto-trigger-create、auto-trigger-links；Cookie 认证和现有用户归属校验 |
| 业务常量 | basis 可选；金额以分精度；杀组 3 份；roll minimum 3 元总额；max_starts 0 表示不限；结束动作 wait_condition/new_cycle/close_day |
| 迁移 | 本轮只复用已有 JSON/事件账本；禁止修改真实数据库、不可逆回填、删文件、改队列或自动部署 |
| 未知 | 无覆盖率配置证据；不承诺全仓库行覆盖率，使用行为回归和真实临时库 API 验证 |

## 任务及独占写集

### T-01 [BE] 生命周期风控同步（可立即执行）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/services/auto_trigger_cycle_service.py | 修改 | 独占，后续集成须同 owner | lifecycle | 已结束单轮回待命；日停止次日恢复；人工/迁移阻塞不自动恢复 |
| src/pc28touzhu/services/pc28_auto_settlement_service.py | 修改 | 独占 | lifecycle | 财务结算关闭与过关状态收口一致，等待所有在途腿终态 |
| tests/test_cycle_risk_parity.py | 创建 | 独占 | lifecycle | 新建/复用过关单轮止盈、杀组部分亏损止损、日风控跨日与人工停止复现 |

依赖：无；合同来自现有状态及用户确认的缺陷。先红测再最小修复，不改 db_repository、dispatch、domain。Stop：不能将单轮风控误作爆仓动作；同轮其他路由/在途单仍应归原账本；已停止手动规则不得被新日恢复。

### T-02 [BE] 可选约束合同

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/domain/subscription_strategy.py | 修改 | 独占 | contracts | hit_rate_gate.basis 与 execution_limits 严格验证/保留 |
| src/pc28touzhu/domain/win_streak_roll.py | 修改 | 独占 | contracts | 过关 normalization 保留可选约束 |
| src/pc28touzhu/domain/auto_trigger_funding.py | 创建 | 独占 | contracts | 资金约束纯验证/准入；无数据库或副作用 |
| tests/test_auto_trigger_funding.py | 创建 | 独占 | contracts | 旧值 roundtrip、金额边界、无穷值、非整分、杀组每份上限 |

依赖：口头字段合同已冻结，可与 T-01 并行。合同为 gate.basis 可选 financial/prediction，缺省不注入新 key；staking_policy.execution_limits 可选 {version:1,initial_capital:number,max_stake:number,day_transition:'carry'}。初始资本是策略预算，不代表读取或充值真实账户。equity_percent/restart/receive_delay>0 不应静默等价。

### T-03 [BE] 资金账本与熔断统计

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/executor/db_repository.py | 修改 | 共享核心，唯一 owner | ledger | 基于既有事件在规则/方案/路由作用域求预算与预占；显式 financial gate 从结算事实求计数 |
| tests/test_auto_trigger_funded_ledger.py | 创建 | 独占 | ledger | 幂等、并发、预占、退本/取消、归属与旧规则兼容 |

依赖：T-02。统计应从既有事实派生，不能把预测统计列改写成资金胜负列；旧无 basis 行为保持。Stop：产生重复扣款、自动补本金、跨路由余额污染或历史归属不明时不得继续。

### T-04 [BE] 派单约束集成

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/services/dispatch_service.py | 修改 | 共享核心，唯一 owner | dispatch | 开单事务检查可用预算/每份上限；未发单不消耗额度；上限闭轮 |
| tests/test_auto_trigger_funded_dispatch.py | 创建 | 独占 | dispatch | 均注/倍投/过关及杀组不足本金、超过上限、在途单回收 |

依赖：T-02、T-03；需要生命周期补接口时交 T-01 owner，禁止自行修改其文件。Stop：任一真实数据库写入或资金准入仅在预览生效，停止集成并修复。

### T-05 [BE] 实验转换完整映射

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/services/rule_lab_auto_trigger.py | 修改 | 独占 | promotion | entry 映射 condition_schedule；日次数取正上限最小值；新规则 financial basis；有限预算映射 |
| src/pc28touzhu/services/auto_trigger_service.py | 修改 | 共享核心，唯一 owner | promotion | 可选字段保存/更新契约；禁止旧编辑丢失约束 |
| tests/test_rule_lab_auto_trigger_parity.py | 创建 | 独占 | promotion | 样本 83/2350 预览→创建→读取；样本 17 兼容；仍不支持配置 blocker |

依赖：T-02；可与 T-03 并行。完整运行验收依赖 T-04。时段与信号有效期可映射现有能力；日次数取 entry 与 risk 正数上限 min；不得把仅采用条件模式当完整迁移。

### T-06 [FE] 预览展示与编辑保留

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/ui/rule_lab_auto_trigger.js | 修改 | 独占 | frontend | 展示时段、日次数、单注/总额、预算、上限、口径与未支持项 |
| src/pc28touzhu/ui/auto_triggers.js | 修改 | 独占 | frontend | 编辑 payload 保留 basis/execution_limits 与现有契约 |
| tests/test_rule_lab_auto_trigger_parity_ui.cjs | 创建 | 独占 | frontend | 预览、编辑保存、条件仅采用切换、失效预览与金额展示 |

依赖：T-02 字段合同及 UI 规范；可与后端在不同写集并行。真实浏览器回归依赖 T-05。Stop：保存新规则丢约束或旧规则注入新字段。

### T-07 [QA] 独立行为验收

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| .boss/lab-auto-trigger-parity/qa-report.md | 创建 | 独占 | qa | 记录实际命令/退出码/通过失败跳过；无虚构覆盖率 |

依赖：T-01 至 T-06 完成；根代理运行绿门禁再次验证。已有独立 API、临时 SQLite、DOM 和浏览器测试覆盖验收路径，不重复增加同构测试。只用临时库、模拟外部数据；无真实发送。

## 并行安全组及 Evidence Waves

| Wave | 并行安全组 | 前置条件 | 红测与绿门禁 | Stop Condition |
|---|---|---|---|---|
| W1 生命周期 | T-01 | 已有缺陷复现 | waves.json 中 W1 命令 | 未能正确等待/闭轮，人工停止被解封 |
| W2 可选合同 | T-02，可与 W1 并行 | 字段合同冻结 | waves.json 中 W2 命令 | 缺省旧 JSON 改变、错误输入静默忽略 |
| W3 账本及转换 | T-03 + T-05 + T-06 | W2 通过，写集不重叠 | 各自红→绿 | 事件统计或预算非原子；等价声明不成立 |
| W4 派单集成 | T-04；生命周期补丁只由 lifecycle owner 顺序集成 | W1/W3 通过 | 资金准入与关闭回放 | 新增无约束派单或在途状态污染 |
| W5 验收 | T-07 + 根代理验证 | W4/页面完成 | 完整样本/API/DOM/原有回归 | 任一新失败不得部署或宣称完成 |

每个 Wave 的可执行 argv、Contract Matrix 行和状态存于 waves.json。允许在不同 wave 的独立任务并行开发，但其依赖门禁必须通过后才集成；同文件永不并行。

## Contract Matrix

| ID | 用户承诺 | UI / Copy | Client Payload | Server Schema | Persistence | Business Rule | Test Evidence |
|---|---|---|---|---|---|---|---|
| CM-1 | 单轮风控后能等待新条件开轮 | 单轮已结束 | 原字段 | 现有状态枚举 | route run + cycle/session | 不调用 on_bust 代替风控结束 | test_cycle_risk_parity |
| CM-2 | 日风控只停当日 | 当日停止 | 原字段 | 现有原因枚举 | 原规则日状态 | 新日且无在途方恢复，人工/迁移不恢复 | test_cycle_risk_parity |
| CM-3 | 旧规则口径不变，新实验熔断等价 | 明确资金盈亏口径 | gate.basis 可选 | financial/prediction | 现有 risk JSON | financial 的 hit/miss 从净额事实求，refund排除 | test_auto_trigger_funded_ledger |
| CM-4 | 预算和每份上限真正限制派单 | 策略预算/每份上限 | execution_limits 可选 | v1 finite/carry | 策略/路由 JSON + 现有事件 | 已结算净额与预占作用域隔离 | test_auto_trigger_funding/test_auto_trigger_funded_dispatch |
| CM-5 | 凌晨限定每日一轮 | 00:00–00:59，每日最多1次 | 原 origin/draft | condition_schedule + cycle | rule JSON + quota ledger | 窗外不开轮；次数不遗漏、不重复占用 | test_rule_lab_auto_trigger_parity |
| CM-6 | 保存/复用保留新约束 | 展示已采用设置 | 原表单新增可选嵌套键 | 兼容旧严格draft | provenance + rule routes | 不修改共享方案或其他规则 | test_rule_lab_auto_trigger_parity_ui |
| CM-7 | 不能等价时明确阻止 | 不支持项原因 | 原请求 | blockers | 无写入 | equity_percent/restart/delay等不伪装等价 | test_rule_lab_auto_trigger_parity |
| CM-8 | 权限/幂等及规则17回归 | 保存为未启用 | 原revision/request_id | 原认证契约 | 原事务receipt | 无真实创建，重复请求只一条 | test_rule_lab_auto_trigger_qa/test_rule_lab_auto_trigger_reuse |

## 当前状态

W1–W5 验收通过，实际命令和结果见 qa-report.md。未执行生产写入、真实发送或部署。
