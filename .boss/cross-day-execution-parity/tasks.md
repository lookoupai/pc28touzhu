# 跨日执行契约开发任务

## 摘要

- 12 项顺序任务，W1–W6；复杂度高，预计约 120–220 次工具调用。一次仅一名编码代理，根代理独立验收。
- Blast Radius：高，54 个生产／工具／测试／文档路径（以文件写集并集为准），涉及账本、任务许可和加法 schema；无依赖安装、无删除、无生产写入。
- 风险确认：核心修改已由批准设计及“那开始修改吧”授权；上级指令要求不重复询问本地可逆修改。部署与规则切换另属后续发布动作，本轮仅准备。
- 文件输出是所有权清单；共享文件串行交接，未列文件要先补清单，不能让两名 owner 同时写。

## Repo Preflight

| 项目 | 事实／证据 |
|---|---|
| Git | origin/main；生产 main 9495119 含之前已部署未提交修改；隔离基线 3f124ae，分支 codex/cross-day-execution-parity-20261203 |
| 路径 | /tmp/pc28-cross-day-parity-20261203；禁止写生产目录 |
| 工具链 | Python 3.12.3，Node v22.23.4；setuptools；无 package.json/锁文件/lint 配置 |
| CI | .github/workflows/docker-image.yml 只做镜像，无测试门禁 |
| 测试 | unittest；CJS DOM/Playwright；复用 /tmp/pc28-cycle-ui-tools/node_modules 和既有 Chromium；coverage 在 /tmp/pc28-cycle-test-tools |
| 基线 | 根代理 158 项不同模块通过；另有两个午夜断言失败且无测试 setup error（日期归账、未来日准入） |
| 契约 | daily basis 当前 trigger/settlement；lab risk schema version=1，严格字段；schema 由 initialize 加法迁移；新字段和 v2 账见 plan |
| 业务 | 上海日期、事件整数分、旧数据不重写、同组多腿、人工停止不自动恢复、最多100运行实验等既有限额保留 |
| 权限 | 现有 user_id 所有权校验与 Cookie API；不得从名称推断实验关联；无认证改造 |
| unknown | 全仓行覆盖率未知；不承诺未实际测量的性能和72h线上一致性 |

## T01 · core · W1

依赖：无；复杂度：高（T01 中）。

先红测现有 normalizer 丢失 v2 字段及非法组合；再实现 plan §3 共享纯函数与严格保留。缺省 v1 字典兼容，bool/非法时间拒绝，金融分母不可回退。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/domain/execution_calendar.py` | 创建 | 独占 | core |
| `src/pc28touzhu/domain/execution_risk.py` | 创建 | 独占 | core |
| `src/pc28touzhu/domain/rule_lab_risk.py` | 修改 | 共享、顺序交接 | core |
| `src/pc28touzhu/services/auto_trigger_service.py` | 修改 | 共享、顺序交接 | core |
| `tests/test_execution_contract.py` | 创建 | 独占 | core |

## T02 · repository · W2

依赖：T01；复杂度：高（T01 中）。

加法事件列、独立 v2 日账、组幂等、历史版本查询。无路由和路由路径均覆盖；初始化不重写旧账。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/executor/db_repository.py` | 修改 | 共享、顺序交接 | repository |
| `tests/test_execution_risk_ledger.py` | 创建 | 独占 | repository |
| `tests/test_execution_contract_migration.py` | 创建 | 独占 | repository |

## T03 · settlement · W3

依赖：T02；复杂度：高（T01 中）。

可信开奖／可见时间传递、缺失等待、规则范围按期结算和组汇总。先写 23:59 开奖／00:01 处理失败用例。中央仓储集成由 repository owner 顺序接手。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/services/platform_service.py` | 修改 | 独占 | settlement |
| `src/pc28touzhu/services/pc28_draw_service.py` | 修改 | 独占 | settlement |
| `src/pc28touzhu/services/pc28_auto_settlement_service.py` | 修改 | 共享、顺序交接 | settlement |
| `tests/test_execution_settlement_dates.py` | 创建 | 独占 | settlement |
| `tests/execution_runtime_fixture.py` | 创建 | 独占 | settlement |
| `src/pc28touzhu/executor/profit_reporting.py` | 修改 | 共享、顺序交接 | repository |
| `tests/test_execution_profit_reporting.py` | 创建 | 独占 | repository |
| `tests/test_execution_contract_migration.py` | 修改 | 共享、顺序交接 | repository |

## T04 · repository · W3

依赖：T03；复杂度：高（T01 中）。

准入日、跨方案未结屏障、同组不自阻塞、取消作用域、领取和发送前日闸。检查 _delivery_still_allowed 与 _close_finished_route_subscription_runtime_run。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/executor/db_repository.py` | 修改 | 共享、顺序交接 | repository |
| `src/pc28touzhu/services/dispatch_service.py` | 修改 | 独占 | repository |
| `src/pc28touzhu/services/auto_trigger_service.py` | 修改 | 共享、顺序交接 | repository |
| `tests/test_execution_admission.py` | 创建 | 独占 | repository |

## T05 · cycle · W3

依赖：T04；复杂度：高（T01 中）。

blocked_stat_date 贯穿收工恢复，昨日迟到不封今日新轮、今日止损覆盖昨日旧轮，保留人工停止与原轮归属。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/services/auto_trigger_cycle_service.py` | 修改 | 独占 | cycle |
| `src/pc28touzhu/services/pc28_auto_settlement_service.py` | 修改 | 共享、顺序交接 | cycle |
| `src/pc28touzhu/domain/win_streak_roll.py` | 修改 | 独占 | cycle |
| `tests/test_execution_cycle_dates.py` | 创建 | 独占 | cycle |

## T06 · lab · W4

依赖：T05；复杂度：高（T01 中）。

v2 决策日准入、开奖日归账、同可见机会调度；v1 续算保持旧调度。先固化午夜前借次日准入的红例。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/rule_lab_worker.py` | 修改 | 独占 | lab |
| `src/pc28touzhu/domain/rule_lab_entry.py` | 修改 | 独占 | lab |
| `src/pc28touzhu/domain/rule_lab_risk.py` | 修改 | 共享、顺序交接 | lab |
| `src/pc28touzhu/domain/rule_lab_staking.py` | 修改 | 独占 | lab |
| `tests/test_execution_lab_calendar.py` | 创建 | 独占 | lab |

## T07 · lab · W4

依赖：T06；复杂度：高（T01 中）。

新建边界默认当前 v2；低层 normalize 缺省仍 v1；旧重放／续算显式携带旧版本；创建并冻结新版本。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/services/rule_lab_store.py` | 修改 | 独占 | lab |
| `src/pc28touzhu/domain/rule_lab.py` | 修改 | 独占 | lab |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 独占 | lab |
| `tests/test_execution_lab_version.py` | 创建 | 独占 | lab |

## T08 · conversion · W5

依赖：T07；复杂度：高（T01 中）。

冻结快照／收藏／复制／哈希含版本；v2 新实验完整转换，旧实验版本不一致 blocker；只采条件明确差异，幂等与权限保持。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/services/rule_lab_auto_trigger.py` | 修改 | 独占 | conversion |
| `src/pc28touzhu/services/rule_lab_favorites.py` | 修改 | 独占 | conversion |
| `src/pc28touzhu/services/rule_lab_management.py` | 修改 | 独占 | conversion |
| `src/pc28touzhu/services/rule_lab_templates.py` | 修改 | 独占 | conversion |
| `tests/test_execution_conversion.py` | 创建 | 独占 | conversion |

## T09 · repository · W5

依赖：T08；复杂度：高（T01 中）。

普通保存禁止已有事件规则改版本；提供只读预检及显式 apply 维护命令，校验 inactive、无在途、将来完整日边界、同日无混版、幂等／权限。此次不对生产运行。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/executor/db_repository.py` | 修改 | 共享、顺序交接 | repository |
| `src/pc28touzhu/services/auto_trigger_service.py` | 修改 | 共享、顺序交接 | repository |
| `scripts/maintenance/switch_execution_contract.py` | 创建 | 独占 | repository |
| `tests/test_execution_contract_switch.py` | 创建 | 独占 | repository |

## T10 · frontend · W5

依赖：T09；复杂度：高（T01 中）。

新建／只改名称保存保留版本；展示开奖日／准入日及历史版本，旧实验阻止完整映射并引导新建；调用真实服务校验 payload。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/ui/auto_triggers.js` | 修改 | 独占 | frontend |
| `src/pc28touzhu/ui/rule_lab_auto_trigger.js` | 修改 | 独占 | frontend |
| `src/pc28touzhu/ui/rule_lab.js` | 修改 | 独占 | frontend |
| `tests/test_execution_contract_ui.cjs` | 创建 | 独占 | frontend |

## T11 · audit · W6

依赖：T10；复杂度：高（T01 中）。

指定对象的只读来源捕获、7天／50000条／64MiB有界轨迹；到限 incomplete；输入／配置哈希、首差异、清晰退出码；不发单不建计划。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `src/pc28touzhu/services/execution_parity_audit.py` | 创建 | 独占 | audit |
| `scripts/maintenance/audit_execution_parity.py` | 创建 | 独占 | audit |
| `tests/test_execution_parity_audit.py` | 创建 | 独占 | audit |

## T12 · qa · W6

依赖：T11；复杂度：高（T01 中）。

真实实验 worker 对真实临时实跑流程，大小单双7日逐期；倍投、杀组、过关、多路由及延迟／乱序／重启；新增核心覆盖率、页面保存与迁移演练。线上72h明确待发布。

| 文件路径 | 操作 | 写集风险 | owner |
|---|---|---|---|
| `tests/test_cross_day_execution_parity.py` | 创建 | 独占 | qa |
| `tests/cross_day_execution_fixture.py` | 创建 | 独占 | qa |
| `.boss/cross-day-execution-parity/qa-report.md` | 创建 | 独占 | qa |
| `.boss/cross-day-execution-parity/release-preparation.md` | 创建 | 独占 | qa |

## Contract Matrix

| ID | 可见承诺 | Payload / Schema | 持久化／业务 | 证据 |
|---|---|---|---|
| CM1 | 明确版本与两类日期 | execution_contract_version=2 + draw/decision；缺省v1 | JSON严格保留，旧字典不变 | test_execution_contract |
| CM2 | 延迟不改所属日 | trusted open_at / available_at | v2事件与日账；无时间不入账 | ledger/settlement_dates |
| CM3 | 高频顺序与精确停投 | admission day、risk scope、period group | 屏障、取消、领取、幂等 | admission/cycle_dates |
| CM4 | 实验与实跑相同机会 | versioned risk policy | 新准入日与可见调度；旧续算不变 | lab_calendar/lab_version |
| CM5 | 创建保存不偷换口径 | full conversion / conditions only | 来源hash、所有权、同版本新规则inactive | conversion/UI真实schema |
| CM6 | 历史查询与安全切换 | explicit version/effective day | 旧账可读，inactive+无在途，日界生效 | contract_migration/contract_switch |
| CM7 | 可查第一处分歧 | selected IDs + output + limits | 只读捕获，限容量，incomplete不可通过 | parity_audit/cross_day_execution_parity |

## 波与并行约束

W1 → W2 → W3(T03→T04→T05) → W4(T06→T07) → W5(T08→T09→T10) → W6(T11→T12)。所有组均串行。中央仓储、自动触发服务、结算服务、实验风险模块由当波 owner 交接后修改；不得并发写。

可执行 argv、红绿门禁和 Stop Condition 在 waves.json。新增测试模块先写行为断言再运行；文件／导入不存在不算红测，需先让现有 normalizer/真实路径展示错误行为。绿门禁通过后根代理复核 diff，再继续。

不扩大测试为整个互联网集成；外部发送模拟，真实临时SQLite、API/schema 和双worker路径不可省。短时离线回放不算线上观察完成。

### W3 写集补充（根代理依赖审计）

收益汇总 SQL 触发器仍按处理日记账，故 W3 同步修改 profit_reporting.py：仅 v2 使用已冻结 accounting_stat_date；旧报告不重算，触发器升级与初始化重复执行保持幂等。新增真实临时库报告日期回归。包含共享运行 fixture 后，当前并集 45 个路径。

W3 旧库迁移夹具补充：模拟删除 v2 列之前移除依赖这些列的新版收益触发器，再执行原有历史账保护断言；这是测试环境还原旧 schema，非生产删除。

W4 写集补充：rule_lab_entry.py 的可见机会/预计开奖窗口辅助逻辑由 lab owner 顺序修改，避免仅普通路径改日期而 timed 玩法继续不同口径。

W5 写集补充：API app.py 将专用版本冲突转为 409；rule_lab_service.py 在新建版本入口接受显式当前契约并保留预设版本；auto_triggers.html 补充新版日期口径选项。均在 W4 交接后由 W5 owner 顺序修改。

W5 浏览器写集补充：已有实验转换浏览器夹具显式建立 v2 样本并保留独立旧样本；test_execution_contract_browser.cjs 验证旧版提示、新建版本和规则保存真实 API 往返。既有 test_rule_lab_auto_trigger_browser.cjs 与 test_cycle_ui.cjs 仅在新建默认口径断言需要时调整，旧版回归不得删除。

W5 可见入口补充：实际新建实验使用 rule_lab_self_service.js 批量表单，因此同步声明该文件及 rule_lab_bulk.py 的显式 current_execution_contract 布尔参数转发；保留模板引用、版本和快照，缺省旧 API 行为不变。由当前 W5 owner 串行修改，并通过新浏览器用例真实预览和保存。

W6 双跑复现修复写集：根代理在真实双引擎临时库探针发现普通持续轮次重复记触发、刷新冷却，以及 v2 单轮金额风控只关闭 runtime 未收口 cycle。声明 auto_trigger_service.py、pc28_auto_settlement_service.py、db_repository.py 与两个对应执行测试模块，由 W6 owner 在 UI 完成后串行修复；只改 v2 行为，保留原轮归属和多路由独立停止。证据为本地 32 期对照，正式测试须先复现差异。

## 最终验收

W1–W6已完成；正式代码6b70ae7，最终主回归1879通过/0失败/2跳过，专项19通过；真实七日5760候选无差异。验证范围、独立审查发现及修复、历史快照跳过项见qa-report。根代理在协作执行服务连续429后接手W6实现，独立审查随后恢复并复验发现的P1；没有并发源码写入。未部署或迁移生产规则。
