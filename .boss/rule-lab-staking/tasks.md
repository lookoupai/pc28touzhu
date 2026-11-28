---
type: tasks
outputFor: [frontend, backend, qa]
dependencies: [prd, architecture, ui-spec, tech-review, plan]
---

# 资金策略开发任务规格

> 执行更新：用户随后明确要求不再安排子代理；W3及后续由root独立完成。以下角色/并发安排保留为原计划记录，实际执行以此更新为准。


## 摘要

- 共 17 个任务，W1→W2→W3(M1验收)→W4(M2)→W5；复杂度高，预计约 133 次有效工具调用，实际按证据推进。
- **Blast Radius：高**，计划涉及 46 个代码/测试/交付文件，包含模拟数据模型、worker事务、API和页面；无依赖清单、锁文件或部署配置修改。
- **风险确认触发项**：多文件与加法迁移。用户已明确授权“设计方案，并按计划执行”，必要隔离开发/副本迁移在授权范围内；不因此再次问许可。真实生产操作由root在最终门禁后执行。
- **并发限制**：最多主代理＋一名子代理，全部产品写集由implementer串行；禁止再派子代理或并行写中央文件。
- 新行为必须先写可失败的真实行为用例，再实现；既有golden/副本不可覆写以适配新代码。

## 0. Repo Preflight

| 事实 | 已核对结果 | 证据 |
| --- | --- | --- |
| 分支 | 生产main基线c4396d1，隔离feat/rule-lab-staking | root git status/worktree；开始仅本feature文档未跟踪 |
| CI | 仅Docker镜像build/push，未跑测试 | .github/workflows/docker-image.yml |
| 工具链 | Python/stdlib unittest、SQLite、WSGI；原生JS无package.json，无安装命令 | pyproject.toml、tests、src/pc28touzhu/api/app.py |
| 测试 | Python临时库/API；jsdom与真实Chromium | /tmp/pc28-draw-trigger-ui-check/node_modules/jsdom；/tmp/pc28-cycle-ui-tools/node_modules/playwright-core；/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome |
| 契约 | 显式Python归一化/SQLite，路由集中app._dispatch_rule_lab | architecture §4/5 与对应src |
| 访问 | 管理员Cookie session＋对象user_id隔离，来源只读 | api/app.py、RuleLabStore._owned、source |
| 常量 | 2000版本/100运行/80批次；资金新限额和枚举见架构 | rule_lab_store.py、architecture4.2 |
| 生产只读基线 | schema8，53批次/1780版本、9series，worker1核/256MiB | /tmp/pc28-staking-release/baseline-summary.json |
| 兼容副本 | 30表191943行、9series/6favorite hash；38,678,528 bytes | baseline-schema8.db、baseline-fingerprints.json；只复制后迁移 |
| 已知旧测试例外 | 2个条件外部副本测试可skip；早期generic UI因旧DOM基线失败 | 既有QA记录，最终如实列出，不标通过 |
| 旧经济golden | round/legacy跨月续算与晚到pending | legacy-economics.json及check_legacy_economics.py |

## 1. 任务与写集

所有相对路径从隔离worktree根解析。A=创建，M=修改。重复出现文件是共享写集，只能同owner按依赖串行。每任务开始先跑对应wave红测，在现有行为上出现预期失败后才实现；完成后跑本任务用例和wave门禁。测试以最终业务行为为准，不通过修改旧断言掩盖语义变化。

### T01 [BE] 资金纯模型与倍投金额（W1）

依赖：已通过设计评审；owner：implementer；复杂度：高；预计 8 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/domain/rule_lab_staking.py` | 创建 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_domain.py` | 创建 | 独占 | implementer |

实施：先写参数/金额/守恒失败用例；实现fixed/martingale policy、整数分余额/占款、有限层级与退本/封顶；M1拒绝roll。
验收：本金100、10/20/40后109.92；退款hold/reset；1.015浮点舍入同生产；上限优先、最多20层、安全整数；拒绝空本金/布尔/NaN。

### T02 [BE] schema9及初始状态（W1）

依赖：T01；owner：implementer；复杂度：中；预计 5 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_staking.py` | 创建 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_store.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_migration.py` | 创建 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_research_migration.py` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_risk.py` | 修改（仅当前schema版本断言） | 独占 | implementer |
| `tests/test_rule_lab_results_store.py` | 修改（仅当前schema版本断言） | 独占 | implementer |
| `tests/test_rule_lab_series.py` | 修改（仅当前schema版本断言） | 独占 | implementer |
| `tests/test_rule_lab_templates.py` | 修改（仅当前schema版本断言） | 独占 | implementer |
| `tests/test_rule_lab_continuous_qa.py` | 修改（仅当前schema版本断言） | 独占 | implementer |
| `tests/test_rule_lab_comparison.py` | 修改（仅当前schema版本断言） | 独占 | implementer |

实施：只加架构4.1列；创建资金实验时初始化独立runtime；旧空字段保持；必要旧schema版本断言改为9，原数据断言不弱化。
验收：重复初始化；旧列逐值/ID/水位保持；旧8到9真实副本通过。

### T03 [BE] 定义身份与配置保留（W1）

依赖：T02；owner：implementer；复杂度：中；预计 5 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_series.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_favorites.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_management.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/domain/rule_lab_continuation.py` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_staking_migration.py` | 修改 | 共享，按任务顺序 | implementer |

实施：对非空Policy才扩展配置hash、favorite definition与management token；旧空配置不增加键。
验收：9series/6favorites hash与旧token不变；非空不同本金/策略hash不同；旧经济golden相同。

### T04 [BE] 新资金创建与风险上下文（W2）

依赖：T03；owner：implementer；复杂度：高；预计 7 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/domain/rule_lab.py` | 修改 | 独占 | implementer |
| `src/pc28touzhu/domain/rule_lab_risk.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_api.py` | 创建 | 共享，按任务顺序 | implementer |

实施：归一化可选资金Policy；默认旧模式；风险闭轮提取共用helper；允许自然退出参数默认False，M1不启用。
验收：旧payload形状/输出保持；funded只能round；不能修改已启动配置；币值/限额按玩法校验。

### T05 [BE] 逐期资金预占与原子结算（W2）

依赖：T04；owner：implementer；复杂度：高；预计 10 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/rule_lab_worker.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_store.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/domain/rule_lab_staking.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_worker.py` | 创建 | 共享，按任务顺序 | implementer |

实施：worker生成计划尝试；store同事务重算/risk准入/reserve；pending冻结上下文，结算/skip/资金/风险/统计同事务；资金终态继续扫描输入。
验收：重复work与重复settlement、失败回滚、25本金10起注后拒20保留15、上限不缩注、无需下注不消耗开轮；fixed普通风控同旧逐笔路径。

### T06 [BE] 策略对照预览创建与路由（W2）

依赖：T05；owner：implementer；复杂度：高；预计 10 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_staking.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/api/app.py` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_staking_api.py` | 修改 | 共享，按任务顺序 | implementer |

实施：实现architecture5.1新2端点、options.staking、来源冻结及revision、均注基准＋最多2候选、收据原子创建、入原study队列。
验收：2/3版本确切存在；同key重试不重复、改body409、源过期/容量/最后写失败零新增、匿名/普通用户/他人对象、来源删除后收藏快照可用。

### T07 [BE] 复制管理与有界对照生命周期（W2）

依赖：T06；owner：implementer；复杂度：高；预计 8 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_management.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_bulk.py` | 修改 | 独占 | implementer |
| `src/pc28touzhu/services/rule_lab_templates.py` | 修改 | 独占 | implementer |
| `src/pc28touzhu/services/rule_lab_store.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_api.py` | 修改 | 共享，按任务顺序 | implementer |

实施：bulk/edit/fork/旧risk study保留Policy；strategy study.kind/source baseline/origin接管理；同一writer处理重复中央文件。
验收：原候选可独立删除；新组完整删除无FK/自依赖；子方案拒单独改删；新建从本金开始；风险对照不丢资金口径。

### T08 [BE] 研究收藏与月度传播（W2）

依赖：T07；owner：implementer；复杂度：高；预计 8 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_favorites.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_research.py` | 修改 | 独占 | implementer |
| `src/pc28touzhu/domain/rule_lab_monthly.py` | 修改 | 独占 | implementer |
| `src/pc28touzhu/domain/rule_lab_observation.py` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_staking_reports.py` | 创建 | 共享，按任务顺序 | implementer |

实施：PublicStaking、收藏保存资金摘要/重建Policy；funded ranking按完整Policy+原start_date分组；月度金额用实际动态stake；旧分组保持。
验收：相同月不同前史/本金/cap动作不同组；收藏源删除显示保存时资金；无样本为空、回撤100→200→150=25%；旧估算报告保持。

### T09 [BE] 续算重测与导出完整性（W2）

依赖：T08；owner：implementer；复杂度：高；预计 8 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_series.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_observation.py` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_staking_continuation.py` | 创建 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_reports.py` | 修改 | 共享，按任务顺序 | implementer |

实施：检查点pending/runtime全保留；原档案重测从新本金开始；资金Policy不做线性金额换算；CSV增完整身份/真实资金/停止原因。
验收：一次运行与分段/重启在层2+跨午夜pending完全一致；永久资金终态不被append解除；CSV准确，旧列不改。

### T10 [FE] 资金表单与对照抽屉（W3）

依赖：T09；owner：implementer；复杂度：中；预计 7 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/ui/rule_lab_staking.js` | 创建 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/ui/rule_lab.html` | 修改 | 独占 | implementer |
| `src/pc28touzhu/ui/rule_lab.css` | 修改 | 独占 | implementer |
| `tests/test_rule_lab_staking_ui.cjs` | 创建 | 共享，按任务顺序 | implementer |

实施：读取ui-spec/JSON，复用RuleLabUI登记资金编辑器和对照抽屉；M1只fixed/martingale；错误/容量/预览失效/模式隐藏字段清理。
验收：DOM真实枚举/payload、空本金拒绝、玩法限额、最多2候选、响应未知重试原key/body。

### T11 [FE] 现有页面接入与真实资金显示（W3）

依赖：T10；owner：implementer；复杂度：高；预计 10 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/ui/rule_lab.js` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/ui/rule_lab_self_service.js` | 修改 | 独占 | implementer |
| `src/pc28touzhu/ui/rule_lab_research.js` | 修改 | 独占 | implementer |
| `tests/rule_lab_staking_ui_server.py` | 创建 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_browser.cjs` | 创建 | 共享，按任务顺序 | implementer |

实施：新建/edit/fork/收藏入口接编辑器；详情/收藏启动对照；列表显示身份；funded隐藏labInitialCapital投影输入，保留实际资金图/摘要；排名与CSV。
验收：真实WSGI创建/编辑/从详情和收藏比较、队列/余额不足、权限/丢响应/XSS/焦点、390/768/1440无页面溢出。

### T12 [BE] 单玩法过关纯状态（W4）

依赖：T11；owner：implementer；复杂度：高；预计 8 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/domain/rule_lab_staking.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_roll.py` | 创建 | 独占 | implementer |

实施：扩展roll Policy、拨款/chain/all_in/尾差/关数/结束动作/有界轮统计；不调用自动补钱函数。
验收：10赢返19.98再投19后round38.94权益128.94；chain第三注37/all_in38；退款不加关；chain返还<1但尾差≥1也闭轮。

### T13 [BE] 过关风险/跨日/续算集成（W4）

依赖：T12；owner：implementer；复杂度：高；预计 10 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/domain/rule_lab_risk.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/rule_lab_worker.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_store.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_worker.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_continuation.py` | 修改 | 共享，按任务顺序 | implementer |

实施：按轮准入自然退出；成功/耗尽结束动作和风控优先；新鲜证据限定策略门控；当前轮跨日不重置；funded固定旧路径保持。
验收：成功+日止盈同笔事实/主因；new_cycle跳条件不跳日限；next-day不补本金；第2关pending断点与一次运行一致；skip不增关。

### T14 [BE] 过关API研究完整支持（W4）

依赖：T13；owner：implementer；复杂度：高；预计 7 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_staking.py` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/services/rule_lab_favorites.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_api.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_reports.py` | 修改 | 共享，按任务顺序 | implementer |

实施：开放roll选项/自然退出上下文、对照含均注仍显式退出；完整Policy/关数统计通过收藏/排名/导出。
验收：单独自然退出合法，对照无基准退出拒绝；不同roll动作不混组；成功率1成功/3有效闭轮，未完成独列。

### T15 [FE] 过关配置和结果页面（W4）

依赖：T14；owner：implementer；复杂度：中；预计 7 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `src/pc28touzhu/ui/rule_lab_staking.js` | 修改 | 共享，按任务顺序 | implementer |
| `src/pc28touzhu/ui/rule_lab.js` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_ui.cjs` | 修改 | 共享，按任务顺序 | implementer |
| `tests/rule_lab_staking_ui_server.py` | 修改 | 共享，按任务顺序 | implementer |
| `tests/test_rule_lab_staking_browser.cjs` | 修改 | 共享，按任务顺序 | implementer |

实施：加入roll字段/候选/真实轮资金、关数与分类；与API最终supportedModes一致。
验收：真实页面切换两种roll、退款/耗尽/成功/停止动作、草稿回显、金额估算禁用而实际资金图保留。

### T16 [QA] 独立反例和全量验收（W5）

依赖：T15；owner：root；复杂度：高；预计 10 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `tests/test_rule_lab_staking_qa.py` | 创建 | 独占 | root |
| `tests/test_rule_lab_staking_contract_qa.py` | 创建 | 独占 | root |
| `.boss/rule-lab-staking/qa-report.md` | 创建 | 独占 | root |

实施：root独立编写行为反例；其中contract_qa从W1提前写入并先红测，implementation owner只读；代码冻结后运行全量Python/当前UI、schema副本和旧golden；记录真实证据及skip。
验收：所有P0/P1与CM均有证据；资金守恒/并发/余额/输入截止/过关口径；无未修阻断。

### T17 [SHARED] 产品说明与发布准备（W5）

依赖：T16；owner：implementer/docs + root/ship（串行）；复杂度：中；预计 5 次工具调用。

| 路径 | 操作 | 写集风险 | owner |
| --- | --- | --- | --- |
| `docs/RULE_LAB.md` | 修改 | 独占 | implementer/docs + root/ship（串行） |
| `.boss/rule-lab-staking/deploy-report.md` | 创建 | 独占 | implementer/docs + root/ship（串行） |

实施：产品owner按最终实现更新使用边界；root/DevOps在/tmp准备精确提交发布及只读核验，最后按授权执行并记录；无新增日程或资源。
验收：新功能可操作、旧定义/成绩/队列/续算保持；生产服务健康和资源不变；未发布则明确记录状态不能虚构。

## 2. 依赖与安全执行组

唯一安全组序列为每个任务各一组：T01→T02→…→T17。不存在同时活动的开发组。root若写独立QA只能写T16文件；contract_qa可在W1先写红测并逐阶段追加，不能与产品写集重叠；任何产品修复先交还implementer且停止root对同文件写入。

## 3. Evidence Waves

命令的机器来源为 `waves.json`，全是argv数组，没有shell管道或变量展开。W1～W4红测应在新增用例已写、实现未写时实际失败；W4浏览器红测须先增加过关行为。W5仅验收，不为满足格式伪造失败；遇到独立反例失败则记录红测再修复。

| Wave | 范围 | 合同 | 停止条件 |
| --- | --- | --- | --- |
| W1 | 纯资金与兼容基础 | CM01, CM02, CM03 | 旧字段/hash/golden变化、资金守恒或金额边界失败即停止 |
| W2 | 倍投执行与研究闭环 | CM02, CM03, CM04, CM05, CM06, CM07 | 原子账本、恢复、真实API或同口径比较任一不符即停止 |
| W3 | M1页面验收 | CM04, CM06, CM08 | 真实页面主流程或旧金额展示失败不得进入M2 |
| W4 | 单玩法过关 | CM02, CM05, CM06, CM08, CM09 | 隐式注资、关数/净利/跨日动作不一致，或M1回归失败即停止 |
| W5 | 完整QA与发布准备 | CM01, CM02, CM03, CM04, CM05, CM06, CM07, CM08, CM09 | 存在未修复失败、旧数据变化、未验证提交或未授权线上动作则不发布 |

## 4. Contract Matrix

| ID | 用户承诺 / UI | Client / Server契约 | 持久化与业务规则 | 测试证据 |
| --- | --- | --- | --- | --- |
| CM01 | 旧实验继续原计算口径 | 缺省staking_policy为空，旧响应字段值保持 | schema加法，空Policy不进旧hash，无自动runtime升级 | staking_migration＋真实副本＋legacy_economics |
| CM02 | 真实本金/可用/占款 | 元输入、整数分结果，有限数与玩法限额 | 一次reserve/settle、守恒、拒绝不消耗开轮、无负余额 | staking_domain/worker/qa |
| CM03 | 有限倍投参数真实生效 | mode、refund/cap枚举与options一致 | 实赔复位、末层亏损才cap、float金额同实盘 | staking_domain/API/worker |
| CM04 | 预览2～3版本且不重复创建 | source/candidates/request_id/revision | 原子baseline+候选、最大2候选、容量预检、独立origin | staking_API/browser |
| CM05 | 暂停/跨日/续算接原状态 | 既有state/append/replay入口 | pending上下文、全部runtime检查点、无本金复位/隐式注资 | staking_continuation/worker/qa |
| CM06 | 研究数据同口径 | 完整Policy/本金/上限/动作/start_date | ranking分组、favorite快照、动态月账和CSV | staking_reports/API/browser |
| CM07 | 权限与管理边界保持 | 管理员Cookie，越权404 | 子方案组管理、旧来源可独删、新组FK清理、请求幂等 | staking_API/qa、research旧QA |
| CM08 | 手机可完成且金额为实际 | RuleLabUI、当前mode字段、max候选2 | 旧投影保留、新资金用冻结本金实际曲线；dirty/ESC/丢响应 | staking_ui/browser＋旧amount/results |
| CM09 | 单玩法过关按净利/有限本金 | target/roll_mode/on_target/on_bust | chain/all_in尾差、成功/耗尽/其他/未完成、日风控优先 | staking_roll/worker/continuation/browser |

## 5. 最终证据与发布边界

每个实现wave更新waves.json状态并记录实际命令、退出码、测试数量与证据路径；root验收后才能标completed。日志放/tmp/pc28-staking-release，正式QA与部署产物写本feature。全量Python最终冻结后运行；浏览器至少新资金、旧自助、研究、金额、结果、管理、续算和刷新相关流程。若最终代码变化，仅重新执行覆盖该变化与未解决风险的必要门禁，并说明完整全量与最后增量范围。

发布前绑定精确提交、干净worktree、两次副本迁移及经济golden。停止/备份/迁移/恢复/健康检查由root使用受控脚本，禁止开发直接改生产数据、创建实验、外发消息或新增日程。没有实际执行发布时不能写“已上线”。

**STATUS**: DONE

**REASON**: 所有实施任务、单owner写集、真实合同和分阶段停止条件已落盘，可开始W1。
