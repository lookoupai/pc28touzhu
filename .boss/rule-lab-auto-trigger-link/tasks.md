# 开发任务规格：实验创建自动触发规则

## 摘要

- 任务共9项：后端4项、前端3项、独立QA1项、发布准备1项；关键路径为T1→T2/T3→T4→T7→T8→T9。
- **Blast Radius：高**。计划22个代码/测试文件，涉及业务库加表、API入口及自动条件新增always；没有依赖、认证机制、实验worker、实验库schema、队列或计划修改。
- **风险确认触发项：文件数量≥10、数据模型与路由入口。授权已满足**：用户已在完整范围讨论后明确要求“开始设计方案进行修改”；本轮是可逆增量实施，按上级指令不重复请求同范围确认。不可在生产创建/启用投注规则、改已有执行配置或删除数据。
- backend独占Python业务与app.py；frontend独占UI及专属浏览器fixture/spec；QA独占独立反例。不同owner写集不相交，可并行施工；W1验收通过后才验收W2真实API浏览器闭环。
- 预估工具调用45～70次，关键路径复杂度高。正式需求依据prd.md，API以architecture.md §5为准，UI以ui-spec.md/ui-design.json为准；已核对Tech Lead正式plan.md三波及M-01～M-06，任务覆盖其模块、风险R1～R10与基线时钟修复。

## 仓库预检

| 项目 | 事实及证据 |
| --- | --- |
| 工作树 | `/tmp/pc28-rule-lab-auto-trigger-link`；分支`codex/rule-lab-auto-trigger-link`，基线`f7073c5`，默认分支main；最初无业务代码改动 |
| 技术栈 | Python自有WSGI、SQLite、原生HTML/CSS/JS；pyproject.toml为setuptools，无package.json |
| CI | `.github/workflows/docker-image.yml`只构建推送镜像，未配置测试/lint/typecheck；不据此假设测试通过 |
| 自动验证 | `env PYTHONPATH=src PYTHONDONTWRITEBYTECODE=1 python3 -m unittest …`；目标语法检查`node --check …`；没有独立编译构建阶段 |
| 浏览器 | 既有`/tmp/pc28-cycle-ui-tools/node_modules/playwright-core`和`/root/.cache/ms-playwright/chromium-1243/chrome-linux64/chrome`；临时WSGI/SQLite fixture模式已存在 |
| 覆盖工具 | python3及项目.venv均无pytest/coverage；不安装依赖。可用标准库trace或已存在的外置工具生成实际目标行覆盖，不能填推测比例 |
| API/状态事实 | app.py、auto_trigger_service.py、platform_service.py、subscription_strategy.py和db_repository.py是契约来源；新订阅inactive/unstarted，新规则inactive；启用是另一个既有动作 |
| 数值/权限 | 命中率20/50/100期，生成时样本下限等于窗口；实盘每日启动1..1000，实验0不限必须显示差异；当前管理员只能访问自己实验/收藏及可用同源方案/目标 |
| 数据与迁移 | 业务库约2.16GB、实验库约58MB/schema10。只为业务库加空表/索引，无回填、重建、历史扫描；禁止写实验定义/成绩/游标/续算 |
| 基线验证 | 实施前131测中130通过、1失败：`test_manual_stop_current_run_reopens_today_window`，stopped=False。root随后证实保留维护cutoff没有沿用注入now；T3同owner最小修复并复跑原断言，不skip |
| 实际场景 | batch72/predictor15/source18，只有过关subscription19；新流程应可另建组合均注1元方案并保留原方案 |

完整预检命令和限制见preflight.md。未知的长期内存/Lighthouse指标明确未测，不以历史报告代替本轮证据。

## 任务与写集

### T1 [BE] 持久来源与事务收据

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/executor/db_repository.py` | 修改 | 共享文件 | backend | 关联空表/索引、user+request幂等、按实验/收藏分页及批量查询，事务复用 |
| `tests/test_rule_lab_auto_trigger.py` | 创建 | 同owner后续复用 | backend | 事务、迁移基本保持、重复/失败回滚及快照行为 |

先写新增关联与收据的真实临时SQLite行为测试并见红，再实现最小仓储方法。规则物理删除不删除原创建收据，外部实验删除不破坏快照。相同键不同payload拒绝，重试在读取原实验之前查收据。复杂度高，6～9调用；无开发前置。

### T2 [BE] 条件映射、来源识别与创建服务

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/services/rule_lab_auto_trigger.py` | 创建 | 独占 | backend | 冻结来源读取、映射、差异、预览指纹、原子创建与出处变化 |
| `src/pc28touzhu/services/rule_lab_service.py` | 修改 | 共享文件 | backend | 联动service入口；不改变实验逻辑 |
| `tests/test_rule_lab_auto_trigger.py` | 修改 | 与T1冲突，串行 | backend | 新建/已有/缺来源、参数和策略差异、旧库保持 |

依赖T1。从owned实验或收藏定义构建配置；source按可信origin+predictor ID识别；新来源仅公开predictor、固定路径、无复制token，默认inactive。既有方案只继承条件、不变状态/策略；新方案采用可映射参数并保留冻结赔率。20/50/100窗口样本显式设置；每日不限、有限资金/封顶/跨日等不能表达的项逐项列差异或blocker。日账/游标变化不得使预览失效，语义/资源变更必须失效。复杂度高，8～12调用。

### T3 [BE] 正规无条件自动规则

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/services/auto_trigger_service.py` | 修改 | 与T4同owner串行 | backend | always规范化/判断、普通路径取有效开奖证据，保留所有执行闸门 |
| `src/pc28touzhu/services/auto_trigger_cycle_service.py` | 修改 | 共享执行入口 | backend | 过关路径相同always行为，避免要求performance |
| `tests/test_auto_trigger_always.py` | 创建 | 独占 | backend | 普通/过关always、无performance依赖、混合条件、封盘/冷却/重复期 |

依赖T1；可与T2逻辑分别开发但同backend串行落盘。不以命中率≥0或隐式全天schedule替代。只新增always语义，旧类型行为必须保持。另按Tech Lead计划修复已复现的基线时钟遗漏：`run_auto_trigger_cycle`尾部调用`_event_retention_cutoffs(now=now)`和`_runtime_retention_cutoffs(now=now)`，保证注入历史时间不被真实日期维护删除；默认now=None的生产行为不变。复跑原`test_manual_stop_current_run_reopens_today_window`及自动触发套件，不更改测试断言。复杂度中，4～7调用。

### T4 [BE] HTTP、静态资源与出处查询

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/api/app.py` | 修改 | 中央共享文件 | backend | 3个联动POST、规则lab-origin GET、JS静态资源；前端不得写 |
| `src/pc28touzhu/services/auto_trigger_service.py` | 修改 | 与T3冲突，串行 | backend | 列表批量来源摘要，完整快照只走详情 |
| `tests/test_rule_lab_auto_trigger_api.py` | 创建 | 独占 | backend | 实际WSGI+数据库，认证/越权/64KiB/非法字段/HTTP状态与产物 |

依赖T2、T3。遵守architecture §5精确字段与错误，GET出处不初始化实验库；来源不可核实时unknown不能假称删除。列表分页limit20/max50/before_rule_id及next_cursor。首次201、重试200，重试反映规则当前状态含deleted。复杂度高，5～8调用。

### T5 [FE] 实验详情与创建抽屉

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/ui/rule_lab_auto_trigger.js` | 创建 | 独占 | frontend | 只读条件、配置表单、预览/差异确认/保存/原请求重试、关联分页 |
| `src/pc28touzhu/ui/rule_lab.html` | 修改 | UI共享入口 | frontend | 详情按钮、单模态抽屉和脚本引入 |
| `src/pc28touzhu/ui/rule_lab.js` | 修改 | UI全局状态 | frontend | drawer注册、深链、安全保存origin再切面板、状态清理 |
| `src/pc28touzhu/ui/rule_lab.css` | 修改 | UI共享样式 | frontend | 沿用令牌、移动布局、可访问焦点 |
| `tests/test_rule_lab_auto_trigger_ui.cjs` | 创建 | 独占 | frontend | 表单状态/无条件往返/失效预览/重试、XSS、焦点 |

依赖冻结架构/UI合同，可以与T1～T4不同文件并行；完整联调等T4。修改字段即作废预览/差异确认，未知提交保留完全相同request_id和body。提交不自动启用、无依赖安装。复杂度高，6～9调用。

### T6 [FE] 收藏、自动规则出处与无条件编辑

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `src/pc28touzhu/ui/rule_lab_research.js` | 修改 | UI共享模块 | frontend | 收藏创建入口，快照来源与revision |
| `src/pc28touzhu/ui/auto_triggers.js` | 修改 | UI共享模块 | frontend | 来源摘要/详情/变化、always选项和保存字段 |
| `src/pc28touzhu/ui/auto_triggers.html` | 修改 | UI共享入口 | frontend | 来源区锚点 |
| `src/pc28touzhu/ui/auto_triggers.css` | 修改 | UI共享样式 | frontend | 如现有类足够可零diff；仅本功能出处展示 |
| `tests/test_rule_lab_auto_trigger_ui.cjs` | 修改 | 与T5冲突，串行 | frontend | readonly条件、收藏入口、always保存保持与来源变化 |

依赖T5。必须只对当前实验/规则按需取关联，不为整个列表逐行发请求。原实验已删除仍看快照，unknown/无法核对不误判一致或已删除。复杂度中，4～7调用。

### T7 [FE] 真浏览器临时数据库闭环

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `tests/rule_lab_auto_trigger_ui_server.py` | 创建 | 独占，frontend专属Python fixture | frontend | 临时source/lab/business DB，无生产读写或外网 |
| `tests/test_rule_lab_auto_trigger_browser.cjs` | 创建 | 独占 | frontend | 真API创建/复用/缺来源/收藏/深链/来源变化/丢响应/移动/键盘 |

fixture写法复用既有临时WSGI服务；不得写backend业务Python文件。先记录缺入口或缺流程的真实红测，W1通过后完成绿测。至少验证实际新增对象和inactive/unstarted、旧订阅不变、投递任务数零。复杂度高，5～8调用。

### T8 [QA] 独立反例、兼容与性能门禁

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| --- | --- | --- | --- | --- |
| `tests/test_rule_lab_auto_trigger_qa.py` | 创建 | 独占 | qa | 拒绝跨用户/跨站同ID、并发唯一、来源删除后重试、词法/状态边界 |
| `tests/test_rule_lab_auto_trigger_migration.py` | 创建 | 独占 | qa | schema重复初始化、旧配置/实验结果/游标保持、无N+1或历史扫描验证 |

依赖T4/T7绿测。先审查开发测试，再补遗漏反例；发现缺陷记录红测并回派对应owner，QA不并发修改业务代码。独立核实T3已定位的保留时钟修复及原manual_stop断言，不能删断言/skip掩盖。标准库trace或既有工具覆盖关键新增服务实际行；测临时规模预览/查询耗时，区分未做长期测量。复杂度高，5～9调用。

### T9 [DevOps] 交付和发布准备

代码写集为空。只消费已验证代码；报告写`.boss/rule-lab-auto-trigger-link/deploy-report.md`（DevOps owner），脚本/备份/原始验证证据放外置`/tmp/pc28-rule-lab-auto-trigger-link-release/`。依赖T8及root边界验收。先生产副本迁移验证、备份/回滚脚本、服务与只读线上验证方案，再按root授权发布。不得在生产做演示创建/启用/投注，不改定时计划，不把独立工作树存在当已上线。复杂度中，3～5调用。

## 并行安全组与依赖

| 安全组 | 可并行任务 | 串行前置 | 冲突处理 |
| --- | --- | --- | --- |
| A | backend T1→T2→T3→T4；frontend T5→T6及T7 fixture准备 | 设计合同冻结 | owner间无交集；backend内部同文件按箭头串行 |
| B | T7真实API闭环；root W1复核 | W1绿门禁 | frontend不写Python业务/app.py |
| C | T8独立反例；root浏览器复核 | W2通过 | QA新文件与开发文件互斥，发现修复回原owner |
| D | T9 | W3通过 | 发布只由root指定DevOps执行 |

所有共享文件已指定唯一owner。UI/API联调变更通过消息请求owner修订；新增路径先同步写集，禁止临时跨owner落盘。

## Contract Matrix

| ID | 承诺 | UI/文案 | Client Payload | Server Schema | Persistence | Business Rule | Test Evidence |
| --- | --- | --- | --- | --- | --- | --- | --- |
| CM1 | 具体实验/收藏出处 | 来源+赔率+条件只读 | Origin判别联合 | owned ID/revision | 冻结完整定义 | 不按名字或条件key单独定位 | backend service/API + browser |
| CM2 | 条件准确映射 | 20期样本20、无条件 | draft不接原始条件JSON | 20/50/100与always | conditions快照 | always仍过封盘等闸 | test_auto_trigger_always.py + API |
| CM3 | 同源复用/新建 | 普通新建、过关仅条件 | subscription_mode/id | origin+predictor/ownership | 新订阅或旧ID | 旧策略/运行状态不改 | service/API + browser实际DB |
| CM4 | 缺来源补齐 | 接入后来源未启用 | source_mode/create | 可信origin、公开predictor | private inactive source | 无任意URL/token复制 | QA跨站反例 + browser |
| CM5 | 差异显式采用 | 每日不限→有限、资金差异 | day max1..1000/ack | blockers/differences | 原配置+采用配置 | 不静默换资金策略 | service + UI + browser |
| CM6 | 单事务与幂等 | 重试原提交 | request_id/hash/revision | 409冲突、201/200 | receipt与对象同事务 | 失败无孤儿、删除后不重建 | DB故障/并发QA |
| CM7 | 未启用保存 | 规则未启用/方案未启动 | 无启用字段 | inactive/unstarted | 新对象状态 | 零执行任务/消息 | API + browser DB计数 |
| CM8 | 双向关联与偏离 | 来源、快照、条件/执行变化 | links游标、origin详情GET | owned/null/unknown | origin不随原实验删除 | 只改名字不误判条件变化 | service/QA + browser |
| CM9 | 历史保持 | 原成绩可继续看 | 无回测写入参数 | 不调用worker/续算 | 原定义/账本/游标不变 | 不重跑、不统一引擎 | migration/old tests |
| CM10 | 权限与渲染 | 403清理、错误可恢复 | 严格JSON大小/字段 | session/admin/owned | 无越权写入 | 无secret响应/XSS | API/QA/desktop/mobile |

## Evidence Waves

命令唯一机器来源为waves.json，全部argv数组，无shell串联。

| Wave | 范围/owner | 红测 | 绿门禁 | Contract Matrix | Stop Condition | 下一阶段 |
| --- | --- | --- | --- | --- | --- | --- |
| W1 | T1～T4/backend | 新行为测试见缺功能失败 | 服务/API/always、相关旧实验/周期回归 | CM1～CM10 | 任一新行为失败、越权/secret泄露、旧数据改写、生产动作即停 | W2验收 |
| W2 | T5～T7/frontend | DOM/真实浏览器缺入口/状态路径失败 | JS语法、DOM、真实WSGI/SQLite Chromium桌面手机、旧布局/研究UI | CM1～CM8/CM10 | mock-only、真实对象未验证、未知提交重复创建、隐藏焦点/溢出即停 | W3 |
| W3 | T8/qa；T9准备 | 独立反例发现缺陷先留红；无缺陷的已有行为不人为造失败 | 独立QA/迁移、完整Python发现集、必要UI复核、diff和实际证据 | CM1～CM10 | 新失败或未解释基线失败、无迁移/浏览器证据时不得宣称交付 | T9发布 |

W1/2任务可以提前并行施工，但W2门禁不能绕过W1，W3最终验证绑定最终代码。T8若发现新缺陷，先由对应owner修复，再只重跑受影响检查及最终门禁。测试/覆盖/性能结果尚未执行，不能将此计划作通过证据。

**STATUS**: DONE
**REASON**: 冻结需求与API已拆为互斥写集和三阶段证据门禁，现有授权满足本轮可逆增量修改。
