# 开发任务规格文档

## 摘要

- **任务总数**：5个实施波，每波先测试、后实现、独立复核；后端4波，前端1波。
- **关键路径**：T1→T2→T3→T4→T5；唯一代码owner为contract_review，root负责独立门禁。
- **复杂度/Blast Radius**：高；19个源码/测试文件，涉及两个存储初始化、原执行事务、API路由和UI。
- **风险确认触发项**：加法数据模型、执行链路、≥10文件；用户本轮已授权实现和默认关闭上线，本地可逆工作不再次确认。真实pilot目标/赔率未确认，不自动启动。
- **预算**：不变更依赖、不安装、不删业务数据；约40–65次工具调用，关键路径五波。此估算不作为减少必要验证的理由。

## 文档信息

功能 execution-observation，2026-12-03，输入为root授权任务和本目录plan/tech-review。首版只支持v2大小/单双live实验，完整生成单规则、单订阅、单路由、单目标。

## 0. Repo Preflight 摘要

| 事实 | 发现结果 | 证据 |
|---|---|---|
| 默认/当前分支 | main / codex/execution-observation-20261203，基线244829c | git symbolic-ref、git branch，root提供worktree |
| 初始状态 | 干净 | git status --short |
| 技术/包管理 | Python3.12运行环境，pyproject声明≥3.8，setuptools；SQLite/WSGI/原生JS | pyproject.toml，root预检 |
| CI | 仅Docker构建/push，无test/lint | .github/workflows/docker-image.yml |
| 测试命令 | env PYTHONPATH=src python3 -m unittest；node tests/*.cjs分别执行 | tests；无npm/lint脚本 |
| 浏览器 | 现有playwright-core/Chromium；使用既有路径 | tests/test_execution_contract_browser.cjs |
| 旧回归 | 现有完整Python/CJS回归；本轮相关预检42 tests通过，总数以最终真实输出为准 | root消息/ /tmp/pc28-observation-baseline.log |
| schema/枚举 | 手写DDL、Python校验；新枚举在plan冻结 | db_repository.py、rule_lab_store.py |
| 权限入口 | _require_platform_user + _require_admin_api_user，服务层owner复核 | api/app.py:_dispatch_rule_lab |
| 路由 | 手写WSGI path/method/JSON限制 | api/app.py |
| 迁移 | 加法CREATE TABLE/INDEX，无旧行回填 | 两库initialize；不更改既有history policy |
| 运行资源 | lab worker 256MiB/1核，不扩容；真实14规则均v1 | root现场只读预检 |
| 回执范围 | 目标2/3均legacy协议；delivered=消息送达，acceptance未知 | root现场只读预检 |

## 1. 任务概览

W1先冻结共享模块API；W2挂点可按实验/规则/回执三个小提交串行落盘；W3提供真实可用API；W4用户可操作；W5独立试跑lease。禁止多owner同时修改中央文件。

## 2. 任务详情与写集

### T1 [BE] 存储与完整性（W1）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/services/execution_observation.py | 新建 | 共享核心 | contract_review | schema、白名单、append、预算、TTL、去重、故障状态 |
| src/pc28touzhu/services/rule_lab_store.py | 修改 | 共享中央 | contract_review | 初始化加法schema |
| src/pc28touzhu/executor/db_repository.py | 修改 | 共享中央 | contract_review | 初始化同schema |
| tests/test_execution_observation_store.py | 新建 | 独占 | contract_review | 行为红测与绿测 |

依赖无；高复杂度，8–12调用。先写失败测试，再实现：默认无记录/不观测、同事务回滚、重复event不增预算、两库各总限额（多个session不能绕过）、payload白名单/大小、TTL有界清理、失效/截断标不完整、审计故障不改变业务写。到W1结束只接初始化，不接真实业务采集。

### T2 [BE] 实际候选、派单、发送与结算（W2）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/rule_lab_worker.py | 修改 | 业务核心 | contract_review | 原features/match旁路事实，未匹配/缺预测/过窗 |
| src/pc28touzhu/services/rule_lab_store.py | 修改 | 共享中央 | contract_review | 同commit事务接受/拒绝/结算事实及有界prune |
| src/pc28touzhu/services/auto_trigger_service.py | 修改 | 业务核心 | contract_review | 未匹配、拒绝、条件时间和cutoff |
| src/pc28touzhu/services/dispatch_service.py | 修改 | 业务核心 | contract_review | 原派单事务结果、risk拒绝，不造remoteaccepted |
| src/pc28touzhu/executor/db_repository.py | 修改 | 共享中央 | contract_review | signal首次观察、claim、attempt、late/ignored、settle、maintenance |
| src/pc28touzhu/services/execution_observation.py | 修改 | 共享核心 | contract_review | 采集便利函数，仅caller conn |
| tests/test_execution_observation_runtime.py | 新建 | 独占 | contract_review | 真worker/dispatch/settle集成行为 |

依赖T1；高复杂度，12–20调用。写集7文件是已知核心例外，拆成实验挂点→规则挂点→发送结算三个串行小提交，不并行。验证off/on业务表等价、结果保留策略不变、跨日、重复poll、真实未匹配/拒绝、延迟回执、外事务rollback没有假记录。legacy `transport_status=delivered` 时 `acceptance_status=unknown`；不能改造原结算语义。首次observed/published按issue+inputhash去重，禁止每poll复制100行历史。

### T3 [BE] 配对协调/API/逐期比较（W3）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/services/execution_observation_service.py | 新建 | 独占 | contract_review | owner/provenance、两阶段、详情、比较、导出 |
| src/pc28touzhu/services/execution_observation.py | 修改 | 共享核心 | contract_review | 必要分页/状态方法 |
| src/pc28touzhu/api/app.py | 修改 | 共享路由 | contract_review | plan中5种API与白名单输入 |
| tests/test_execution_observation_api.py | 新建 | 独占 | contract_review | 临时两库WSGI实际请求 |

依赖T2；高复杂度，10–15调用。测试未登录/非admin/非owner、额外字段、unsupported/v1/非完整转换/错源/错赔率、请求重放冲突、两库各失败点、pending超时、配置漂移、并集缺侧、未结算、时间差、首差异、分页/JSONL完整性、无token/headers/chatid。记录“规则进入执行”与“远端受理”分别计数；不能用汇总相同判equal。

### T4 [FE] 默认关闭开关与详情（W4）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
|---|---|---|---|---|
| src/pc28touzhu/ui/execution_observation.js | 新建 | 独占 | contract_review | 配对面板/状态/首差异/导出 |
| src/pc28touzhu/ui/rule_lab.html | 修改 | UI入口 | contract_review | 加载新模块/面板容器 |
| src/pc28touzhu/ui/rule_lab.js | 修改 | UI共享 | contract_review | 当前实验选择/刷新接入 |
| src/pc28touzhu/ui/rule_lab.css | 修改 | UI共享 | contract_review | 沿用视觉状态、小屏布局 |
| src/pc28touzhu/api/app.py | 修改 | 共享路由 | contract_review | 注册本地asset |
| tests/test_execution_observation_ui.cjs | 新建 | 独占 | contract_review | 状态/payload/文本契约 |
| tests/execution_observation_ui_server.py | 新建 | 独占 | contract_review | 真实临时API浏览器fixture |
| tests/test_execution_observation_browser.cjs | 新建 | 独占 | contract_review | 真界面开关、详情、导出、移动宽度 |

依赖T3；中高复杂度，8–12调用。文件数例外为测试fixture+UI入口必须接通，串行实现。默认关闭、3天/最长7天、失败保留现有状态、停止不改变规则/下注、active不标通过、legacy未知受理、首差异/缺口可查看、分页导出真实可用，无网络发送。只改用户任务范围内UI。

### T5 [BE] 独立限时试跑（W5）

| 文件路径 | 操作 | 写集风险 | owner | 说明 |
| src/pc28touzhu/services/execution_observation.py | 修改 | 共享核心 | contract_review | 独立trial lease表，不随session TTL删除 |
| src/pc28touzhu/services/execution_observation_service.py | 修改 | 共享服务 | contract_review | 验证/设置/展示run_until，不激活 |
| src/pc28touzhu/executor/db_repository.py | 修改 | 执行核心 | contract_review | admission统一截止判断，claim/send复核 |
| src/pc28touzhu/services/auto_trigger_service.py | 修改 | 执行核心 | contract_review | 过期不新开轮 |
| src/pc28touzhu/api/app.py | 修改 | 共享路由 | contract_review | 独立trial API |
| src/pc28touzhu/ui/execution_observation.js | 修改 | UI共享 | contract_review | 显示独立试跑截止，不混入recordenabled |
| tests/test_execution_observation_trial.py | 新建 | 独占 | contract_review | 无lease等价/过期/late/权限 |
| tests/test_execution_observation_ui.cjs | 修改 | 与W4串行共享 | contract_review | 截止表单与状态DOM验证 |
| tests/test_execution_observation_browser.cjs | 修改 | 与W4串行共享 | contract_review | 原真实fixture中设置并展示独立截止 |

依赖T4；高复杂度，8–12调用。测试未配置lease完全原行为，未来/超期/错误owner，截止前后派单和claim/send检查，到期不发送新消息，已发送/未确认/迟到回执继续正常结算；关闭采集不解除lease。此波不能用仅UI日期展示替代真实门禁。真实试跑激活仍由root等用户选择后执行。

## 3. 实现前检查清单

- 已读plan/tech-review和真实挂点。
- 隔离工作树已创建，不写production。
- 使用现有Python/Node/浏览器，无安装命令。
- root确认W1写集后开始红测；每波停点由root独立复核。

## 4. 任务依赖与 Evidence Wave

单串行安全组T1→T2→T3→T4→T5，所有共享文件由同一owner续写。精确命令在waves.json；红测必须是有效行为测试失败，不以语法错误/缺依赖替代。每波新增测试文件先写后跑红；实现后同文件跑绿，并跑关联旧回归。

| Wave | Contract Matrix | 停点 |
|---|---|---|
| W1 | CM1/2 | 回滚污染、秘密泄露、预算可绕过、原业务写被审计阻断则停止 |
| W2 | CM2/3/4 | 未匹配/风险拒绝缺失、假受理、off/on业务变化则停止 |
| W3 | CM1/4/5/6 | 半侧active/pass、越权、缺侧equal、未终结equal则停止 |
| W4 | CM1/5/6 | 默认开启、停止影响投注、详情/导出非真实API则停止 |
| W5 | CM7 | 无lease旧行为改变、关录制解除截止、过期仍可新发则停止 |

### Contract Matrix

| ID | Contract/UI | Client Payload | Server | Persistence | Business Rule | Test Evidence |
|---|---|---|---|---|---|---|
| CM1 | 默认关闭；3天/最长7天；最多4组 | IDs,duration_days,request_id | 严格int/owner/provenance | 同UUID/hash双侧session | 不创建/激活业务对象 | store/API/UI tests |
| CM2 | 明细有界、失败为不完整 | 无原始敏感字段 | 每库总25k/32MiB，8KiB行 | 原conn + SAVEPOINT + 去重 + TTL | 不影响业务事务语义 | store/runtime tests |
| CM3 | 未匹配/拒绝/进入执行可见 | 只读详情 | 原候选路径事实 | candidate/admission/coverage | 不重复跑策略作证据 | runtime tests |
| CM4 | 发送状态与受理状态分开 | 只读详情 | legacy acceptance unknown | delivery/settlement多阶段 | 迟到/ignored不覆盖有效结果 | runtime tests |
| CM5 | 运行中/提前停/缺口不叫通过 | stop {}、详情分页 | 状态机/两侧并集/未决 | 不完整原因不可洗掉 | 逐字段而非总盈亏 | API/UI/browser tests |
| CM6 | 首差异与JSONL | UUID+cursor/limit | 认证owner+白名单stream | 受限分页，不静默截断 | 时间差独列，不伪造同刻 | API/browser tests |
| CM7 | 独立试跑截止 | run_until | owner/v2/≤7d | 独立rule lease | 到期挡新发，允许回执结算 | trial tests |

## 5. 文件变更汇总

文件以各任务写集去重为准，无删除、无依赖清单/锁文件/部署配置变化。文档四件独立于源码写集。根代理若需新增路径先更新本文件/waves，避免隐式扩范围。

## 6. 代码规范提醒

参数SQL、整数分、带时区时间、测试临时库。热路径不跨库、不远程fetch、不全量history复制；异常只保存稳定原因码。浏览器使用已安装fixture路径，业务代码不引用/tmp工具位置。

## 变更记录

v1.0，2026-12-03：最小单玩法配对方案冻结，含独立试跑lease。

**STATUS: DONE_WITH_CONCERNS**；源码尚未修改，W1待root确认写集；真实目标选择不阻塞本地开发。
