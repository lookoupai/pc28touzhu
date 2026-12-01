# 任务规格 — 比较区间与实验输入长期保留

## 摘要

- **任务总数**：12；后端8、前端2、QA1、DevOps1。关键路径：H输入→准备→I冻结运行→真实API/浏览器→发布。
- **复杂度 / Blast Radius**：高；预计20余个实现与测试文件，涉及加法schema、全局保留政策、预算和队列接线；不修改依赖清单、不安装依赖、不改主库或下注路径。
- **风险确认触发项**：文件数及核心状态/schema触发技能风险提示；当前用户已明确授权上述功能，已有授权覆盖常规实现。生产仍保持开关关闭及预算不变，任何额外不可逆动作另行判断。
- **写集**：H、P、I、FE四位owner独占；以下T任务同owner依序执行，不以并行名义共同编辑中央文件。
- **预估工具调用**：约60～100次（依复现/集成失败调整）；不是完成时间承诺。

## 1. Repo Preflight

| 项目事实 | 证据 / 结论 |
| --- | --- |
| Git | 生产当前main、origin/HEAD=origin/main；起点370bd3b，开始时干净。隔离分支codex/rule-lab-history-retention，目录/tmp/pc28-rule-lab-history-retention。 |
| 技术栈 | pyproject.toml：Python包；原生HTML/JS/CSS；WSGI；SQLite。没有前端package.json构建步骤。 |
| CI | .github/workflows/docker-image.yml仅构建发布Docker，无已配置测试/覆盖门禁；本次不擅自推送触发镜像发布。 |
| 测试 | unittest；tests中的真实WSGI/SQLite fixture、JSDOM和Chromium测试。系统python当前无pytest/coverage包；已有jsdom、playwright-core及Chromium可用。覆盖率可用环境现有工具或stdlib trace，不捏造。 |
| 契约 | architecture.md §4.1及§5；现有严格validate_request/RuleLabError JSON，不引入新wrapper。 |
| 权限 | api/app.py::_dispatch_rule_lab先要求平台会话与admin，服务/存储按user_id验批次归属。 |
| 常量 | 最多100运行版本；每页200期；现worker约2秒tick；新比较2～12风控；默认预算1024MiB、管理输入64～1048576MiB、比较跨度最多3660天。 |
| 状态 | history=pending/collecting/verifying/ready/error/resource_paused；暂停沿用queue状态；不存在history的旧组不追认。 |
| 迁移 | 独立实验库加法建表/键；不跑主库迁移，不回填成绩。默认policy应尊重构造预算，不能把小预算测试改大。 |
| 未知项 | 全项目覆盖率当前unknown；发布前QA记录新增模块实际覆盖与回归。未配置统一lint/typecheck，使用项目适用语法与行为测试。 |

## 2. 文件级任务与写集

下列路径相对项目根。C=创建，M=修改；共享入口均由I独占。新文件确需更名时必须先同步owner和waves，不允许自由交叉写。

| 任务 | 执行者/owner | 文件输出列表 | 内容、依赖与验收 | 复杂度 |
| --- | --- | --- | --- | --- |
| T01 | BE/H | C src/pc28touzhu/services/rule_lab_history.py；C tests/test_rule_lab_history.py | schema、default/resolve_range、register与history视图；默认完成日/成对日期/跨度/预览变化红测。 | 中 |
| T02 | BE/P | C src/pc28touzhu/services/rule_lab_history_policy.py；C tests/test_rule_lab_history_policy.py | policy默认关闭、预算、revision/收据与关闭确认；不依赖H实现可先测试；重复/过期/满预算控制路径。 | 中 |
| T03 | BE/H | M src/pc28touzhu/services/rule_lab_source.py；M src/pc28touzhu/services/rule_lab_archive.py；M tests/test_rule_lab_history.py | 最多200期可信来源合并；身份/哈希/撤回/真无预测；H独占archive，P仅调用。依赖T01。 | 高 |
| T04 | BE/H | M src/pc28touzhu/services/rule_lab_history.py；M tests/test_rule_lab_history.py | collecting/verifying/ready、冻结manifest、pin、进度、错误；全段+100期齐备才ready；依赖T03。 | 高 |
| T05 | BE/P | M src/pc28touzhu/services/rule_lab_history_policy.py；M src/pc28touzhu/services/rule_lab_retention.py；M src/pc28touzhu/services/rule_lab_storage.py；M tests/test_rule_lab_history_policy.py | 持久长期来源、历史/前向公平采集、保护并集、占用/覆盖、budget统一接口；依赖T02及H输入接口。 | 高 |
| T06 | BE/I | M src/pc28touzhu/services/rule_lab_store.py；M src/pc28touzhu/services/rule_lab_bulk.py；M src/pc28touzhu/services/rule_lab_management.py；C tests/test_rule_lab_history_integration.py | 初始化、同事务新旧创建入口、range指纹、job视图、删除清准备、work上下文；依赖T01/T02契约。 | 高 |
| T07 | BE/I | M src/pc28touzhu/rule_lab_worker.py；M src/pc28touzhu/services/rule_lab_queue.py；M tests/test_rule_lab_history_integration.py | tick共预算、准备门禁、continue避免队首阻塞、全读取冻结、暂停/重试/完成；依赖T04/T05/T06。 | 高 |
| T08 | BE/I | M src/pc28touzhu/services/rule_lab_service.py；M src/pc28touzhu/api/app.py；C tests/test_rule_lab_history_api.py | /storage/policy、storage用户过滤、comparison range响应、权限与幂等、兼容旧API；依赖T06/T07。 | 中 |
| T09 | FE/FE | M src/pc28touzhu/ui/rule_lab.html；M src/pc28touzhu/ui/rule_lab.js；M src/pc28touzhu/ui/rule_lab.css | 系统保留/预算/页内关闭确认、history进度、错误、未知响应、键盘/移动端；固定契约后可开始，真实验收依赖T08。 | 中 |
| T10 | FE/FE | M src/pc28touzhu/ui/rule_lab_self_service.js；C tests/test_rule_lab_history_ui.cjs；C tests/test_rule_lab_history_browser.cjs；C tests/rule_lab_history_ui_server.py | 日期/预览失效、保存先准备、队列状态、真实API fixture和浏览器主流程；依赖T09与后端可运行。 | 中 |
| T11 | QA/Q | C tests/test_rule_lab_history_adversarial.py；C .boss/rule-lab-history-retention/qa-report.md | 独立审核测试质量、补并发/来源损坏/暂停恢复/旧账反例，运行回归与覆盖；不重复开发者单测。 | 中 |
| T12 | DevOps/D | M docs/RULE_LAB.md；C .boss/rule-lab-history-retention/deploy-report.md | 绿门禁后备份/迁移/现服务发布，核对默认关与原预算、旧成绩/计划；文档说明覆盖限制与管理入口。 | 中 |

测试始终在隔离worktree临时库执行。

## 3. 并行安全组

| 组 | 任务 | 前置 | 写集规则 |
| --- | --- | --- | --- |
| A | T01、T02、T09的红测/契约骨架 | 评审及API契约固定 | H/P/FE互斥 |
| B | T03→T04、T05、T06 | A；P等待resolve_input_page接口 | H/P/I独占；I只接线不改H/P内部 |
| C | T07→T08、T09→T10 | B核心接口已绿 | I与FE互斥；同owner顺序写 |
| D | T11 | C | QA只写专项反例和报告；发现问题交owner修复 |
| E | T12 | 所有门禁绿 | 部署单owner，无并行生产写入 |

## 4. Contract Matrix

| ID | 承诺 | UI / Copy | Client Payload | Server Schema / Persistence | 业务规则 | 证据 |
| --- | --- | --- | --- | --- | --- | --- |
| CM1 | 比较真正完成范围 | 起止日期+依据 | start_date/end_date成对 | range入preview指纹/子batch/job | 不用活动目标，显式日期不漂移 | history+API+browser |
| CM2 | 缺档不伪装完成 | 保存后先准备、错误期号 | 原候选及range | history state/revision/manifest | 全段+100期连续且coverage可信才ready，零部分成绩 | history+adversarial |
| CM3 | 同输入一次长区间 | 已准备/核对期数、队列 | enqueue/原state动作 | history_input+既有queue/cursor | >90天不断轮、同revision、暂停不丢 | integration+browser |
| CM4 | 默认清理/可长期保存 | 当前持久状态+草稿开关 | retain_history | storage_policy+history_sources | 未启用不扩采；已存长期资料保护；不改计划 | policy+API |
| CM5 | 关闭必须明示 | 页内确认恢复按需清理 | confirm_release=true | revision+receipt | 未确认零写入；active pin继续 | policy+browser+adversarial |
| CM6 | 可调预算且可恢复 | MiB/占用/物理空余 | budget_mib | 持久budget，所有writer统一 | 旧满预算仍可调高；空间不够暂停不删 | policy+integration |
| CM7 | 权限与重试 | 并发错误、未知结果可核对 | request_id/expected_revision | admin会话、user_id、收据 | 非admin拒绝，跨用户来源不泄露，同请求不重复 | API+browser |
| CM8 | 旧数据不变 | 旧组未获新完整性证明 | 不新增计划字段 | 旧统计/series保持 | 升级不重跑、开关不启动实验 | migration/regression+上线快照 |

## 5. Evidence Waves

机器命令详见waves.json。开发者创建行为测试后，先运行并确认失败来自功能缺口而非导入/拼写错误，再实现；不要把“模块不存在”当唯一红测。wave是验收检查点，不要求互斥分支的开发者互相空等；跨依赖集成前必须相应绿。

| Wave | 范围 | Owner | 退出条件 |
| --- | --- | --- | --- |
| W1 | schema/日期/policy契约 | H/P/I | 默认/迁移/并发行为绿，旧账无变化 |
| W2 | 输入证明/队列/冻结运行 | H/I | 缺档零模拟、可信cache可用、全读取固定、长段暂停恢复绿 |
| W3 | 长期采集/清理/预算 | P/I | 关闭仍保护任务、物理空间不足暂停、满预算管理恢复绿 |
| W4 | API与用户主流程 | I/FE | 真实临时API+桌面/手机浏览器；权限/未知响应/关闭确认绿 |
| W5 | 回归与发布 | Q/D | 全相关回归、覆盖证据、旧统计/计划不变；未解决P0/P1为零 |

**STATUS**: DONE  
**REASON**: 写集、跨层承诺、风险及可执行门禁已确定，可按owner进行隔离开发。
