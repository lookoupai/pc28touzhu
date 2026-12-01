# 实验创建自动触发规则：独立 QA 验证

## 摘要

- **验证结论：通过，可进入发布准备。** 独立权限/事务/出处/迁移反例23项通过；完整Python发现集1613项中1611通过、0失败、2项既有显式生产副本环境检查跳过。
- 完整集运行期间最后补充了“创建时实际结算快照”一处持久字段及对应测试；最终代码以6组目标测试54项全绿补验，不将这些重复执行计入1613个独立用例总数。
- 新联动服务实测可执行行覆盖471/526，**89.54%**。使用标准库trace，属于行覆盖而非分支覆盖，不声明整个历史仓库或JavaScript覆盖率。
- 前端真实临时WSGI/SQLite Chromium、相关DOM/周期编辑流程通过；root最终浏览器复核负责绑定发布前代码。没有在生产创建规则、修改实验或发送消息。
- 原有额外`test_group_ui.cjs`的旧mock能力字段失败已由Frontend在基线复现，非本次变更；本次相关新旧用例无未解决失败。

## 验证范围与实际命令

全部命令工作目录：`/tmp/pc28-rule-lab-auto-trigger-link`。Python证据目录：`/tmp/pc28-rule-link-qa-evidence/`。

| 范围 | 实际命令 | 退出码 | 通过／失败／跳过 | 失败详情及证据 |
| --- | --- | --- | --- | --- |
| 独立反例与迁移 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_auto_trigger_qa tests.test_rule_lab_auto_trigger_migration` | 0 | 23／0／0 | 8.829秒；用例见两测试文件 |
| 完整发现集分片0 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 /tmp/pc28-rule-link-qa-evidence/run_full.py --shard 0` | 0 | 805／0／2 | 188.324秒；`full-0.json`、`full-0.log` |
| 完整发现集分片1 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 /tmp/pc28-rule-link-qa-evidence/run_full.py --shard 1` | 0 | 806／0／0 | 238.412秒；`full-1.json`、`full-1.log` |
| 最终代码目标测试及覆盖 | `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 /tmp/pc28-rule-link-qa-evidence/run_target_trace.py` | 0 | 54／0／0 | 24.835秒；`coverage.json`、`target-tests.log` |
| 新DOM状态契约（Frontend/root） | `node tests/test_rule_lab_auto_trigger_ui.cjs` | 0 | 1脚本／0／0 | 原请求重试、关闭重开、错误响应、403、XSS，见frontend-evidence |
| 真实浏览器（Frontend，root再复核） | `node tests/test_rule_lab_auto_trigger_browser.cjs` | 0 | 1脚本／0／0 | 真实API与SQLite、1440与390宽，见frontend-evidence和实际截图 |
| 原实验布局（Frontend） | `node tests/test_rule_lab_layout_ui.cjs` | 0 | 1脚本／0／0 | 无 |
| 原研究工作区（Frontend） | `node tests/test_rule_lab_research_ui.cjs` | 0 | 1脚本／0／0 | 无 |
| 原周期及条件编辑（Frontend） | `node tests/test_cycle_ui.cjs` | 0 | 4组／0／0 | 无，含真实WSGI保存 |
| 差异检查 | `git diff --check` | 0 | 不适用 | 无空白错误 |

root已独立执行新DOM、一次真实浏览器及53项W1核心，退出均0，日志分别为`/tmp/pc28-rule-link-root-dom.log`、`/tmp/pc28-rule-link-root-browser.log`、`/tmp/pc28-rule-link-root-core.log`。最终再次执行 `node tests/test_rule_lab_auto_trigger_browser.cjs`，退出0，新增“出处采用赔率单元格实际含4.32”断言通过；证据 `/tmp/pc28-rule-link-root-browser-final.log`。桌面、手机、新建/复用/收藏/来源、精确重试、always编辑、条件偏离、深链及零派单均在最终代码复核通过。

完整发现集按模块平衡为两子进程，发现1613个测试ID、独立ID同为1613，没有去重任何ID或跳过失败用例。两分片同时运行，最长238.412秒；不把两分片耗时相加伪称墙钟耗时。

两项跳过均在`ContinuationProductionSnapshotQaTests`：未提供`RULE_LAB_MIGRATION_SNAPSHOT`及只读来源路径的历史生产副本审计。它们不计为通过；本次独立加表迁移、实验全表保持和真实续算设置保持已用临时数据库执行，正式生产备份/副本检查仍由发布流程完成。

## 独立反例及修复证据

- **同源识别与权限**：同ID不同站点、错predictor、路径前缀/后缀伪装、performance URL跨站或错ID均不可采用；他人私有来源与投递目标拒绝且零写入。公开预测器撤销共享后禁止新建，已提交请求仍可读取原收据。
- **实际玩法**：普通仅大小及单玩法大小过关不能采用组合实验。按用户确认的条件采纳范围，能消费组合信号的双腿过关允许，但预览明确双腿组成及结构，原订阅不改。此边界由root澄清后拆分测试，非删除失败断言。
- **事务与幂等**：3个线程用同request ID提交，仅1次created、同一规则/方案/出处；规则插入后注入故障，来源、方案、路由、规则及收据全部回滚，原请求之后可成功提交。不同内容复用请求键拒绝。
- **预览稳定与过期**：实验结果、游标或更新时间变化不会使纯配置预览失效；所选订阅金额改变使旧预览409，且不产生新对象。
- **永久出处与偏离**：原实验删除后收藏可用；原规则物理删除后重试返回deleted且无有效规则链接。名字变化不误判条件变动，条件/动作/订阅/来源身份变化能标偏离；完整快照保持原条件。
- **真实问题A，红→绿**：同source ID的URL改指向另一个预测器，原实现仍显示一致；修复后冻结并比较无凭证的来源身份，独立QA通过。
- **真实问题B，红→绿**：收藏原实验已删除，创建结果原先仍返回可用实验链接；修复为只读核对真实存在性，删除时false和空链接。
- **真实问题C，红→绿**：杀组fullpay目录含tuple/整数键，经JSON持久化后误报退本定义变化；以JSON语义规范化比较后允许正确创建，真正退款规则改变仍阻断。
- **杀组方向**：均注/倍投filter只保留所选方向，创建后路由keep不扩大为全方向；过关fixed与filter各自保留；普通固定排除方向无法表达时明确阻断。
- **只读与输入边界**：出处GET不调用实验库initialize；缺少实验库时不创建目录/文件，状态unknown。畸形Origin类型、伪造user_id/条件/URL/active字段400；响应及快照不包含测试凭证哨兵。
- **最后赔率展示增量**：默认目录赔率没有odds_overrides也保存实际`creation_settlement_snapshot`；后续目录修改不改变已保存4.32赔率。此项在完整集之后新增，最终54项中验证通过。

初轮独立19项中的已知问题修复后全绿，再追加杀组4项形成最终23项；没有删除失败用例、降低断言或添加skip。一次外置trace脚本因未把工作目录加入`sys.path`导致6个模块导入失败，修正runner后执行54项通过；这是测量脚本路径修正，不是产品测试变更。

## 数据保持与迁移

`test_rule_lab_auto_trigger_migration.py`实际验证：

1. 临时主库包含既有来源、订阅及规则；模拟迁移前没有`auto_trigger_lab_origins`，两次初始化后所有既有表行值、schema、版本保持，新表为空，无阻止旧规则删除的外键。
2. 创建和查询出处前后，整个实验库的表、schema、成绩、冻结定义、游标和开启中的续算系列完全一致；系列capture/compute及00:10设置保持。
3. `(user_id,source_experiment_id)`关联查询实际使用索引；普通规则的lab_origin为null，列表不携带完整快照。

本次未修改实验worker、实验库schema、历史条件或续算算法。测试使用隔离临时数据库，未复制2GB生产主库进行无界扫描。

## 覆盖率及性能

新模块`services/rule_lab_auto_trigger.py`最终471/526可执行行=89.54%，`coverage.json`记录全部未覆盖行。未覆盖主要为部分数值校验、无显式origin配置的推导分支、较少见的策略阻断和读取缺失分支；核心新建/复用/来源补齐、并发、事务回滚、权限、来源快照与漂移均有真实数据库证据。整个历史Repository/WSGI文件不以其数万行作为本功能覆盖率宣称。

40次顺序临时SQLite读取采样：预览P50/P99=19.658/27.435ms，出处详情10.366/11.379ms，关联列表10.820/11.741ms；记录在`performance.json`。这是一个出处的小型fixture读路径，不是生产规模负载测试，也未声称长期内存或Lighthouse分数。

最终Python源与独立测试SHA256见`final-source-hashes.json`；root后续最终diff/浏览器验收负责与发布提交绑定。

## 合同矩阵落实

| 合同 | 证据 |
| --- | --- |
| CM1 实验/收藏具体版本 | 后端服务/API、收藏删除源独立QA、真实收藏浏览器 |
| CM2 条件准确映射 | 新20期样本=20映射、既有窗口校验回归、always普通/过关及guard测试、always编辑浏览器 |
| CM3 同源复用/新建 | 跨站反例、实际玩法兼容、既有策略/状态保持及浏览器 |
| CM4 缺来源补齐 | 新公开来源不克隆凭证、inactive状态、收藏补来源浏览器 |
| CM5 明确配置差异 | 每日不限→实盘有限、资金/双腿/杀组方向与赔率测试、预览展示 |
| CM6 单事务幂等 | 并发3线程、故障回滚、同键冲突、删除收据、丢响应浏览器 |
| CM7 保存未启用 | 新对象状态断言、execution_jobs/runs始终为0 |
| CM8 双向出处/偏离 | 来源身份、条件/动作/策略、删除/unknown、深链浏览器 |
| CM9 历史保持 | 独立完整实验表及开启续算保持、加表重复初始化、旧完整Python回归 |
| CM10 权限与渲染 | 真会话/API越权、严格字段、秘密哨兵、DOM/XSS、手机焦点及无溢出 |

**STATUS: DONE**

**REASON:** 本功能最终目标测试、独立反例、兼容迁移及相关真实浏览器均通过，完整Python回归无失败；明确保留既有环境skip、无关旧UI基线失败与未做测量范围，交root最终发布验收。
