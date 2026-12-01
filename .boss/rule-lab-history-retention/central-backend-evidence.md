# 中央后端集成证据

## 摘要

- 在隔离工作树 `/tmp/pc28-rule-lab-history-retention` 实施，未接触生产数据、未部署、未提交 Git。
- 新风控组先准备完整输入；两种创建入口均注册任务，日期参与预览版本，草稿不计算，排队准备不占模拟运行额度。
- 新组读取、历史窗口、决策准入、结算、证据和日期水位都采用冻结输入；共享热缓存的后续冲突不污染已经冻结的比较。
- 新组完成后可以接管原增量机制，首次暖机/快照来自冻结档案，随后优先使用新的续算段；不自动开启每日计划。

## 红测

`PYTHONPATH=src python3 -B -m unittest tests.test_rule_lab_history_integration -q`

最初7项：6失败、1错误，原因分别为无实际完成日期字段、不支持长区间日期、未准备即启动子方案、旧创建入口无保护、已归档6条预测仍完成、没有冻结输入、没有存储政策API。失败验证发生在实现之前。

追加红测：`test_frozen_comparison_ignores_conflicting_shared_cache` 复现同一冻结输入因热缓存冲突而`comparable=false`；`test_matching_partial_evidence_is_not_complete_comparison` 复现各方案相同部分evidence仍被判可比。均已修复。

预算并发独立审查复现：写事务开始之前读取政策，另管理员可在其后降低预算，导致政策64MiB而写cap仍819.199MiB。现改为先`BEGIN IMMEDIATE`，同连接读取政策并用事务局部预算设置页上限；设置控制事务仍有有限512KiB空间，用于满旧预算后提高预算/确认关闭。

## 已完成修改

- Store：新表初始化、动态预算、控制事务、默认区间、新组元数据和严格可比门禁、独立`history_input`上下文、记账时冻结内容验证与热缓存隔离。
- Bulk/service/API：成对起止日期与日期预览hash、默认已完成边界、创建准备任务；`POST /storage/policy`，`GET /storage`及overview按当前管理员过滤来源名称。
- Queue/worker：准备ready前不启动；错误/重试沿用队列；200期/现有tick预算内执行准备和长期保存；所有相关读取走同一冻结视图。
- Management：删除组时有界删除准备记录；长期保留开启后删除最后引用不清理长期档案；关闭时按既有依赖恢复清理。
- Series：仅新冻结组首次接管用档案暖机、快照与覆盖；没有既有series消费者的准备来源建立已消费边界，避免从0回采；已有series优先，不受原manifest截止限制。

## 绿测

`PYTHONPATH=src python3 -B -m unittest tests.test_rule_lab_history_integration tests.test_rule_lab_comparison tests.test_rule_lab_series -q`

45项通过，58.315秒。包含：

- 默认已完成段日期，不读取活动追加目标；长区间日期保存与过期预览拒绝。
- 草稿不运行、准备不启动子方案且不阻塞其他普通批次、失败显式重试、暂停保持准备进度、删除释放任务。
- 预测归档缺口阻止全部模拟；准备后删除上游全部预测/开奖仍完整计算。
- 热缓存冲突与修订日期不改变冻结结果，旧热缓存内容不被覆盖；冻结组完成后可接管续算跨过原截止，自动开关保持关闭。
- 相同但部分输入证据不能冒充完整可比区间。
- 管理接口匿名401、普通用户403、幂等、并发版本冲突、关闭确认、重启读配置；实际双Store交错预算修改遵守写锁与新的页上限。
- 原比较原子创建、幂等和旧组队列/源修订兼容；原series回归通过。

旧`test_rule_lab_comparison`中的队列与旧源修订用例明确构造“升级前无manifest持久组”测试兼容；不是伪造新组ready。新增完整输入组路径由新的真实临时库集成/QA测试覆盖。

`git diff --check`通过。完整规则实验室回归、UI/E2E、覆盖率与部署由QA和父代理统一执行。

## 状态

**STATUS**: DONE
**REASON**: 中央接线及相关回归已通过，等待统一完整QA结果并随时修复新发现。

补充资源压力回归：旧预算页上限已饱和、100个长中文来源登记及幂等回执可超过原64KiB控制余量，新增测试先复现503，再将控制余量固定512KiB并要求物理剩余至少2MiB；提高预算和重试均成功。

## 完整回归发现的旧fixture适配

首轮全规则实验室743项中3失败、2错误经定位为测试数据语义变更：两个只读/收藏测试在结束日当天新建“完整日比较”，改为结束后次日创建；观察报表和队列公平性通过手写成绩/状态模拟旧组，明确标记升级前无manifest的持久数据；旧共享输入缺口重捕测试原本依赖“首次创建即已追平的stream”，新prepare会更早建立该stream，故将此旧组兼容场景也明确为升级前持久组。全部原断言保留，没有伪造ready，也没有放宽缺档条件。

缺口重捕额外实证：新准备组该场景的流`after=1160/covered=1100`，低于目标1106时合法显示`waiting_inputs`；原旧fixture流`covered>=1140`才进入随后完整性检查显示`archive_gap`。在临时诊断中继续原测试，新组同样自动补采至1106、所有子方案证据一致、计划/ID不变、来源旧批次仍仅处理1期；不是重捕功能回归。

适配后五模块：`tests.test_rule_lab_continuation tests.test_rule_lab_favorite_status tests.test_rule_lab_observation_api tests.test_rule_lab_queue` 24项通过；`tests.test_rule_lab_capture_gaps` 6项通过。完整无覆盖率回归由QA接续执行。

另新增新准备组的独立共享流回归 `PreparedStudyGapIntegrationTests.test_prepared_study_repairs_a_later_shared_stream_without_changing_plan`：起始核对`covered=1100`对应`waiting_inputs`，随后自动修复至1106，原计划、实验ID、各子方案输入证据及来源旧批次计数均保持。此测试1.935秒通过，补足了旧组fixture适配之外的新路径实证。
