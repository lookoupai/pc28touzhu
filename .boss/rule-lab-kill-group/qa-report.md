# 杀组实验室验收

## 摘要

- 最终Python全量1516项：1514通过、0失败、2个原有外部快照条件跳过；三个互斥模块分组均实际退出0。
- 19组全部实验室DOM/真实浏览器验证均退出0，包括新杀组创建、实际worker结果、编辑、资金对照与手机显示。
- 五个核心资金/组注/时段模块可执行行965/1016，覆盖94.98%；不声称分支或JavaScript覆盖率。
- 生产副本30表203301行全部原列、9续算配置和6收藏身份不变，schema10重复初始化、外键及完整性通过。
- root独立实施和复核；未修改实盘业务配置，没有自动创建实验、日程或外部消息。

## 命令与原始证据

工作目录`/www/wwwroot/pc28touzhu-lab-kill-group`，证据根目录`/tmp/pc28-kill-group-release`。

|范围|命令|退出码|通过/失败/跳过|失败详情|
|---|---|---|---|---|
|全量Python分组0|`python3 /tmp/pc28-staking-release/run_python_checks.py --source-root /www/wwwroot/pc28touzhu-lab-kill-group --shard 0 --shards 3 --output /tmp/pc28-kill-group-release/python-final-0.json`|0|483/0/0|无|
|全量Python分组1|同上，`--shard 1`及`python-final-1.json`|0|501/0/2|无|
|全量Python分组2|同上，`--shard 2`及`python-final-2.json`|0|530/0/0|无|
|界面/浏览器|对`tests/test_rule_lab*.cjs`排序后逐个`node <文件>`，全部19个完整文件名及退出码见`ui-final.json`|全部0|19组/0/0|无|
|核心覆盖|`python3 /tmp/pc28-kill-group-release/measure_coverage.py`|0|141/0/0|无；见coverage-final.json缺行列表|
|旧数据副本|`python3 /tmp/pc28-staking-release/verify_migration.py --source-root /www/wwwroot/pc28touzhu-lab-kill-group --baseline /tmp/pc28-kill-group-release/baseline-schema9.db --fingerprints /tmp/pc28-kill-group-release/baseline-fingerprints.json --expected-schema 10 --output /tmp/pc28-kill-group-release/migration-final.json`|0|1验收/0/0|无|
|性能与经济不变|`python3 /tmp/pc28-kill-group-release/benchmark.py`；最终group三模式追加`--sample --root /www/wwwroot/pc28touzhu-lab-kill-group --mode kill_fixed/kill_martingale/kill_win_streak_roll`|全部0|24+3样本/0/0|无|
|发布保护脚本|`python3 /tmp/pc28-kill-group-release/test_release_helpers.py`|0|2/0/0|无|
|差异校验|`git diff --check`|0|通过|无|

`python-accepted.json`验证三个分组的用例ID完整、互斥，以及前后源码指纹一致。最终源码指纹为`6369434dca3dfa0f7876fe561514eb955198765673d508bc1084de1324c37127`；全量运行过程中src/tests/scripts未改动。

两个跳过来自`ContinuationProductionSnapshotQaTests`的显式外部快照环境要求；本次另行执行当前生产副本增量迁移验证，以及临时真实来源的杀组跨月pending/续算验证，没有把跳过计为通过。

## 反例与安全

CM1～CM7均落实：来源反组合派生及固定/过滤；三笔独立金额/舍入、原子总额预占和限额；部分退本覆盖但净亏；chain/all_in与实际kernel对齐；窗口/星期/窗前信号/每日每窗配额；早于来源抓取时间及迟到结算拒绝；跨午夜不提前重开；不同冻结历史的特征隔离；策略筛选不污染输入缺失；实际对照队列保持共同证据可比。

越权401/403/404、字段白名单/上下界、过期预览、幂等重复、冻结方向/时间篡改、三笔汇总不一致和事务故障回滚均有反例。浏览器与WSGI使用临时SQLite，来源公开权限仍检查；测试资源控制器及故障注入为明确的测试隔离，不启动生产投注。手机截图已查看。

旧UI脚本在基线也因已移除布局失败，现改测当前主路径，详情见W3-evidence.md；没有改产品数据或添加跳过来使测试通过。

## 性能及边界

相同100暖机+120目标期、12版本，各模式三次顺序抽样：原回放CPU中位1.4756秒，新旧口径1.4643秒，比率0.9923，经济结果完全相同。杀组最终单次三模式CPU约2.36～2.43秒、峰值约38MiB；同机同时有回归，不能把wall时间解释为生产P99。没有新增依赖、全局监听或无界逐期明细。

这是有限本金、已接纳信号、冻结赔率的回放；真实外部拒单、网络故障、消息实际到达和到账延迟不在模型内。抓取时间缺失时按可取得的来源入库时间判可用，不宣称还原实际接收。实盘续轮注资与旧模拟器注资账本未被偷偷当作有限账户补款。亏损是合法结果，本验收不证明任何玩法优于均注。

**STATUS**: PASS
