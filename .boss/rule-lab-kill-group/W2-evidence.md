# W2 真实回放和持久状态

`W2-red.log`记录真正worker原先不能生成杀组决策。新增逐期实际来源、整组预占/结算、被冻结的三笔、时段配额、跨日及信号可用时间。升级schema9→10仅增加预测external_fetched_at、timing_conflict两列，不改旧输入hash。维护脚本兼容新版本。

`env PYTHONPATH=src python3 -m unittest tests.test_rule_lab_kill_group_domain tests.test_rule_lab_kill_group_entry tests.test_rule_lab_kill_group_worker.KillGroupWorkerTests tests.test_rule_lab_kill_group_continuation tests.test_rule_lab_kill_group_migration tests.test_rule_lab_staking_worker tests.test_rule_lab_realistic_continuation tests.test_rule_lab_staking_continuation tests.test_rule_lab_archive`：62项、0失败、0跳过，退出0；`/tmp/pc28-kill-group-release/W2-green.log`。

跨月红测暴露暖机seed丢抓取时间和续算方向仍按单玩法比较；修复后连同pending三笔、资金余额、窗口配额、日界重开保持完整/分段一致。日界反例进一步确认按实际决策日期，不能用未来开奖日期提前关轮。临时数据库触发器只供测试记录完整投入路径，产品仅保留最近一期组注依据。

QA追加反例：不同存档视图不能共用按来源/时刻索引的feature缓存；改为同次history读取内局部复用。主动方向筛选记录到策略未准入统计，不能污染数据缺失。冻结的原组合、发布时间、可用时间、决策时间、配额日期在提交处验证；三笔错误金额无法修改账户。实际资金比较队列完成且共同输入可比。

生产只读副本两次初始化验证：30表203301行全部原列不变、9续算及6收藏身份不变、完整性和外键通过；`migration-final.json`。副本检查不启动worker、不写生产。

**STATUS**: PASS
