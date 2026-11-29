# 资金玩法架构

## 摘要

- 沿用Python/SQLite/WSGI及原生JS；无依赖或schema变化。
- 在staking_policy version2添加过关cycle_funding与day_transition；version1缺省值及hash完全保持。
- 正式下注计划与预览共享domain纯函数；费用结算仍用冻结settle_bet，前端只呈现服务端数字。
- 研究创建原子事务冻结每版stake/risk/funding；结果只读派生展示，不按比例换算历史结果。

## 调研/选型

1. 直接调用实盘win_streak_roll整个状态机 vs 保持有限账户并验证纯金额一致：选后者；实盘ensure_daily_state/all_in及new_cycle会补足余额，直接复用会虚增模拟资金。
2. 独立schema表 vs 已冻结JSON version2：选JSON；无新增逐笔长表，日历重开和拨款状态在原原子事务保存。
3. 浏览器估算 vs 后端纯预览：选后端，同一个金额/退本/风控入口，避免比例估算与实际取整偏差。

证据：dispatch_service._build_stake_plan、db_repository结算层级、win_streak_roll.build_period_plan/apply_period_outcome；上次只小金额对照及离线9组证据/tmp/pc28-staking-reanalysis-20261129。

## 数据与规则

normalize_staking_policy接受1/2，缺省1。版本2所有模式允许有限账户自然终止，不更改无资金实验/模板显式退出约束。v2过关增加cycle_funding={mode:'fixed'}或{mode:'equity_percent',percent:0.01..100}；day_transition:'carry'|'restart'。默认固定/延续；配置UI明确展示。余额比例拨款按已结算总余额整数分向下计算，初注及每步依实盘取整到元，尾差保留。比例结果不足1元终止且展示原因，不隐式最小补款。

每轮记录cycle_allocated_cents、cycle_start_day；资金策略v2记录有限停止原因直方图。新日restart在下一有效决策前、pending为0时关闭未完轮(calendar_reset)，归还轮资金（本来已属总余额），保留账户累计净利，再验证当前条件。worker计划与store准入调用同一个prepare日界函数，保证冻结金额一致。

排名/hash已包含完整非空policy与stake/risk；旧hash不变。funding视图新增平均注额、最大实际注额/初始本金比例、累计投注/初始本金周转、投入收益和capital_return并列。policy1的未知历史停止统计不回填假零。

## API契约

Cookie管理员、owner隔离；沿用错误{code,error}400/401/403/404/409。

|方法/路径|输入|输出|
|---|---|---|
|POST /api/platform/rule-lab/staking-studies/preview|原字段+可选stake_amount:number,risk_policy:object,policy_version:1/2；candidates各可选stake_amount,risk_policy，strategy允许fixed/martingale/win_streak_roll及v2拨款跨日|原preview+每variant实际stake_amount/risk_policy/changes/diagnostics；comparison_basis|
|POST /api/platform/rule-lab/staking-studies|上述+name/request_id/preview_revision/enqueue|原创建收据，保存实际每版config及origin_snapshot.common_configuration|
|POST /api/platform/rule-lab/staking-preview|metric,stake_amount,risk_policy,staking_policy,可选settlement_rule_id|当前冻结目录的diagnostics（单独新建/编辑预览）；不写库|
|GET existing detail/study/export|既有|新增只读资金投入与说明；原经济字段不重算|

原参数调用默认version1兼容；新UI显式policy_version2。候选去重按完整stake/risk/funding，不只按mode。比较输入相同仍comparable，但配置不同显示整体方案比较并列出差异。基准同本金且允许手动设金额；不使用本回测结果自动计算所谓等风险金额。

## 预览

有限20层/100关路径，金额上限及JS安全分限制防溢出。倍投显示请求阶梯、连续亏损累计资金、各层命中后该序列净利以及风控/资金/限额实际截断。过关按冻结赔率每种方向正常实赔连续赢，分别列chain/all_in实际资金尾差和累计净利；目标自然结束vs风险关闭分离。退本=金额关数保持（按倍投退款配置处理）。假设路径不是收益预测，不包含命中概率。

## 发布

不改schema，旧副本两次initialize原30表全值及series/favhash保持。原有真实执行服务不改。仅静态与实验worker代码可换时避免不必要API停机；新增API仍须短切换，提前处理执行器API依赖并记录心跳恢复，不宣称PID完全不变。精确提交/只读线上/原规则hash验收。

**STATUS**: DONE
