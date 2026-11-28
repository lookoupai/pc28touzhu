# W2 倍投执行与研究链证据

## 摘要

- T04～T09实现完成，未写W3页面、未开放过关，root最终W2门禁已通过。
- W2绿门禁6条命令全部exit0：205项Python发现（5个模块组各不重复导入TestCase，报告模块重复发现已移除），203通过、2个既有可选外部环境跳过、0失败；旧经济golden相等。
- 资金均注/倍投已使用真实逐期worker、原子预占/结算/跳过/风控与暂停恢复；策略对照API建立真实2～3个账户并由原队列计算。
- root独立18项预检及28个Python AST/diff/核心代码review已通过；完整证据记录在/tmp/pc28-staking-release。

## 实现及行为证据

真实来源/临时SQLite覆盖10→20→40下注及109.92余额、两套赔率独立层级、均注足本金与旧逐笔路径一致、25本金首亏后停投保留15但继续全部输入扫描、封顶新证据、日停止首期稳定、live暂停后结算、skip退占款、事务中途失败及两连接重复结算。真实策略组排队完成，资金耗尽候选仍与基准共同输入一致、可比较。

API包括options.staking与/staking-studies/preview、/staking-studies，固定均注基准＋最多2候选；所有来源条件、赔率、风险被冻结。源修订/容量/权限失败不创建部分组；同请求并发/丢响应仅创建一次；最后study INSERT失败全库旧值与水位/收据回滚。新组source指自身baseline且origin独立，旧来源删除与整组删除均通过。

配置传播覆盖普通/批量创建、编辑/复制、旧两种风险对照入口、收藏保存/源删除后的新建、排名完整Policy及原start_date分组、月度实际金额/冻结本金、CSV身份与资金摘要。已有risk-policy入口在funded上下文拒绝legacy，避免绕过资金预占；funded草稿显式切回{}会清理旧配置和重建runtime。旧金额scale/keep接口对funded返回409并指向新建版本，不能偷用线性换算。

跨月归档测试在第2层2000分pending处切段，完整冻结上下文与资金状态进入检查点；每tick重启、等待期间及追加后都与一次段计算完全相同。资金终态追加不复活。归档重测在完整暖机证据存在时保留Policy并新建初始账户，不复用旧余额。

## TDD与测试范围

- `/tmp/pc28-staking-release/W2-engine-red.json/log`：14条创建/worker/API在实现前失败，缺资金payload/新路由。
- `/tmp/pc28-staking-release/W2-reports-red.log`：资金摘要、月度actual、风险编辑保护、排名分组及风险study传播缺失，实际失败。
- `/tmp/pc28-staking-release/W2-replay-red.log`：在完整真实输入档案下，新重测缺staking_policy，实际失败；实现保留/初始化后通过。
- `/tmp/pc28-staking-release/W2-owner-green.json`记录6条实际argv、退出码、耗时与日志：9＋9＋24＋60＋103项Python；60项旧套件中的2个指定外部环境测试沿原条件跳过；另1条经济golden比较通过。
- root独立fixture修正仅修复测试暖机日期与trace缺stake字段，不改变业务断言；修后全部root行为通过。
- 增补的bulk/queue/跨段用例部分在已有实现上直接通过，如实记为回归证据，不冒称红测。
- 编译/diff通过；没有本阶段UI、覆盖率或完整全项目通过声明。

## 变更范围

运行代码：api/app.py；domain/rule_lab.py、rule_lab_risk.py、rule_lab_staking.py、rule_lab_monthly.py；rule_lab_worker.py；services/rule_lab_staking/store/service/management/bulk/favorites/research/observation/series.py。新增worker/API/reports/continuation专项tests。domain.rule_lab_observation与templates本波无需改动，资金观察字段在service层添加，模板继续只负责原条件/风控。

## 后续约束

W3只接页面。W4再开放过关，必须审计所有normalize_risk_policy调用（排名、risk_variants、_risk_snapshot、_insert_batch、archive replay等），将自然退出上下文明确传递；默认旧均注校验仍严格。无生产写入、提交、安装、调度或资源变动。

**STATUS**: DONE

**REASON**: W2 owner及root门禁已通过，W2已完成；等待W3派发。
