# W3 实施证据

2026-12-03。冻结4文件：`execution_observation_service.py`、共享`execution_observation.py`、`api/app.py`、`test_execution_observation_api.py`；另此证据文档。不提交，待root独立复验。

- 首RED：9条真实API行为均返回404而失败，日志`/tmp/pc28-execution-observation-w3-red.log`。
- 首GREEN：9 tests / 9.452s，包括实际实验worker与完整生成规则的12期跨午夜，经真实evaluate/dispatch/report/settlement后调用新比较API；零业务差异、真实时间差独立显示、双方12笔与逐日账相同。
- 反例扩展17 tests / 14.779s通过。
- 最终GREEN：83 tests / 49.143s通过，包含19条API、22条存储、25条真实采集、原实验转规则API与审计回归；日志`/tmp/pc28-execution-observation-w3-final.log`。
- `py_compile`、`git diff --check`通过；新增源码和测试0644。

实现包括：默认关闭、空live/paused实验与inactive完整生成规则先配对；owner/管理员和严格字段；双库同UUID/hash准备与幂等补齐、过期/缺侧不完整；本侧实际配置hash每次事实核对，改后采集再恢复仍保留不完整；记录开关不改业务状态。

比较采用从来源开始期号到冻结结束时刻的候选覆盖，验证来源连续性、末端真实开奖与停更；双方同漏期不能通过。真实必要字段、原lab_daily/规则风险日账、执行event/attempt覆盖均校验。支持详情分页、首业务差异、真实源/开奖/处理时刻、remote acceptance证据范围与未知/受理/拒绝计数。完成窗口为equal；运行中equal_so_far；缺字段/未决/缺侧/停更/提前停止为不完整。JSONL逐页流式导出、固定快照ID与条数，导出中途证据删除显式不完整。

最终反例包含：跨结束边界的下一条开奖跳号、真实非legacy协议仅送达无受理、方向不同但金额相同、双方关键字段同缺、原日账变化、准备超时、未结算、导出途中清理。结束后来源继续增长不会扩大已冻结观察范围。新增schema只有会话`stopped_at`列用于稳定提前停止边界，没有回填/业务表变化。

限制：首版只支持大小/单双均注、无条件/连中连错、单实验完整生成单规则单方案单目标。W4界面与W5独立限时试跑lease尚未实现；真实目标未确定，没有生产写入、激活或外部发送。

Root独立复验：相同命令83 tests / 46.289s，0失败，退出0；日志 `/tmp/pc28-execution-observation-w3-root.log`。
