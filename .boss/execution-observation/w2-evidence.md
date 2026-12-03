# W2 实施证据

2026-12-03；代码写集保持冻结的7文件，未提交，待root独立复核。

- RED：11条runtime测试，9条缺观测事实失败，2条原业务/回滚验证通过；日志`/tmp/pc28-execution-observation-w2-red.log`。
- 组合GREEN：164 tests，83.288s，通过22条store、当时19条runtime、4条选定crossday、原auto_trigger_service/rule_lab_worker；日志`/tmp/pc28-execution-observation-w2-green.log`。
- 随后补资金账本/正常与正规化回执/数值字符串/ignored/reconciliation，最终runtime 25 tests，13.250s通过；日志`/tmp/pc28-execution-observation-w2-final.log`。最终组合门禁由root独立复验。
- `py_compile`与`git diff --check`通过；新源码/测试0644。

已覆盖真实live实验候选/未匹配/缺预测/封窗、接受/风控拒绝挂点、results_only结算删待处理后审计仍在、真实规则开轮/续轮派单、回执、void后迟到delivered再settled、跨午夜日期。相同事实轮询保留首次时刻，不将变化的decision_at加入逻辑key；变化的条件值/输入保留新事实。

采集连接建立/退出、审计session SELECT拒绝、event INSERT拒绝分别注入故障，原业务仍完成。savepoint和绑定conn使原业务rollback不留接受/结算假记录。未持久化的故障保留有界进程健康状态；单例lab/trigger worker保存入口文件lane+启动hash，重启后保守不完整。API与自动worker入口不同，不因正常跨进程观察误判重启；source/dispatch/callback不做PID互比。W3还必须核对预定起止候选覆盖，以及实际业务event/attempt与trace的一一覆盖，不能仅依赖内存状态判断完整。

执行中的配置语义hash核对由W3补齐，必须覆盖改后采集再改回；服务也须检查初始空状态、双侧准备、缺侧/未决与完整窗口。界面与试跑lease尚未实现。没有真实发送或生产修改。
