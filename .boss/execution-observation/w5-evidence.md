# W5 独立限时试跑证据

2026-12-03。9个已授权源码/测试路径，含root批准追加的DOM与浏览器测试；加法schema仅平台库`execution_trial_leases`。

- RED：新API不存在返回404，8条新增lease行为失败，无lease原流程通过；另“截止后同payload重试”先400失败。界面截止输入缺失断言先失败。
- 首后端GREEN：9条lease测试 / 7.205s。
- 最终后端GREEN：60 tests / 49.449s，通过12条lease、19条配对API、25条实际采集、4条选定crossday；日志`/tmp/pc28-execution-observation-w5-final.log`。
- DOM：截止时间固定按北京时间转UTC、保存后展示、关闭采集保留期限、原精确重试/权限清理均通过。
- Chromium：沿用同一真实临时fixture，在规则inactive/实验paused/0job时通过界面设置3天截止，验证未激活业务；随后4期跨日执行与导出；关闭采集后期限仍存在，规则和实验运行状态保持。桌面/390宽移动流程通过，日志`/tmp/pc28-execution-observation-w5-browser.log`。
- `node --check`、Python编译、`git diff --check`通过；新增测试0644。

截止门禁在新轮入口、派单统一admission、事件冻结入口、pending领取、末端authorize中检查。lease在版本兼容返回之前检查，变成v1也不能绕过；无lease保持旧行为。已发送/未确认记录过期后可报告delivered并正常结算；删采集session或关闭/过期采集不会删除独立lease。已保存同run_until在到期后重试返回expired事实，不延长期限。

真实目标选择尚未确定。该波没有生产写入、启用规则、启动实验或外部发送；root独立复验后执行最终QA与已授权默认关闭发布。

Root独立门禁：W5范围加22项存储测试共82项通过，84.563s，0失败；日志 `/tmp/pc28-execution-observation-w5-root.log`。使用既有coverage对两个新共享核心测量，无新依赖安装。
