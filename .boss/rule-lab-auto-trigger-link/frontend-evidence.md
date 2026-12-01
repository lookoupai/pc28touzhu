# 前端交付证据

## 摘要

实验详情、候选收藏、创建抽屉及自动规则出处闭环已实现。预览展示实际金额、赔率、单轮/日风控及过关结构；新建与既有方案保持区别，保存未启用。真实临时 WSGI/SQLite Chromium 验证通过，不向真实来源请求，不创建生产对象。

## 实际红绿记录

| 验证 | 命令 | 实际退出/结果 |
| --- | --- | --- |
| 初始红测 | `node tests/test_rule_lab_auto_trigger_ui.cjs` | 1：实验详情缺创建入口；`/tmp/pc28-link-ui-red.log`保存初次断言 |
| 原请求关闭重开红测 | 同上，新增关闭重开行为后 | 1：原草稿2元被恢复为默认1元；实现pending请求按origin保留后绿 |
| 不完整成功响应红测 | 同上，模拟保存返回空对象 | 1：错误显示`当前undefined`；校验Created shape后保留unknown及相同请求重试 |
| 新DOM最终 | `node tests/test_rule_lab_auto_trigger_ui.cjs` | 0；1脚本，通过/失败/跳过=1/0/0；方案选择、预览失效、差异确认、原请求重试及关闭重开、不完整响应、XSS、403清空 |
| 真实浏览器初始红测 | `node tests/test_rule_lab_auto_trigger_browser.cjs` | 1：规则页缺出处区；实现来源展示后进入下一行为 |
| 手机布局红测 | 同上 | 1：新radio被现有input宽度样式撑开；追加本功能radio/checkbox特异样式后绿 |
| 真实浏览器最后完整执行 | `node tests/test_rule_lab_auto_trigger_browser.cjs` | 0；1脚本，通过/失败/跳过=1/0/0；完整路径如下 |
| 原实验布局 | `node tests/test_rule_lab_layout_ui.cjs` | 0；1/0/0，原抽屉/焦点/过滤/对比风险上下文保持 |
| 原研究工作区 | `node tests/test_rule_lab_research_ui.cjs` | 0；1/0/0，真实排名/收藏/批量改名/质量分页 |
| 原规则周期及条件编辑 | `node tests/test_cycle_ui.cjs` | 0；4组通过/0失败/0跳过，含真实 WSGI/SQLite保存与零jobs |
| JS语法 | `node --check src/pc28touzhu/ui/{auto_triggers,rule_lab,rule_lab_research,rule_lab_auto_trigger}.js`逐个执行 | 全部0，无输出错误 |
| 差异空白检查 | `git diff --check` | 0 |

真实浏览器使用 `tests/rule_lab_auto_trigger_ui_server.py` 启动独立临时 source/lab/business SQLite，与真实会话和API交互。所有网络限定 fixture origin；上游或其他外网请求被中止。DOM测试使用契约响应，仅用于快速状态反例，不替代真实API证据。

## 真实浏览器断言

- 只有同源过关方案时，新建组合均注，创建方案inactive/unstarted、规则inactive；原过关策略与状态完整保持。
- 预览修改金额后保存失效；重新预览和差异确认才能保存。
- 保存已commit但响应被中止，原请求重试返回同规则/方案，数据库数量不重复。
- 从规则进入来源实验精确版本；实验反查对应规则。
- 选择已有双腿过关，只采用条件；预览明确10元、结构B、单轮止盈12元，原方案不改。
- 从无条件实验创建规则，在原规则编辑器显示always、阈值隐藏，保存后仍是always。
- 修改已创建规则条件后，出处显示“条件已调整”，保留原7期条件。
- 收藏对应平台尚未接入来源时，一次补齐来源/方案/规则；成功显示先启用来源；来源名包含HTML作为文本渲染。
- 390×844手机无页面或抽屉横向溢出，Escape确认关闭返回可见批次选择器。
- 全流程JavaScript异常0，执行任务0，规则运行轮次0。

## 实际截图

`/tmp/pc28-rule-link-ui-evidence/`：

- `adoption-form-desktop.png`：桌面配置表单顶部。
- `adoption-desktop.png`：桌面实际配置/赔率/差异预览。
- `rule-origin-desktop.png`：规则出处、冻结配置和变化区。
- `adoption-mobile.png`：390宽手机预览与保存操作。

已人工查看四张实际图片，文字可读、无控件重叠或截断。

## 已知基线限制

额外运行 `node tests/test_group_ui.cjs` exit1，失败发生在未修改的autobet订阅页mock缺少`launch_workflow`能力字段，页面拒绝保存。生产目录原基线 `/www/wwwroot/pc28touzhu` 同离线命令同样exit1，错误相同“保存与启动分离尚未在服务端生效”；无生产读写。未修改该无关测试/页面，也未将其算为通过。原自动规则条件编辑由cycle UI真实API测试与本次always浏览器覆盖。

本报告不声明JavaScript行覆盖率或Lighthouse成绩。出处的创建时实际赔率快照新增字段由backend提供，前端已兼容接入，最终root独立浏览器执行绑定发布前代码。

STATUS: DONE
REASON: 新旧相关DOM与真实API浏览器闭环已通过，边界失效路径实际验证，产品UI已冻结等待root最终验收。
