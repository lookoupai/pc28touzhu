# 前端实施与验证

## 结果

- 比较抽屉增加明确起止日期，默认采用服务端 `range`；支持3660天以内范围，日期/条件/候选变化重新预览，保存带明确日期。
- 预览说明配置有效不代表输入完整；新组/队列显示准备、核对、异常、空间暂停和真实期数，暂停意图优先。旧组显示未经过新完整性校验。
- 系统存储区增加长期保留开关、MiB预算、物理空间、来源覆盖；缺少政策响应时禁用控件，所有名称/错误用textContent呈现。
- 关闭需要页内确认，取消不提交；预算非法、并发版本冲突、明确空间不足均可保留/修正草稿。概览刷新不覆盖正在编辑值，显式刷新核对最新政策。
- 比较与政策的未知响应保留原请求，锁定原载荷并提供显式重试，避免改日期后重建重复组。已有每日计划没有新增调用。

## RED → GREEN

1. 新Chromium用户路径先失败：`比较应提供明确起止日期`，页面无 `labCompareStart`。实现后完整路径通过。
2. 创建响应丢失测试先失败：日期字段仍可编辑。实现原提交快照与显式重试后通过，重试POST内容完全相同。
3. 新准备阶段主状态测试先失败：仍显示“等待运行额度”。改为准备/核对状态与“完整输入准备时冻结”后通过。
4. 明确空间限制响应测试先失败：预算被当成未知提交锁住。对已知 `storage_limit` 显示确定失败并允许修改后通过。

## 自动化证据

- `node tests/test_rule_lab_history_ui.cjs`：通过。真实Chromium及现有临时WSGI/SQLite；实际日期预览/长区间草稿/设置开关/关闭确认/幂等重试。为独立验证默认已完成日期和不同准备阶段，GET响应做明确局部契约变体；状态变体不作为后端完整性验证证据。
- `node tests/test_rule_lab_self_service_ui.cjs`：通过。原模板、批量新建、队列暂停和选择性比较DOM回归。
- `node tests/test_rule_lab_self_service_browser.cjs`：通过。原真实浏览器模板CRUD、响应丢失重试、批量草稿、队列、比较、权限失效、移动端回归。
- `node --check src/pc28touzhu/ui/rule_lab.js` 与 `rule_lab_self_service.js`：通过。
- 新测试还覆盖：非法/倒序日期不POST、日期修改禁用保存、>90天日期保留、ready不冒充完成、缺档/空间错误、暂停状态不称正在准备、来源列表10项展开与XSS、预算0报错、关闭取消无POST、409保留草稿、概览刷新保留草稿、显式刷新更新、Space切换、390px无横向溢出。
- 内部截图：`/tmp/pc28-history-ui-evidence/storage-policy-mobile.png`，已人工检查，表单/错误/按钮在390px正常换行。

## 变更范围

前端仅改 `rule_lab.html`、`rule_lab.css`、`rule_lab.js`、`rule_lab_self_service.js`；新增 `tests/test_rule_lab_history_ui.cjs`。全部位于隔离工作树 `/tmp/pc28-rule-lab-history-retention`，未修改线上、未部署、未提交。

STATUS: DONE
