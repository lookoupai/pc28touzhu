# 后端实现与验证

## 摘要

已实现冻结实验/收藏到自动触发规则的预览、原子创建、反查及持久出处；缺来源可按可信公开导出接入，缺方案可同时创建，新对象均未启用。实验库定义、账本、游标和续算保持。所有行为测试使用临时SQLite，没有向生产库创建规则或发送任务。

## 代码和契约

- `services/rule_lab_auto_trigger.py`：严格Origin/Draft、同源识别、完整参数预览、差异、指纹、单事务幂等创建、出处分页与偏离；对坏配置的旧公开来源安全排除。
- `executor/db_repository.py`：幂等独立表及3个索引，`_ensure_auto_trigger_lab_origins(conn)`可单独用于发布，不扫描或重写既有业务表；无删除阻断外键。
- `rule_lab_service.py` / `api/app.py`：三个POST接口、出处GET和新JS资源；出处GET不初始化实验库，匿名/非管理员/跨账号以及大小、字段错误各有处理。
- `auto_trigger_service.py` / `auto_trigger_cycle_service.py`：正规always。普通与过关入口均以有效开奖时钟与可投注信号为依据，保留原冷却、封盘、去重及风控。混合OR的其他数据不可用时仍可匹配always，但预测guard不能绕过；不同期预测统计不能拼接。
- `run_auto_trigger_cycle`保留维护传入既有now，修复注入历史时钟却按当前日期删除旧测试轮的问题；默认now=None生产行为保持。

API依据architecture §5。只读响应增加 `source.settlement_odds`、`source.source_available`及`mapped.settlement_snapshot`（随来源赔率时null），供前端准确显示实际赔率；已同步Frontend。snapshot有source、experiment、rule、subscription、采纳方式、差异和无凭证的source_identity。列表只给摘要，当前规则ID批量查关联，详情按主键读取。

新/已有路由都使用keep保留方案实际方向；rule fixed_metric action仅定位入场信号。已有双腿过关可采纳combo条件，但预览明确主注单双/辅注组合和结构。杀组filter保持实际方向，过关fixed/filter保留其独立语义；普通固定排除方向无法表达时明确阻止，不静默变成跟随。冻结规则采用JSON语义比较，目录tuple/list或整数key持久化不会误判变更，真实退本规则变化仍阻止自动映射。

## 红绿证据

核心新行为先写测试：`tests.test_rule_lab_auto_trigger`初始10项因缺少service方法报10 errors；日志 `/tmp/pc28-rule-link-backend-red.log`。HTTP3项初始404/405而失败，`/tmp/pc28-rule-link-api-red.log`。always及注入时钟初始失败见`/tmp/pc28-rule-link-always-red.log`。以上早期外层命令末尾tail返回0，但unittest原始日志明确FAILED，未伪称实际捕获子进程退出码。

审查反例先见红再修复：

- 已有仅combo大单方案被路由扩为四方向：`/tmp/pc28-rule-link-filter-red.log`。
- 原source ID改到其他predictor却未标偏离：`/tmp/pc28-rule-link-source-drift-red.log`。
- always混合OR在performance/draw失败时丢失独立条件，以及预测guard：`/tmp/pc28-rule-link-always-mixed-red.log`。
- 杀组持久化catalog与筛选方向：`/tmp/pc28-rule-link-kill-red.log`。
- 旧公开source.fetch为数组/非字符串URL使正常预览异常：`/tmp/pc28-rule-link-source-shape-red.log`，明确捕获子进程exit=1，然后补防御读取。

## 已执行回归

`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_auto_trigger tests.test_rule_lab_auto_trigger_api tests.test_auto_trigger_always tests.test_auto_trigger_clock tests.test_rule_lab_domain tests.test_rule_lab_api tests.test_auto_trigger_service tests.test_cycle_runtime tests.test_cycle_api tests.test_cycle_repository tests.test_generic_roll`

225项通过，0失败/0跳过，75.715秒，退出0；证据`/tmp/pc28-rule-link-backend-regression.log`。此时之后新增的杀组和旧坏source防御以最终W1专项为准，完整发现集由独立QA执行。

最终W1专项命令与结果写入下节。git diff --check通过；不声称未执行的长期性能或覆盖率结果。

## 最终W1专项

命令：`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_auto_trigger tests.test_rule_lab_auto_trigger_api tests.test_auto_trigger_always tests.test_auto_trigger_clock tests.test_rule_lab_auto_trigger_qa tests.test_rule_lab_auto_trigger_migration`。

53项通过，0失败/0跳过，20.080秒，退出0；证据`/tmp/pc28-rule-link-W1-final.log`。包含开发及独立QA最新用例（含坏公开source防御）。

**STATUS: DONE**

后端产品Python与开发测试已冻结，交独立QA完整发现集及root验收；无已知未修复W1问题。

## 完整发现集后的最终小修

依据root/Frontend复核，创建时目录赔率即使归一化后的odds_overrides为空，也必须保存实际采用值。新增可选快照字段`creation_settlement_snapshot`，直接深复制已经生成的`mapped.settlement_snapshot`；随来源赔率时仍为null。不改创建或执行逻辑，已与Frontend字段对齐。

新增行为测试`test_creation_freezes_effective_catalog_odds_without_overrides`先见缺key红测（实际退出1，`/tmp/pc28-rule-link-settlement-snapshot-red.log`），修复后连同原冻结旧赔率、完整HTTP创建出处两测试共3项通过、0失败/0跳过，1.167秒，退出0。测试断言原4.32赔率持久保存，当前目录后续改9.99不会改写出处。独立QA随后对最终版本重跑目标覆盖，完整发现集的先前证据与该小修分别列示。

产品Python和开发测试再次冻结，未部署或提交。
