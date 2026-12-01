# 代码审查：实验创建自动触发规则

## 结论

**当前实现无已知未修复P0/P1阻塞，可交独立QA完成最终门禁。** 评审基线为`f7073c5`，审查范围是隔离工作树本功能后端、前端与测试变更。Backend已宣布冻结；Frontend剩余工作为截图与旧测试核对，本结论不代替完整回归、生产迁移和发布验收。

审查采取只读方式，产品修订均由对应Backend/Frontend owner完成；评审者只写本报告及设计评审/计划文档。

## 已核对的实现

| 范围 | 结论与证据 |
| --- | --- |
| 原子创建 | 同一绑定Repository事务创建新来源、订阅、规则、路由、出处和收据；内部订阅事务使用保存点；失败不提交部分对象 |
| 重试 | 先读账号+request_id收据，再访问可能已删除的实验；不同内容同key拒绝；已删规则重试返回deleted与空链接 |
| 权限 | 实验/收藏按owner读取，已有订阅按账号与source身份筛选；投递目标/模板验证；客户端不能注入user、原始条件、URL或启用状态 |
| 来源 | 可信origin与predictor ID严格匹配，独立校验performance URL；公开新接入只生成固定URL和Accept，不复制token；异常旧source配置被忽略 |
| 创建状态 | 新规则inactive、新订阅inactive/unstarted、新来源inactive；不调用启用或派单；existing创建不改变原方案状态 |
| 实验保持 | 联动读实验用只读连接；出处GET不初始化实验服务；未改实验worker/schema/计算、日账、游标或续算 |
| 配置采纳 | hit_rate显式窗口样本；旧风险/资金不等价项列差异；existing仅条件采纳；规则路由keep保留最终方向筛选 |
| 无条件 | 正规always类型和编辑往返；常规与过关路径取当前开奖证据；纯always不请求performance；混合OR独立容错但不绕过prediction guard |
| 出处/偏离 | 主库独立快照与有界关联列表；原实验删除后保留；条件、规则执行、订阅策略和来源identity变化可识别；unknown不冒充已删除 |
| UI状态 | 共享单抽屉；切换前捕获origin；修改使预览失效；差异显式确认；未知提交复用原请求，关闭重开仍可恢复；动态文本按text渲染 |
| 读取成本 | 新空表/索引，无旧主库回填；列表按当前rule IDs批量读取origin，无所有历史逐期数据扫描 |

## 审查发现及修复核对

| 编号 | 原问题和复现 | 修复结果 |
| --- | --- | --- |
| CR-01 P1 | existing方案仅`combo:大单`，规则fixed_metric配合路由inherit使实际派生策略变为四个组合方向；数据库JSON未改仍会影响执行 | 路由统一keep。真实`_route_effective_strategy`反例保留原方向，开发测试含最终派生结果 |
| CR-02 P1 | 同一source_id的URL从predictor15改16后，出处仍显示execution_changed=false | 保存安全origin/predictor身份并核对当前source；source重定向、不可用或越权会产生偏离，未保存token |
| CR-03 P1 | always OR hit_rate，在有效clock与signal下performance失败，普通和过关路径均triggered=0/failed=1 | 两入口允许独立always使用有效clock；失败draw分支也可回退；不同期metrics不拼接，prediction guard仍不匹配 |
| CR-04 P1 | 刚创建并存库的fullpay杀组实验被误报结算规则变化：JSON将catalog的tuple和整数键转换，原Python对象比较失败 | 对持久JSON语义比较；仍保留实际退本定义改变的阻断测试 |
| CR-05 P1 | 杀组selection.filter/fixed被漏映射，可能扩大方向；初次仅改subscription筛选仍会被新route fixed_metric覆盖 | filter映射订阅和过关policy，所有新route keep；普通fixed无等价能力时明确blocker，允许已有方案条件采纳 |
| CR-06 Minor | 无投递目标时链接`/delivery-targets`不存在；save按钮直接把事件作为retry参数 | 链接改`/autobet/targets`，保存回调显式`save(false)` |

以上问题均在最终所读实现中修复，未以关闭校验、删除断言或隐藏差异方式处理。用户允许组合条件驱动既有双腿过关，现实现保留既有结构并在预览显示实际策略；不能因其不同于均注实验就误判不可用。

## 评审者实际验证

在隔离树执行，所有测试使用临时数据库：

1. 独立脚本复现CR-01：原策略仅大单，inherit输出四方向，keep输出仅大单；修复后测试断言最终effective strategy。
2. 独立脚本复现CR-02：改变同source ID的predictor URL，原实现显示无偏离；修复代码和独立QA用例已核对。
3. 独立真实`run_auto_trigger_cycle`复现CR-03，两执行分支都失败；后续开发者补充完整ordinary/roll OR和guard测试。
4. 独立保存实验再预览复现CR-04，定位house_odds的tuple/list与整数/字符串键差异；修复的JSON语义比较已核对。
5. `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_auto_trigger tests.test_auto_trigger_always`：当时25项全部通过，退出码0。
6. 后续方向筛选修订后执行`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 -m unittest tests.test_rule_lab_auto_trigger.PromotionTests.test_kill_group_filter_keeps_selected_direction_through_effective_route tests.test_rule_lab_auto_trigger.PromotionTests.test_kill_group_roll_filter_preserves_policy tests.test_auto_trigger_always`：13项全部通过，退出码0。与上一组有重叠，不能合计为38个不同用例。
7. `git diff --check`及新联动JS、自动规则JS的`node --check`：退出码0。

完整API、独立攻击/并发/迁移、真实Chromium及旧回归由QA/root执行，结果以最终qa-report和原始日志为准。本报告未声称所有项目测试已通过，也未声称已在生产发布。

## 最终边界

- 本次保证配置采纳和出处追溯，不把历史与实时每次触发/收益一致作为承诺。
- 实盘不能表达的权益比例拨款、部分封顶/跨日/时段设置，仍需要明确阻止该完整映射或选择已有方案只采纳条件；不会改旧实验定义来适配。
- 新来源保存为inactive，成功页面明确需要在来源管理启用；本功能不会自动抓取、启用规则或下注。
- 回退到不支持always的旧执行版本有兼容边界，部署阶段应保留新规则/出处并按实际发布脚本核对。

**STATUS**: DONE
**REASON**: 发现的P1均已修复并有针对性证据，当前代码审查无阻塞；最终发布仍以QA与root完整门禁为准。
