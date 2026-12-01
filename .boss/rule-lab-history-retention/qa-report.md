# QA 验证报告 — 比较区间与实验输入长期保留

## 摘要

- **验证结论**：通过，可以提交本次代码并进入部署验证；无已知未修复 P0/P1。
- **范围**：日期与完整输入准备、冻结输入隔离、长期保留/释放依赖保护、管理员预算、后续增量接管和移动端设置。
- **环境**：隔离工作树 `/tmp/pc28-rule-lab-history-retention`；测试源和账本为临时 SQLite。没有生产写入、部署或开关变更。
- **独立发现**：热缓存污染、接管续算停滞、未初始化草稿结束日边界保护缺失均已修复，最终全套和专项验证通过。
- **最终结果**：全规则实验室747项运行，745通过、0失败、2项既有生产副本审计跳过；另以最终代码全新采集79项专项覆盖，全部通过，新领域模块合计88.38%。

## 已完成验证

| 范围 | 命令 | 退出码 | 通过/失败/跳过 | 证据与失败详情 |
| --- | --- | --- | --- | --- |
| 跨模块独立 QA，修复后 | `PYTHONPATH=src python3 -B -m unittest tests.test_rule_lab_history_qa.HistoryCrossModuleQATests.test_finished_new_group_can_append_beyond_its_original_frozen_cutoff tests.test_rule_lab_history_qa.HistoryCrossModuleQATests.test_other_batch_revised_cache_cannot_contaminate_frozen_group tests.test_rule_lab_history_qa.HistoryCrossModuleQATests.test_more_than_ninety_calendar_days_finishes_without_a_daily_plan tests.test_rule_lab_history_qa.HistoryCrossModuleQATests.test_paused_prepared_group_survives_explicit_retention_release_and_cleanup -v` | 0 | 4/0/0 | 38.646秒；无失败 |
| 新功能真实 Chromium 用户路径 | `node tests/test_rule_lab_history_ui.cjs` | 0 | 1流程/0/0 | `/tmp/pc28-history-qa-evidence/history-browser.log`；无 JS 错误 |
| 临时真实 HTTP 只读性能 | `PYTHONPATH=src python3 -B /tmp/pc28-history-qa-evidence/api_latency.py` | 0 | 90请求/0/0 | 全部200，前后实验/比较/series数量不变；下表说明样本限制 |

完整首轮覆盖命令（用于发现回归，已结束，不作为最终放行计数）：

```bash
PYTHONPATH=src:/tmp/pc28-cycle-test-tools COVERAGE_FILE=/tmp/pc28-history-qa-evidence/.coverage python3 -B -m coverage run --source=pc28touzhu -m unittest discover -s tests -p 'test_rule_lab*.py' -q
```

日志：`/tmp/pc28-history-qa-evidence/python-suite.log`。初轮743项中736通过、3失败、2错误、2跳过；五处回归均为原测试的日期或旧持久化组形态前置条件与新入口不一致，已明确区分新组与升级前组并保留原断言。capture_gaps另作无覆盖诊断，证明其余完整恢复断言通过；随后补充新 prepared 组同场景测试，最终专项通过。

最终验证命令与结果：

| 范围 | 命令 | 退出码 | 通过/失败/跳过 | 说明 |
| --- | --- | --- | --- | --- |
| 全部规则实验室模块 | `PYTHONPATH=src python3 -B -m unittest discover -s tests -p 'test_rule_lab*.py' -q` | 0 | 745/0/2 | 747项，296.252秒；`/tmp/pc28-history-qa-evidence/python-suite-final.log` |
| 最终代码专项及全新覆盖 | `PYTHONPATH=src:/tmp/pc28-cycle-test-tools COVERAGE_FILE=/tmp/pc28-history-qa-evidence/.coverage-final python3 -B -m coverage run --source=pc28touzhu.services.rule_lab_history,pc28touzhu.services.rule_lab_history_policy -m unittest tests.test_rule_lab_history tests.test_rule_lab_history_policy tests.test_rule_lab_history_integration tests.test_rule_lab_history_qa tests.test_rule_lab_retention tests.test_rule_lab_storage -q` | 0 | 79/0/0 | 195.195秒；包含全套发现后新增的部分日、预算控制压力、新组共享流修复用例，`coverage-final.log` |
| 补丁空白检查 | `git diff --check` | 0 | 1检查/0/0 | 无错误 |

专项组成：history24、policy22、integration14、独立QA5、retention9、storage5。采用现成Coverage.py 7.17.2 Python tracer，未安装依赖；最终覆盖使用全新文件，不把后续行号变化与初轮数据混合。

| 新领域模块 | 覆盖行/语句 | 行覆盖率 | 80%门槛 |
| --- | --- | --- | --- |
| rule_lab_history.py | 372/428 | 86.92% | 通过 |
| rule_lab_history_policy.py | 244/269 | 90.71% | 通过 |
| 合计 | 616/697 | 88.38% | 通过 |

最终覆盖JSON：`/tmp/pc28-history-qa-evidence/coverage-final.json`，其中列出全部81条未覆盖行，主要为异常/并发保护分支。既有大模块以完整功能回归验证，不冒称本表是全项目或全部变更文件行覆盖率。

两项跳过均为已有的显式生产副本审计：`ContinuationProductionSnapshotQaTests.test_production_copy_append_keeps_twenty_six_ids_and_reconciles_every_cent` 需要snapshot与只读来源路径；`test_production_copy_migrates_twice_without_changing_any_old_column` 需要 `RULE_LAB_MIGRATION_SNAPSHOT`。本次没有为变更增加skip，跳过不计入通过。

## 核心行为证据

- 95个自然日的完整比较实际执行完毕，所有子方案处理95个输入期号；没有创建 `lab_series` 或每日计划。测试源每天一个可验证事件，用于验证跨90天日期范围，不用于宣称真实PC28运行吞吐。
- 准备完成后暂停比较组，开启再明确关闭长期保留，执行全部清理阶段并删除临时上游明细，再恢复仍完整完成。冻结输入受任务引用保护。
- 另一普通批次将已修改方向写入共享热缓存后，冻结比较仍使用旧方向，所有方案净利为正且输入指纹一致、可比较。防止“读档案但提交仍查热缓存”的旁路。
- 新比较完成后启用手动采集、追加下一日，实际期号超过最初 manifest 截止，`compute_enabled` 仍为0，旧完整区间并未被重跑。
- 未初始化草稿所需的归档暖机及结束日之后首期开奖必须保留。QA 原样测试复现结束边界被清理，policy owner 已修复，最终完整回归与5项独立QA均通过。

## 浏览器与隔离边界

浏览器使用真实临时 WSGI/SQLite 完成日期预览、长区间草稿保存、设置开关与预算、关闭取消/确认、响应丢失原请求重试、并发冲突反馈、移动端键盘操作。默认完成日期和各准备阶段展示采用明确的局部 GET 契约变体；这些变体只证明界面呈现，不替代后端完整性测试。测试验证没有调用自动续算或追加接口。

人工查看 `storage-policy-mobile.png`：390px视口下标签、预算输入、说明、反馈和按钮均在容器内换行，焦点可见；没有横向溢出。未做全页面自动对比度或 Lighthouse 评分，不将单张截图当作其证据。

## API 只读性能样本

临时账本50个实验版本、108条开奖；本机串行请求，各路由先预热3次、采样30次。真实 HTTP/WSGI/SQLite，无外部网络依赖。以下不是生产负载测试。

| 路由 | 样本 | P50(ms) | P99(ms) |
| --- | ---: | ---: | ---: |
| GET `/storage` | 30 | 4.980 | 13.789 |
| GET `/batches/1/comparison-preview` | 30 | 12.157 | 14.741 |
| POST `/studies/preview`（只读预览） | 30 | 12.010 | 19.411 |

原始测量：`/tmp/pc28-history-qa-evidence/api-latency.json`。

## 真实数据副本核验

父任务在只读生产数据快照的独立副本 `/tmp/pc28-history-prod-audit/lab.db` 创建比较准备，QA仅以 `mode=ro`复核记录：

| 项目 | 实际值 |
| --- | --- |
| 副本比较组 | 8 |
| 日期 | 2026-10-01～2026-11-30 |
| 暖机起点 / 计算起点 / 截止 | 3488330 / 3488430 / 3512951 |
| 总数 / 已准备 / 已核验 | 24622 / 24622 / 24622 |
| 状态 / 固定档案版本 | ready / 277761 |
| 错误 | 空 |

该证据证明当前用户实例的输入能够由可信旧缓存与现存来源共同准备，未运行副本中的其他队列，未用副本成绩替换生产成绩。父测得的分页时间只适用于没有生产 CPU 限额的该次副本核验，不承诺线上完成时间。

## 契约与安全结论

- CM1/FR-001：完成日期、部分日不追认、长区间和预览失效，history/integration及浏览器通过。
- CM2～3/FR-002～003：归档缺失、暖机、可信缓存、撤回/冲突、整段冻结、95日运行、暂停/续算，专项及全套通过。
- CM4～6/FR-004～006：默认关闭、持续采集、重开补存、旧缺口不阻前向、任务保护、预算/磁盘、并发/幂等、管理员401/403及owner404隔离，通过。
- CM7～8/FR-007～008：旧组/结果/计划兼容、显式预算且满额控制可恢复，通过。
- 未验证生产并发负载、跨月长期磁盘增长与Lighthouse评分；本次未新增依赖或页面框架，保留既有资源约束，发布后继续监测。

## 状态

**STATUS**: DONE
**REASON**: 最终完整回归、新模块覆盖、真实浏览器与API路径均通过，无已知未修复P0/P1；生产部署及默认关闭/旧成绩保持由DevOps对精确提交另行验证。
