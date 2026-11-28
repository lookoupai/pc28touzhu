# W1 资金基础实现证据

## 摘要

- T01～T03 已实现，root 独立门禁已通过；未推进 W2、未开放 API 或过关。
- 新领域/迁移 17 项与 root 独立 9 项通过；W1全部Python门禁共113项，111通过、0失败、2个既有外部快照环境跳过。
- schema8实际副本两次升级至9：30表191943行旧值、9series hash、6favorite hash保持；完整性与FK检查通过，基线副本未改变。
- round/legacy 跨月及晚到结算经济golden相等，源码编译与git diff --check通过。

## 实现范围

新增纯资金domain（fixed/martingale参数、实际余额/预占、分层/退本/封顶、资金不足终态、限额优先、有界统计、回撤、skip释放）及schema/创建初始化helper。store仅挂接schema9与创建初始状态；worker与API尚未改动。series、favorite、management与纯continuation配置身份仅对非空Policy附加字段。

旧schema最终版本断言更新为9，原旧fixture PRAGMA与数据断言保持：research_migration、risk、results_store、series、templates、continuous_qa、comparison。发现旧断言9!=8后按root批准补入写集并复验。

## 实际命令与结果

- 红测：`/tmp/pc28-staking-release/W1-owner-red.json`，exit1，资金模块/schema/配置身份未实现。完整stdout/stderr见同名前缀log；root既有红测独立保存。
- 绿测：`/tmp/pc28-staking-release/W1-owner-green.json`，5个门禁命令全部exit0，具体argv/耗时/log在该文件。9＋42＋62个Python用例；后组2个既有可选外部快照测试按原条件跳过。
- 真实副本：`/tmp/pc28-staking-release/migration-schema9.json`；两次初始化、旧行与身份保持、integrity_check=ok、0外键错误。
- 旧经济摘要SHA256：`50cae7ec49413197c65a446a857cfaa70a9ef39df865e0fcb42e1ad0b04b77ef`，与冻结golden完全一致。
- 未声明覆盖率、UI或本阶段不存在的API行为已经验证。

## 后续明确边界

W2才接入worker/store资金交易、完整public结果/新API/管理传播。届时编辑funded草稿切回legacy必须显式清空Policy/runtime，不能使用仅面向新建的空配置no-op；普通日风控的资金展示状态需day_stopped并保留真实风险门控。root已指出这两项，纳入W2施工，不在W1提前开放半套运行路径。

**STATUS**: DONE

**REASON**: W1所有owner门禁通过，root独立验收14项通过（0失败），py_compile/diff及代码审查通过；W1已完成，等待W2派发。
