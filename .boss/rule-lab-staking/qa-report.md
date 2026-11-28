# 资金策略最终 QA

本次 M1 真实本金/有限倍投及 M2 单玩法过关均完成。根据用户最新要求，W3 起由 root 独立完成开发、验证及交付，不再安排子代理。

## 实际验收结果

- 完整 Python 发现集：1447 项，1445 通过，0 failures，0 errors，2 个原有外部快照条件跳过；耗时 319.837 秒，112 个模块。
- 全量运行前后 src/tests/scripts 指纹相同：`bc50001ed231d273ffd001cf0ffcb450b76d249bce78ada4035ab292fbfbb9dd`。正式发布接受记录在提交后绑定精确 SHA。
- 资金专项 73 项通过；两个新核心 Python 模块可执行行覆盖 450/477=94.34%。不包含分支或 JavaScript 覆盖率。
- 14 组最终 UI/浏览器检查通过：资金 DOM、资金 Chromium、研究 Chromium、刷新 Chromium、续算 Chromium，以及 final-legacy-ui.json 内 9 组金额/结果/自助/研究/布局/管理/观察回归。
- 生产 schema8 一致副本升级 schema9 两次通过：30 张旧表、191943 行所有原列未变，9 个续算配置哈希、6 个收藏哈希保持，外键和完整性检查通过，基线副本未变。
- 原 round/legacy 跨月及晚到结算经济基线逐项相等，SHA256 `50cae7ec49413197c65a446a857cfaa70a9ef39df865e0fcb42e1ad0b04b77ef`。
- git diff --check 通过；变更 JS 语法检查、Python 编译及核心事务/归一化/权限路径审查通过。

## 关键行为证据

| 合同 | 已验证内容 | 测试 |
| --- | --- | --- |
| CM01 | 空配置旧语义、原表值/hash、可重复迁移 | migration、旧经济基线 |
| CM02 | 占款/可用/结算守恒，金额精度与限额 | contract_qa、domain、worker |
| CM03 | 10→20→40、退本、封顶、余额25停投保留15 | contract_qa、worker、qa |
| CM04 | 来源快照、2/3对照、并发幂等及整体回滚、权限 | api、qa、browser |
| CM05 | 待结算暂停重启、跨日/跨月、分段与连续等价 | continuation、roll、worker |
| CM06 | 收藏/fork/排名分组、实际资金/月度/CSV | reports、browser |
| CM07 | 日风控优先、停止期号稳定、旧风险重开等价 | qa、worker、contract_qa |
| CM08 | 空本金、字段随策略、精确重试、dirty/焦点、390/768/1440 | ui、browser |
| CM09 | chain/all_in、净利加关/退本保持、尾差/结束动作、无效轮 | roll、continuation、browser |

## 修复记录与测试限制

首次全量1447项出现7个维护脚本schema白名单错误，实际修复两个维护脚本后10项专项及最终完整全量通过。旧续算浏览器发现原风控文案被替换，已按研究类型区分并复验。先前失败日志 python-full.json、final-continuation-browser.log 保留，不计为成功。

两个跳过项要求显式提供旧的外部源快照；本次没有伪造该环境。另行执行上述本项目当前生产副本迁移，以及临时源的真实跨月续算与资金断点等价验证。过时的早期通用 test_rule_lab_ui.cjs 不声明通过，当前界面由列明的专项真实检查覆盖。

## 同输入性能

使用独立临时源和账本，100条预热＋120条目标开奖、12个冻结版本，旧/新代码交替串行各3次；worker耗时不含造数。旧经济结果和新资金均注经济结果一致。

| 路径 | wall中位秒 | CPU中位秒 | 列表毫秒 | 峰值RSS MiB |
| --- | --- | --- | --- | --- |
| 原均注旧代码 | 1.3828 | 1.2667 | 2.43 | 37.25 |
| 原均注新代码 | 1.4022 | 1.2838 | 2.547 | 37.62 |
| 真实本金均注 | 1.6272 | 1.4923 | 3.008 | 37.71 |
| 有限倍投 | 1.5917 | 1.444 | 3.486 | 37.62 |
| 单玩法过关 | 1.6059 | 1.4905 | 3.932 | 37.61 |

原均注 CPU 比率 1.0135；这是本机确定输入样本，不是生产分位或长期容量承诺。既有工作预算、保存/运行数量及256MiB资源配置保持。

完整原始证据位于 `/tmp/pc28-staking-release/`：python-final.json/log、final-legacy-ui.json、final-*.log、coverage.json、migration-final-precommit.json、legacy-economics-final.json、benchmark.json；波次红绿证据见各 W*-evidence.md。

**STATUS**: PASS
