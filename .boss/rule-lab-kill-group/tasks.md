# 任务与契约

## 摘要

- root串行执行；8组实施任务+最终验收。Blast Radius高：约25个产品文件、核心资金/输入/存储边界；无依赖安装、无认证改动、无删除或不可逆迁移。
- 用户已经授权设计实现并要求继续；独立worktree可逆工作继续，生产变更只在副本与精确提交验收之后执行。
- 关键路径：T1→T2→T3→T4→T5→T6→T7→T8→验收。全部共享文件owner=root。
- Repo Preflight：main=1711d6d，生产干净；开发feat/rule-lab-kill-group；Python stdlib unittest，Node DOM测试+已配Chromium浏览器；pyproject无新增runtime依赖，无npm包/ruff/eslint；CI仅Docker镜像构建不含测试，因此本地全量必须运行。

|任务|类型与文件写集（src/pc28touzhu/下）|验收|
|---|---|---|
|T1|BE domain/rule_lab.py、rule_lab_group.py、rule_lab_templates.py|覆盖/排除/默认赔率/旧条件身份|
|T2|BE domain/rule_lab_staking.py、rule_lab_staking_preview.py|逐笔金额、部分退本、余额及kernel对齐|
|T3|BE domain/rule_lab_entry.py、rule_lab_worker.py|最早可用决策与窗/日准入|
|T4|BE services/rule_lab_source.py、rule_lab_store.py、rule_lab_archive.py|新增时间元数据、冻结pending、回滚与续算|
|T5|BE services/rule_lab_service.py、rule_lab_bulk.py、rule_lab_staking.py|创建/编辑/赔率/资金对照实际可用|
|T6|BE services/rule_lab_research.py、rule_lab_quality.py及必要身份适配|收藏/排名/导出/数据检查不漏新字段|
|T7|FE ui/rule_lab_staking.js、rule_lab_self_service.js、rule_lab.js、rule_lab_research.js|新配置、旧表单、结果、手机显示|
|T8|SHARED tests/test_rule_lab_kill_group_*.py、tests/test_rule_lab_kill_group_browser.cjs|跨层反例及真实页面主路径|

跨波修复共享文件只由root顺序执行。tests文件随所属波先写。实际写集增加时更新记录，不引入其他项目的产品修改。

|ID|UI/文案|Client/Server|Persistence|业务规则|证据|
|---|---|---|---|---|---|
|CM1|杀组方向|metric/selection枚举|策略JSON|来源反组合排除|kill_group_domain|
|CM2|每组合/本轮总额|policy+stake_amount|总额预占+三笔context|先舍入再合计，原子拒绝|kill_group_domain/worker|
|CM3|盈利率/覆盖率/最近三笔|净利及direction_hit|有界最近结算|部分退本净亏不加关|domain/browser|
|CM4|窗口/星期/次数|entry对象|有界entry runtime|只在成功开轮计数|entry/worker|
|CM5|实际赔率及预览|一至两套IDs|冻结实验snapshot|旧默认不变|api/reports|
|CM6|复制/对照/收藏/续算|完整策略|既有JSON身份|新旧独立、跨月一致|api/continuation|
|CM7|保存/排队/越权/重试|原路由与receipt|原子事务|原数据保留|api/迁移副本|

停止条件：当前波资金/时序/兼容/权限任何反例未解决则不进入下一波；完整测试或迁移失败不发布。没有重写生产旧实验、创建外部消息或自动日程的任务。

**STATUS**: DONE
