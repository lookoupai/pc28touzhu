# 跨日执行契约发布准备

## 摘要

本轮交付隔离代码、验证和补丁，尚未部署、未切换线上规则、未启动72小时影子观察。工作区 `/tmp/pc28-cross-day-parity-20261203`，分支 `codex/cross-day-execution-parity-20261203`。生产相关文件只读核对与实施前基线一致。

发布差异必须从 `3f124aedd2742ec85d7b5948e9febb67c957a0e1` 计算；不能从旧 origin/main `9495119` 直接覆盖。基线保存此前已经部署但未提交的实验转换代码，本轮不重做也不移除它。

## 最终行为

- 新建入口显式采用执行契约v2：决策日判断准入，开奖日累计盈亏和日风控，开轮日只负责启动配额。已存在的缺省配置保持v1；历史查询按生效日取对应账本。
- 缺少可信开奖／结果可见时间时先等待；v2资金事实不提前落账。规则风险范围内有未结整期时阻止后续期，同次触发的成员允许组成完整逻辑组。
- 多腿原始金额逐笔保留，金融胜负在整组完成后汇总一次。超时后合法迟到回执重开组，撤回旧整组分类后重算；人工停止和已经生效的保护性日停保持。
- 实验v2使用可见事件机会，可在午夜重新判断同一尚未封盘的目标期。持续轮不重复计为新触发；过关按原轮金额停止证据收口。
- 旧实验完整转换为当前口径需先复制成新版重算；旧成绩不被重解释。普通保存不能更改已有事件规则的契约。

## 发布与回滚约束

1. 发布前再次只读核对变更文件与基线；存在其他人的后续改动时先三方合并，不能覆盖。先在最新数据库副本初始化和运行迁移／历史保护测试。
2. 发布涉及加法列、独立风险日账／整期组和切换审计表。初始化必须先安装事件新列再更新收益汇总SQL触发器；不回填旧记录、不重算旧账。
3. 正式发布时备份平台和实验数据库及WAL一致快照，记录现有进程版本和规则状态。现有平台、实验、来源同步、自动触发、自动结算和执行器均可能长期导入变更模块；需按实际服务依赖完成受控重载和健康验证，避免新旧代码同时写v2账。当前没有执行这些动作。
4. 上线代码不等于迁移旧规则。旧规则必须停用、无在途／未结、无同日不同口径记录，预检清单绑定配置、来源和方案哈希，在计划自然日重新核验后才应用。
5. 切换工具不自动排计划。`preview`只读；`apply`是显式写入，拒绝过早日期、活动规则、陈旧预检、重复冲突和在途组。每条规则单独处理，不从名称猜实验归属。
6. 新旧账并存，回滚代码不能删除新列／风险账；已经产生v2事件后必须先停用受影响规则，解决在途和数据兼容，再决定前滚修复或受控回滚。不得直接把v2事件当v1继续运行。

仅在数据库副本上的预检示例：

```sh
PYTHONPATH=src python3 scripts/maintenance/switch_execution_contract.py preview \
  --db /path/to/disposable-platform.db --user-id 1 --rule-id 16 \
  --effective-date YYYY-MM-DD --request-id operator-chosen-id \
  --output /path/to/new-preview.json
```

## 本地对账工具

捕获需要明确三个数据库、owner、规则和实验ID。输入连接使用只读快照，输出是新建本地目录，最多7天、50000条和64MiB，先到上限即停止并标证据不完整。只导出白名单事实，凭证／来源请求头／群标识不导出。

```sh
PYTHONPATH=src python3 scripts/maintenance/audit_execution_parity.py capture \
  --platform-db /path/to/platform.db --lab-db /path/to/lab.db \
  --source-db /path/to/source.db --user-id 1 --rule-id 16 --experiment-id 1471 \
  --start-date YYYY-MM-DD --end-date YYYY-MM-DD --output /path/to/new-capture

PYTHONPATH=src python3 scripts/maintenance/audit_execution_parity.py compare \
  --left /path/to/lab-observations.jsonl --right /path/to/runtime-observations.jsonl \
  --output /path/to/new-comparison
```

退出码：0一致、1有差异、2证据不完整、3输入／输出参数错误。capture仅保存现存事实，不直接宣称历史一致；results_only删掉的历史决策会明确报告 `lab_terminal_history_unavailable`。compare的输入必须是两条链路实际采集的规范逐期轨迹，格式及完整例子见七日证据。不能从同一纯函数生成两份输出冒充双跑。

规范行包括期号、玩法、方向、实际子注集合及整数分金额、接受状态、决定时间、条件截止期、准入／归账日、净额、停止作用域和原因。缺关键字段、不带时区、未结算、重复或乱序均不通过。具体未下注内部原因尚未全部归一，正式验收范围见QA报告。

## 后续线上观察门槛

仍待发布后执行：至少72小时，跨越3个午夜，大小与单双分别至少1000次候选判断，输入完整且内部差异为0。`shadow_readiness`明确拒绝把离线七日样本当成线上观察。没有创建自动任务，也没有发送任何测试投注。
