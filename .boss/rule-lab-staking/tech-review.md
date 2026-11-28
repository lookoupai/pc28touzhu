---
type: tech-review
outputFor: [scrum-master, frontend, backend, qa]
dependencies: [prd, architecture, ui-spec]
---

# 资金策略技术评审

> 执行更新：用户随后明确要求不再安排子代理；W3及后续由root独立完成。以下角色/并发安排保留为原计划记录，实际执行以此更新为准。


## 摘要

- **结论：通过设计门禁，可进入隔离实施。** 无未处理设计阻塞；资金交易、兼容和跨日行为必须由后续真实测试证明。
- **高风险范围**：动态金额与原子账本、资金/风险轮状态、旧定义hash、策略对照自持baseline、报告与收藏传播。
- **限制**：唯一开发owner串行写入；主代理＋一子代理最多2并发，禁止继续派发；不新增依赖、服务、日程、真实投注操作。
- **实施顺序**：W1纯资金/加法迁移，W2倍投/API/研究链，W3 M1界面验收，W4过关，W5最终回归与副本验收。

## 1. 评审范围

读PRD、架构、UI规范/JSON及当前worker/store/risk/series/favorites/research/management/API/UI。框架与数据库不换，旧配置不回填。设计产物约束与当前代码实际入口一致，前端注册使用 `window.RuleLabUI`。

## 2. 核心评审结果

| 级别 | 发现／影响 | 已落实设计／验证责任 |
| --- | --- | --- |
| Blocker→已定方案 | 只改worker会被store固定stake校验拒绝；放宽校验又可绕余额 | 新分支store重算计划、同事务reserve/settle/统计，W2真实临时SQLite验证 |
| Blocker→已定方案 | 直接复用生产roll生命周期会补钱/日重置 | 仅复用结算/纯取整关数，独立有限资金状态；M2尾差/不足对账 |
| Blocker→已定方案 | 空Policy参与旧hash导致9个series失效 | 仅非空追加字段；schema9副本旧值与hash验证 |
| Major→已定方案 | 固定资金模式也要求新证据会改变旧按轮路径 | 普通fixed/倍投风控闭轮保留旧重开；仅过关等待/策略cap/limit施加新证据门控，PRD1.1已记入 |
| Major→已定方案 | 新study直接依赖旧候选阻断独立删除 | source指向新baseline；origin只存快照；study清理顺序已核对，W2实测FK及批量删除 |
| Major→已定方案 | 同月不同前史状态却混在资金排名 | funded分组纳入原start_date＋完整Policy；旧均注分组不变 |
| Major→已定方案 | step20×10倍产生巨额/不安全JSON | 在max_stake前有界乘方判定，合法区间与现有float round逐笔对账 |
| Major→已定方案 | skip恢复整段风险快照抹去其他日状态 | 只恢复唯一pending的本实验资金快照；risk按旧skipped规则更新 |
| Major→已定方案 | 耗尽停止读取导致对照不可比 | runtime终态仅停下注，继续相同输入/features/evidence扫描 |

## 3. UI/API对齐

三策略枚举、退款/封顶/结束动作均与architecture §5一致；对照最多2候选＋固定基准；本金手填；新资金结果停用旧线性换算。原生JS与现有共享抽屉足够实现，无引入框架理由。新POST长度131072，鉴权/错误格式沿旧API；对照与批量请求均收据幂等。

## 4. 可维护性与资源

新domain聚合资金规则，service只做冻结/事务协作；不建立只有单调用者的多层包装。不得把所有资金分支继续塞入长worker函数，store保留原子入口，新逻辑抽入命名helper。无无限历史列表，直方图20/100有界，pending快照仅一份。保存2000/运行100/批次80及256MiB不变，性能比较用相同数据，不拿资源扩容替代正确性。

## 5. 技术债务与门禁

既有CI只build/push镜像，因此本次需要本机可重跑Python/浏览器证据；不额外改CI。旧早期generic UI脚本基线已过时，不宣称通过，当前页面由实际运行的专项覆盖。两个历史外部副本测试若缺指定环境可按原条件skip，但本次schema8真实副本必须独立验证。正式发布操作仅root在门禁全部通过后执行，不由开发任务触碰线上。

**STATUS**: DONE

**REASON**: 已消除设计层矛盾并列出可执行验收条件，未把未来测试当成已通过。
