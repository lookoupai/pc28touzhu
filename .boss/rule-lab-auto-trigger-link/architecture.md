# 规则实验室 → 自动触发联动架构

## 摘要

- 保持现有 Python WSGI / SQLite / 原生 HTML、CSS、JavaScript；新增配置转换服务与业务库关联表，不修改实验条件计算、账本、续算和既有规则执行配置。
- 以具体实验版本或收藏快照为来源；按可信上游身份与 predictor_id 找信号来源。创建时可复用已有订阅，或创建来源、订阅、规则；全部先保存为未启用。
- 两次预览共用同一转换器；最终创建在业务库单事务完成，来源与实验库只读。显式预览指纹和幂等请求键处理修改冲突与丢响应重试。
- 来源记录保存完整实验定义、规则创建时配置和选定订阅配置；运行后的收益变化不会改变定义指纹，原实验删除不影响出处。
- 真正支持 `always` 自动条件；纯无条件规则依赖开奖时钟和可投注信号，不依赖预测命中率接口。其余条件映射保留两端现有统计口径。

## 1. 现有代码调研与选择

调研依据：`rule_lab.py` 条件定义、`rule_lab_favorites.py:definition` 冻结定义、`rule_lab_service.py` 实验/收藏访问、`auto_trigger_service.py` 规则校验与判断、`auto_trigger_cycle_service.py:_performance` 过关入口、`platform_service.py:create_subscription`、`db_repository.py:transaction`、`dashboard.js:buildAiSourceConfig`。技术栈与测试工具见 `preflight.md`。没有引入第三方依赖，因此不进行无关框架选型。

| 决策 | 方案A | 方案B | 方案C | 选择及理由 |
| --- | --- | --- | --- | --- |
| 前端 | 在实验抽屉内新增步骤 | 跳转旧创建页并传JSON | 新增独立SPA | A，保留上下文和焦点，无跨页草稿泄漏 |
| 关联存储 | 主业务库独立表 | 两库各写一份关联 | 在规则名中编码出处 | A，与规则/订阅事务一致，原实验删除仍保留证据 |
| 回测与实时关系 | 配置映射与差异说明 | 统一计算引擎 | 仅复制名字 | A，符合用户确认范围，不改变旧成绩 |
| 缺少来源 | 可信导出origin构建固定公开接口 | 复制其他预测器完整配置 | 接收任意用户URL | A，不复用token、不触发任意网络访问 |
| 无条件基准 | 正式always枚举 | 近100期命中率≥0 | 隐式全天定时 | A，保留条件含义和封盘门控 |

## 2. 业务边界及状态

流程为：读取来源 → 选择已有/新建方案 → 编辑实盘参数 → 预览最终配置及差异 → 保存 → 查看规则。预览不写库、不拉取实时信号、不调用派单。保存仅写来源/订阅/规则/关联；不创建执行任务，不启用规则，不改变已有订阅。

- `subscription_mode=new`：自动填入可映射的玩法、注额、赔率、资金策略和单轮风控；未覆盖的有限资金/退出语义必须列差异，不声明收益可重现。
- `subscription_mode=existing`：仅继承实验条件；保持订阅完整配置和运行状态。新规则可自行配置冷却、日风控、轮次上限及明确的投递路由。页面以“采用实验条件”标识，而非完整复制实验。
- 一个实验允许创建多个规则；同一请求只能产生一次结果。不同request_id是明确另建。
- 规则、订阅、路由后续变动不回写实验；读关联时比较创建快照与当前有效配置，分别显示条件变化、执行配置变化、订阅不可用。

## 3. 模块和写集

| 文件 | 职责/owner |
| --- | --- |
| `services/rule_lab_auto_trigger.py`（新） | Backend：读来源、预览、配置映射、创建和来源展示 |
| `executor/db_repository.py` | Backend：加法初始化关联表、保存/查询收据和关联，沿用绑定事务 |
| `services/rule_lab_service.py`、`api/app.py` | Backend：入口、权限、资产路由；app.py单owner |
| `services/auto_trigger_service.py`、`services/auto_trigger_cycle_service.py` | Backend：always支持、列表批量加载出处 |
| `ui/rule_lab_auto_trigger.js`（新）、`ui/rule_lab.html/.js/.css` | Frontend：表单、抽屉、深链 |
| `ui/rule_lab_research.js`、`ui/auto_triggers.js/.html` | Frontend：收藏入口、规则出处与always编辑展示 |
| `tests/test_rule_lab_auto_trigger*.py`、浏览器fixture/spec | Backend/QA：事务、权限、映射、真实浏览器证据 |

不修改实验worker、实验库schema/定义/成绩，也不修改依赖、部署unit或新增定时任务。

## 4. 数据模型与一致性

业务库增加 `auto_trigger_lab_origins`，不扫描回填原业务表：

| 字段 | 类型/约束 |
| --- | --- |
| `rule_id` | INTEGER PRIMARY KEY；不与规则表或实验库建删除阻断/级联外键；保留被删规则的出处/收据 |
| `user_id` | INTEGER NOT NULL |
| `request_id` | TEXT NOT NULL；UNIQUE(user_id,request_id) |
| `request_hash` | TEXT NOT NULL；规范化原始提交内容SHA256 |
| `source_batch_id`,`source_experiment_id`,`source_favorite_id` | INTEGER；收藏仍记录原实验ID，favorite可空 |
| `snapshot_json` | TEXT；schema_version=1，origin、实验定义、显示名、采纳方式、转换差异、创建规则配置、订阅有效配置、可信来源身份 |
| `receipt_json` | TEXT；保存成功返回值，不含凭证 |
| `created_at` | TEXT UTC |

索引 `(user_id,source_experiment_id,rule_id)`、`(user_id,source_favorite_id,rule_id)`、`(user_id,source_batch_id,rule_id)`。约2.16GB生产业务库只加表/空索引，不做全表重建、历史回填或每条旧规则查询。

创建顺序：校验JSON/账号 → 根据user_id+request_id读取收据（必须早于读取可能已删除原实验） → 固定来源定义只读快照 → 计算转换及指纹 → 开业务库 `BEGIN IMMEDIATE` → 再核对业务配置、收据、目标权限 → 必要时插来源 → 必要时新建订阅inactive/unstarted → 新建规则inactive及路由 → 写关联/收据 → commit。任意异常完整rollback。实验库只读快照可持有到提交完成，确保一次来源读取一致；定义来自那次快照，不声称跨库分布式锁。

指纹只含实验语义定义、收藏revision、信号来源身份及配置摘要、所选订阅策略、目标能力、转换策略版本和规范化表单。不得包含worker结果、日账、运行游标、last_triggered或通用updated_at。

## 5. API契约

沿用现有Cookie管理员权限与 `{error:string,code:string}` 错误形状，所有响应 `Cache-Control:no-store`；不接受客户端user_id/数据库路径/任意URL/原始条件JSON。POST最大64KiB。

| 方法 | 路径 | 请求 | 响应 | 权限 |
| --- | --- | --- | --- | --- |
| POST | `/api/platform/rule-lab/auto-trigger-preview` | `{origin:Origin,draft?:Draft}` | 200 `Preview` | 当前管理员且拥有实验/收藏 |
| POST | `/api/platform/rule-lab/auto-trigger-create` | `{origin:Origin,draft:Draft,preview_revision:string,request_id:string,acknowledge_differences:boolean}` | 首次201/重试200 `Created` | 同上，全部资源归当前账号或明确可用共享来源 |
| POST | `/api/platform/rule-lab/auto-trigger-links` | `{origin:Origin,limit?:int,before_rule_id?:int}` | 200 `{items:OriginLink[],next_cursor:int|null}` | 当前管理员拥有来源；已删除实验通过规则出处查看 |
| GET | `/api/platform/auto-trigger-rules/{id}/lab-origin` | 无 | 200 `{origin:OriginDetail|null}` | 当前用户拥有规则；规则无出处返回null |
| GET | `/api/platform/auto-trigger-rules`（扩展） | 原参数 | 原items新增可空 `lab_origin:OriginLink` | 既有规则用户权限 |

`Origin`是严格判别联合：
- `{kind:'experiment',batch_id:positive-int,experiment_id:positive-int}`。
- `{kind:'favorite',favorite_id:positive-int,expected_revision:positive-int}`。

`Draft`为完整高层表单，缺少时由预览补默认；create必须提交预览返回的完整字段：

| 字段 | 类型/约束/默认 |
| --- | --- |
| `rule_name` | string 1..80；由来源、条件和赔率生成 |
| `subscription_mode` | `new` 或 `existing`；默认new |
| `source_mode` | `existing` 或 `create`；仅new使用 |
| `source_id` | positive-int或null；new/existing source时必填 |
| `subscription_id` | positive-int或null；existing必填，其余null |
| `subscription_name` | string 1..60；new必填；existing为空 |
| `delivery_target_ids` | 当前账号active且可自动投递target ID列表，1..20，不重复；初次预览可空，create不可空 |
| `stake_amount` | 正数、最多两位小数；new默认原实验基础注额；existing为null，不调整现有金额 |
| `cooldown_issues` | int 0..1000000；默认原实验冷却 |
| `max_starts_per_day` | int 1..1000；原实验有效正数可映射，否则默认1并列差异 |
| `round_risk` | `{enabled:bool,profit_target:number>=0,loss_limit:number>=0}`；new继承可映射轮风控；existing为null |
| `day_risk` | `{enabled:bool,profit_target:number>=0,loss_limit:number>=0,hit_rate_gate:{enabled:bool,threshold:number,min_settled_count:positive-int}}`；new继承实验日风控；existing默认禁用 |

资金策略、玩法、条件和冻结赔率由服务器来源定义生成，不能伪造提交；策略参数不做完整新编辑器，保存后沿用现有跟单/规则编辑入口。若某种来源策略无法准确映射，则返回差异并提供existing条件采纳路径，不默认为另一个资金模式。

`Preview`：
```
{
  origin: Origin,
  source: {batch_id,experiment_id,favorite_id:null|int,batch_name,experiment_name,
           predictor_id,predictor_name,metric,condition,settlement_rule_id,
           settlement_rule_name,stake_amount,risk_policy,staking_policy},
  draft: Draft,
  options: {
    sources:[{id,name}],
    subscriptions:[{id,name,source_id,staking_mode,metric_compatible:boolean,
                    summary:string,condition_only:boolean}],
    delivery_targets:[{id,name}],
    source_creation:{available:boolean,reason:string}
  },
  mapped:{rule:SafeRuleConfig,subscription:SafeSubscriptionConfig|null},
  differences:[{code:string,field:string,message:string}],
  blockers:[{code:string,field:string,message:string}],
  can_create:boolean,
  preview_revision:string,
  links:OriginLink[],
  links_next_cursor:int|null
}
```
`SafeRuleConfig`使用现有归一化规则字段，但只包括name/conditions/guard_groups/action/daily_risk_control/cooldown_issues/cycle_policy/trigger_mode/schedule/routes；不含凭证。`SafeSubscriptionConfig`为现有strategy_v2规范化配置；不含source.config、平台账号认证信息或投递凭证。`mapped`用来显示实际生效摘要，不允许前端把它作为任意规则提交。

`Created`：`{created:boolean,rule_id:int,subscription_id:int,source_id:int,created_subscription:boolean,created_source:boolean,status:'inactive'|'active'|'archived'|'deleted',rule_deleted:boolean,rule_url:string|null,origin:OriginLink}`；首次status=inactive、rule_deleted=false；重试返回同一ID、created=false，并从当前规则轻量读取实际状态。原规则已删除时status=deleted、rule_deleted=true、rule_url=null，明确提示原创建记录，不伪装可用规则。相同request_id不同原始内容409。

`OriginLink`：`{rule_id,rule_name,rule_status,subscription_id,subscription_name,source_batch_id,source_experiment_id,source_favorite_id,source_name,experiment_name,created_at,adoption_mode:'experiment_settings'|'condition_only',condition_changed:boolean,execution_changed:boolean,source_available:boolean|null,differences:[{field,before,after}],original_condition:object,experiment_url:string|null,rule_url:string}`。

`OriginDetail`为OriginLink加`snapshot:SafeOriginSnapshot`。快照最少包含原condition/condition_key、原金额/玩法/风控/资金/赔率、创建时对应配置和所选方案名。收益摘要可保存但不参与配置hash。GET规则列表批量获取关联，只对关联规则组装摘要，不携带完整快照；普通规则lab_origin=null。source_available在列表未检查时为null，不伪称存在；单独详情再只读确认源对象存在及可访问，删除则禁用跳转。读取出处禁止构造RuleLabService或调用store.initialize，以免GET触发实验库DDL；用已有只读reader/连接批量读取，库不可读或无权核对时保持unknown/null，不误报deleted。links按rule_id倒序，limit默认20、最大50，before_rule_id正整数；下一页返回next_cursor，页面显示加载更多，不静默截断。preview.links最多20并带links_next_cursor。

页面深链：`/rule-lab?batch_id=72&experiment_id=123`打开指定版本；`/auto-triggers?rule_id=42`定位规则。非法/已删除ID仅显示不可用，不选错其他实验。

| code | HTTP | 语义 |
| --- | --- | --- |
| invalid_input | 400 | 未知字段/非法枚举/金额/缺目标 |
| unauthorized / forbidden | 401/403 | 既有会话与管理员鉴权 |
| not_found | 404 | 来源或资源不存在/非本人，防枚举 |
| stale_preview | 409 | 定义/配置/可信身份改变，需重新预览 |
| request_conflict | 409 | 同request_id不同请求内容 |
| unsupported_mapping | 409 | 当前选择不支持；preview返回blocker及可选条件采纳路径 |
| differences_not_acknowledged | 409 | 存在已列出的非等价差异，未勾确认 |
| source_unavailable | 503 | 源库不可读/可信导出origin不可用 |

## 6. 配置映射与来源识别

### 条件

- `hit_rate`保留metric/window_size/operator/threshold，显式`min_sample_count=window_size`。
- `hit_streak/miss_streak`保留整体次数，不额外添加prediction_value。
- `draw_streak/draw_absence`保留bet_value及比较符；杀组使用已有coverage含义。
- `always`新增正规类型，`_match_condition`无阈值返回match。归一化拒绝无意义的阈值字段。普通/过关两条评估路径均排除always的performance依赖；纯always取有效开奖时钟latest_issue，仍经过重复期、冷却、轮数、封盘和信号闸门。混合条件保留原预测/开奖证据校验。
- 规则只含选中实验一条条件，无隐式guard，无自动扩张其他玩法；固定metric action定位所选玩法。

### 跟单与风控

new的单腿均注/可映射倍投按既有strategy_v2创建；选择所有该metric合法方向，按来源当期预测方向跟随。过关仅采用已有single-play表达及其可对应参数；有限总本金、按权益比例拨款、部分跨日/封顶退出不等价时列具体差异或阻止该新建映射并提示选择已有方案。不得把初始本金偷换为每轮补款。

原实验max_bets、additional_day_guards、每日不限、资金限制等不能直接映射的项逐项列difference。现有daily max最少1保持；用户可修改实盘值。创建可用独立路由冻结金额/赔率/单轮风控，确保既有订阅模式不被修改。existing只采纳条件，必须明确列出原实验与既有方案的金额/赔率/资金差异。预览及创建都校验订阅实际玩法能力（含过关单玩法选择），不以仅同源放行不兼容玩法。existing的新路由单轮风控使用inherit_subscription，资金及赔率使用inherit，不使用默认inherit_rule覆盖现有策略；明确填写的新规则日风控独立生效。

赔率以冻结snapshot的实际赔率和退本语义为准。实际赔率用现有odds_overrides表达；如果当前目录退本/结算语义与冻结快照不同且无法表示，拒绝“实验设置”映射并允许条件采纳，不静默采用新目录。

### 可信来源

平台已有同源：仅在当前账号可用的source_type=`ai_trading_simulator_export`中，规范化可信origin、严格单predictor导出path匹配predictor_id；performance_url若存在须同origin同ID。排除consensus、路径伪装、同名不同ID、相同ID不同站点、归档来源。source identity字段不包含token。

可信origin由服务配置`RULE_LAB_EXPORT_BASE_URL`提供；未配置时，可从当前账号既有单predictor AI来源的唯一loopback origin推导。多origin、非loopback或无可推导值时返回source_creation不可用并引导现有来源管理页接入；不能猜测远程origin。UI不能提交URL。

缺少同源时，仅对`RuleLabSource.get_predictor`当前仍公开且启用的predictor，构造可信origin + `/api/export/predictors/{id}/signals?view=latest`；headers只含Accept，timeout沿既有默认10。上游records/analysis公开导出支持匿名（AITradingSimulator/app.py:_resolve_signal_export_access），无需复制token。新source为当前用户private、inactive；规则启用前来源需由现有来源入口启用，页面成功摘要明确提示。若希望新source active仅用于同步，必须在创建页面明确选择，默认不创建背景拉取行为。

## 7. 验证与交付

关键测试：批次72形状仅有过关订阅时新建均注并保持旧订阅；existing条件采纳；无source可信origin新建；常量20/50/100样本；pure always无performance；非法来源/目标/收藏权限；失效预览；重试/并发唯一；故障第二步rollback；删除实验后规则出处；修改规则/订阅检测差异；迁移两次保持旧表数据/实验库字节级定义与游标。

真实临时WSGI/SQLite+Chromium覆盖实验/收藏入口、选择已有与新建、差异确认、失败重试、深链、手机、键盘焦点和零JS异常。保留旧自动触发/订阅/实验相关回归。部署只做加表、代码和静态资源更新，已有批次/规则继续原语义；不得为验收在生产创建/启用实盘规则。

## 8. 风险与应对

| 触发条件 | 风险 | 应对 |
| --- | --- | --- |
| 误以同名即同源 | 下注用错预测 | origin+predictor ID，跨站阻止 |
| 有过关方案但均注实验 | 偷取代资金策略 | 默认new；existing明确condition_only |
| 生产规则列表变大 | 逐规则N+1查询 | user索引+批量关联读取，只有关联规则比较快照 |
| worker正在增量 | 结果updated_at导致假过期 | 仅语义定义hash |
| 数据库中途失败 | 留半个来源/订阅 | 单主库事务和持久收据 |
| 原输入已清理 | 无法重跑核对 | 此功能不依赖重跑，出处来自冻结定义 |
| 源定义删除后重试 | 已提交被误报失败 | 先查request收据，后验证原来源 |

PRD追溯：FR-001具体版本与收藏入口→§2/§5；FR-002条件映射→§6；FR-003/004/005同源订阅/缺失补齐→§6；FR-008未启用和原子创建→§4；FR-006/007双向出处/偏离→§4/§5；NFR-001旧结果保持→§2/§7；NFR-002权限→§4/§5/§6；NFR-003交互与成本→§3/§5/§7。

**STATUS**: DONE
**REASON**: 基于现有代码确定了API、映射边界、事务、来源身份和兼容验收，未引入新依赖或回测语义改动。
