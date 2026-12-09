"""资金实验的持久化边界；旧空配置不初始化或重写资金状态。"""
from __future__ import annotations

import json

from pc28touzhu.domain.rule_lab_staking import initial_staking_runtime, normalize_staking_policy
from pc28touzhu.domain.rule_lab_entry import uses_entry_timing
from pc28touzhu.domain.rule_lab_templates import MAX_STAKING_CANDIDATES


def init_schema(connection):
    additions = {
        'lab_batches': [('staking_policy_json', "TEXT NOT NULL DEFAULT '{}' ")],
        'lab_experiments': [('staking_runtime_json', "TEXT NOT NULL DEFAULT '{}' ")],
        'lab_decisions': [('staking_context_json', "TEXT NOT NULL DEFAULT '{}' ")],
        'lab_studies': [('kind', "TEXT NOT NULL DEFAULT 'risk'"),
                        ('origin_snapshot_json', "TEXT NOT NULL DEFAULT '{}' ")],
    }
    for table, fields in additions.items():
        existing = {row[1] for row in connection.execute('PRAGMA table_info(' + table + ')')}
        for name, definition in fields:
            if name not in existing:
                connection.execute('ALTER TABLE ' + table + ' ADD COLUMN ' + name + ' ' + definition)


def write_initial_staking(connection, batch_id, config):
    value = normalize_staking_policy(config.get('staking_policy'), metric=config['metric'],
                                    stake_cents=config['stake_cents'], risk_policy=config.get('risk_policy'))
    dump = lambda item: json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    connection.execute('UPDATE lab_batches SET staking_policy_json=? WHERE id=?', (dump(value), batch_id))
    connection.execute('UPDATE lab_experiments SET staking_runtime_json=? WHERE batch_id=?',
                       (dump(initial_staking_runtime(value)), batch_id))


def staking_options():
    from pc28touzhu.domain.rule_lab_staking import STAKE_LIMITS
    from pc28touzhu.domain.rule_lab import DEFAULT_SETTLEMENT_RULE_IDS
    return dict(modes=[dict(id='fixed',label='均注 · 资金模拟'),dict(id='martingale',label='有限倍投'),dict(id='win_streak_roll',label='单玩法过关')],
        max_candidates=MAX_STAKING_CANDIDATES,policy_versions=[1,2],default_policy_version=2,cycle_funding_modes=['fixed','equity_percent'],
        cycle_funding_percent=dict(min=0.01,max=100),day_transitions=['carry','restart'],initial_capital=dict(min=1,max=100000000),
        stake_limits={metric:dict(min=1,max=limit) for metric,limit in STAKE_LIMITS.items()},
        entry=dict(metrics=list(STAKE_LIMITS),policy_version=2,default={'enabled':False},
                   max_windows=24,weekdays=[1,2,3,4,5,6,7]),
        group_plays={'kill_group':dict(unit_count=3,roll_minimum=3,max_per_combo=500,roll_base_maximum=1500,
            selection_modes=['follow','fixed','filter'],max_windows=24,weekdays=[1,2,3,4,5,6,7],
            default_settlement_rule_ids=list(DEFAULT_SETTLEMENT_RULE_IDS))},
        multiplier=dict(min_exclusive=1,max=10,decimals=4,default=2),max_steps=dict(min=1,max=20,default=5),
        refund_actions=['hold','reset'],cap_actions=['stop_round','reset','hold'],target_streak=dict(min=1,max=100,default=3),roll_modes=['chain','all_in'],end_actions=['wait_condition','new_cycle','close_day'])


def _origin(service,c,user_id,source):
    from pc28touzhu.services.rule_lab_store import RuleLabError,_load
    from pc28touzhu.services.rule_lab_templates import validate_request,fingerprint
    from pc28touzhu.services.rule_lab_favorites import _owned,definition
    if not isinstance(source,dict):raise RuleLabError('invalid_input','请选择实验或收藏作为来源')
    if source.get('kind')=='experiment':
        validate_request(source,('kind','batch_id','experiment_id'))
        if any(type(source[k]) is not int or source[k]<1 for k in ('batch_id','experiment_id')):
            raise RuleLabError('invalid_input','实验来源编号无效')
        batch=service.store._owned(c,user_id,source['batch_id'])
        if batch['status']=='deleting':raise RuleLabError('deleting','原实验正在删除',409)
        exp=c.execute('SELECT * FROM lab_experiments WHERE id=? AND batch_id=?',(source['experiment_id'],batch['id'])).fetchone()
        if exp is None:raise RuleLabError('not_found','实验版本不存在',404)
        frozen=definition(batch,exp)
        frozen.update(condition_key=exp['condition_key'],condition_name=exp['name'],predictor_name=batch['predictor_name'],
            template_pack=batch['template_pack'],template_snapshot=_load(batch['template_snapshot_json']),
            risk_template_snapshot=_load(batch['risk_template_snapshot_json']))
        name=batch['name']+' · '+exp['name'];revision=fingerprint(frozen)
    elif source.get('kind')=='favorite':
        validate_request(source,('kind','favorite_id','expected_revision'))
        row=_owned(c,user_id,source['favorite_id'])
        if type(source['expected_revision']) is not int or row['revision']!=source['expected_revision']:
            raise RuleLabError('stale_revision','收藏已修改，请重新读取',409)
        frozen=_load(row['snapshot_json']);name=row['name']
        revision=fingerprint(dict(revision=row['revision'],definition_hash=frozen['definition_hash']))
    else:raise RuleLabError('invalid_input','策略对照来源类型无效')
    service._source_predictor(frozen['predictor_id'])
    return dict(source, name=name, predictor_id=frozen['predictor_id'],predictor_name=frozen['predictor_name'],
        metric=frozen['metric'],condition=frozen['condition'],condition_key=frozen['condition_key'],
        condition_name=frozen['condition_name'],settlement_rule_id=frozen['settlement_rule_id'],
        settlement_snapshot=frozen['settlement_snapshot'],risk_policy=frozen['risk_policy'],
        stake_amount=frozen['stake_cents']/100,template_snapshot=frozen.get('template_snapshot',{}),
        risk_template_snapshot=frozen.get('risk_template_snapshot',{}),
        **({'staking_policy':frozen['staking_policy']} if frozen.get('staking_policy') else {})),revision


def _selection(service,c,user_id,payload,now):
    import copy
    from pc28touzhu.domain.rule_lab import normalize_batch_payload
    from pc28touzhu.domain.rule_lab_staking_preview import staking_diagnostics
    from pc28touzhu.services.rule_lab_store import RuleLabError
    from pc28touzhu.services.rule_lab_templates import validate_request,fingerprint
    from pc28touzhu.services.rule_lab_bulk import capacity,blockers_for
    optional=('max_stake','stake_amount','risk_policy','policy_version','staking_template')
    validate_request(payload,('source','start_date','end_date','initial_capital','candidates'),optional=optional)
    origin,source_revision=_origin(service,c,user_id,payload['source'])
    if origin.get('staking_policy',{}).get('chase'):
        raise RuleLabError('invalid_input','追损段对照请使用“来源倍投实验”，以保留相同层数的均注基准')
    candidates=payload['candidates'];version=payload.get('policy_version',1)
    if type(version) is not int or version not in (1,2):raise RuleLabError('invalid_input','资金策略版本无效')
    if not isinstance(candidates,list) or not 1<=len(candidates)<=MAX_STAKING_CANDIDATES:
        raise RuleLabError('invalid_input','请选择1至15个资金策略候选')
    template_snapshot=None
    if payload.get('staking_template') is not None:
        from pc28touzhu.services.rule_lab_templates import _owned,present
        from pc28touzhu.domain.rule_lab_templates import staking_candidates
        ref=payload['staking_template'];validate_request(ref,('id','expected_revision'))
        template=present(_owned(c,user_id,ref['id']))
        if template['kind']!='staking' or origin['metric'] not in template['metrics']:
            raise RuleLabError('invalid_input','倍投对比模板不适用于该实验')
        if type(ref['expected_revision']) is not int or ref['expected_revision']!=template['revision']:
            raise RuleLabError('stale_revision','倍投对比模板已变化，请重新应用模板',409)
        if candidates!=staking_candidates(template['definition']):
            raise RuleLabError('invalid_input','候选与引用的倍投模板不一致，请重新应用或改用自定义候选')
        template_snapshot={key:template[key] for key in ('id','name','revision','definition')}
    base_policy=dict(version=version,mode='fixed',initial_capital=payload['initial_capital'])
    if origin['metric']=='kill_group':
        if version!=2:raise RuleLabError('invalid_input','杀组资金对照须使用版本2')
        inherited=origin['staking_policy']
        base_policy.update({key:copy.deepcopy(inherited[key]) for key in ('play_type','selection','entry')})
    elif uses_entry_timing(origin.get('staking_policy')):
        if version!=2:raise RuleLabError('invalid_input','带开轮设置的资金对照须使用版本2')
        base_policy['entry']=copy.deepcopy(origin['staking_policy']['entry'])
    if 'max_stake' in payload:base_policy['max_stake']=payload['max_stake']
    common_stake=payload.get('stake_amount',origin['stake_amount'])
    common_risk=payload.get('risk_policy',origin['risk_policy'])
    def configuration(strategy,stake,risk):
        try:
            cfg=normalize_batch_payload(dict(name='资金策略基准',mode='backtest',predictor_id=origin['predictor_id'],
                metric=origin['metric'],stake_amount=stake,start_date=payload['start_date'],end_date=payload['end_date'],
                risk_policy=risk,staking_policy=dict(base_policy,**strategy)),now=now)
        except ValueError as exc:raise RuleLabError('invalid_input',str(exc)) from exc
        cfg.update(template_pack='custom_v1',template_snapshot=origin['template_snapshot'],
            risk_template_snapshot=origin['risk_template_snapshot'] if cfg['risk_policy']==origin['risk_policy'] else {})
        return cfg
    config=configuration({},common_stake,common_risk)
    def variant(key,label,cfg):
        changes=[]
        if cfg['stake_cents']!=config['stake_cents']:changes.append('起注金额：%s → %s 元'%(config['stake_cents']/100,cfg['stake_cents']/100))
        if cfg['risk_policy']!=config['risk_policy']:changes.append('轮次或账户风控与均注基准不同')
        if origin['metric']=='kill_group' and cfg['staking_policy']['mode']=='win_streak_roll':
            changes.append('金额单位：均注基准按每个组合；过关按每轮总资金，金额相同也不代表投入相同')
        return dict(key=key,label=label,staking_policy=cfg['staking_policy'],stake_amount=cfg['stake_cents']/100,
            risk_policy=cfg['risk_policy'],risk_template_snapshot=cfg['risk_template_snapshot'],changes=changes,
            diagnostics=staking_diagnostics(cfg['staking_policy'],risk_policy=cfg['risk_policy'],base_stake_cents=cfg['stake_cents'],metric=cfg['metric'],snapshot=origin['settlement_snapshot']))
    variants=[variant('baseline','均注基准',config)]
    def identity(v):return fingerprint({k:v[k] for k in ('staking_policy','stake_amount','risk_policy')})
    seen={identity(variants[0])};warnings=[]
    for candidate in candidates:
        validate_request(candidate,('label','strategy'),optional=('stake_amount','risk_policy'))
        if not isinstance(candidate['label'],str) or not 1<=len(candidate['label'].strip())<=60:
            raise RuleLabError('invalid_input','候选名称须为1至60个字符')
        strategy=candidate['strategy'];modes=('fixed','martingale','win_streak_roll') if version==2 else ('martingale','win_streak_roll')
        if not isinstance(strategy,dict) or strategy.get('mode') not in modes:
            raise RuleLabError('invalid_input','请选择支持的资金策略')
        allowed={'mode','multiplier','max_steps','refund_action','cap_action','target_streak','roll_mode','on_target','on_bust'}
        if version==2:allowed.update(('cycle_funding','day_transition'))
        if set(strategy)-allowed:raise RuleLabError('invalid_input','候选包含不支持的资金字段')
        cfg=configuration(strategy,candidate.get('stake_amount',common_stake),candidate.get('risk_policy',common_risk))
        item=variant('candidate_'+str(len(variants)),candidate['label'].strip(),cfg)
        signature=identity(item)
        if signature in seen:
            warnings.append(candidate['label'].strip()+'：与已有完整配置相同，已合并');continue
        seen.add(signature);variants.append(item)
    if len(variants)<2:raise RuleLabError('invalid_input','至少需要一个与基准不同的完整方案')
    basis='configured_plans' if any(v['changes'] for v in variants) else 'staking_only'
    cap=capacity(service.store,c,user_id);blocked=blockers_for(cap)
    revision='staking-study:'+fingerprint(dict(source_revision=source_revision,source=payload['source'],config=config,
        variants=[{k:v[k] for k in ('key','label','staking_policy','stake_amount','risk_policy')} for v in variants],staking_template=template_snapshot))
    origin=copy.deepcopy(origin)
    origin['comparison_settings']=dict(stake_amount=config['stake_cents']/100,risk_policy=config['risk_policy'],policy_version=version,comparison_basis=basis)
    if template_snapshot:origin['staking_template']=template_snapshot
    preview=dict(available=not blocked,preview_revision=revision,source_revision=source_revision,origin=origin,comparison_basis=basis,
        variants=variants,new_experiments=len(variants),batch_count=len(variants),capacity=cap,blockers=blocked,warnings=warnings)
    return preview,config


def preview_staking(service,user_id,payload,*,now):
    from pc28touzhu.domain.rule_lab import normalize_batch_payload,ALLOWED_SETTLEMENT_RULE_IDS
    from pc28touzhu.domain.settlement_rules import build_settlement_snapshot
    from pc28touzhu.domain.rule_lab_staking_preview import staking_diagnostics
    from pc28touzhu.services.rule_lab_templates import validate_request
    from pc28touzhu.services.rule_lab_store import RuleLabError
    validate_request(payload,('metric','stake_amount','risk_policy','staking_policy'),optional=('settlement_rule_id','settlement_rule_ids','source_batch_id'))
    if 'settlement_rule_id' in payload and 'settlement_rule_ids' in payload:
        raise RuleLabError('invalid_input','请只提供一组冻结赔率选择')
    rid=payload.get('settlement_rule_id','pc28_netdisk_regular')
    if rid not in ALLOWED_SETTLEMENT_RULE_IDS:raise RuleLabError('invalid_input','请选择支持的冻结赔率')
    try:
        cfg=normalize_batch_payload(dict(name='资金路径预览',mode='live',predictor_id=1,**{k:v for k,v in payload.items() if k not in ('settlement_rule_id','source_batch_id')}),now=now)
        if not cfg.get('staking_policy'):raise ValueError('请先启用资金模拟')
        if 'source_batch_id' in payload:
            from pc28touzhu.services.rule_lab_store import _load
            bid=payload['source_batch_id']
            if type(bid) is not int or bid<1:raise ValueError('原批次编号无效')
            with service.store._connect() as c:
                batch=service.store._owned(c,user_id,bid)
                if batch['metric']!=cfg['metric']:raise ValueError('更换玩法后不能使用原冻结赔率')
                snapshots={r['settlement_rule_id']:_load(r['settlement_snapshot_json']) for r in c.execute('SELECT settlement_rule_id,settlement_snapshot_json FROM lab_experiments WHERE batch_id=? ORDER BY id',(bid,))}
            if 'settlement_rule_ids' in cfg:
                wanted=cfg['settlement_rule_ids']
                if not set(wanted)<=set(snapshots):raise ValueError('请选择原实验已有的冻结赔率')
                snapshots={key:snapshots[key] for key in wanted}
        else:snapshots={key:build_settlement_snapshot(rule_source='subscription_fixed',settlement_rule_id=key,fallback_profit_ratio=1,resolved_from='rule_lab') for key in cfg.get('settlement_rule_ids',[rid])}
        if not snapshots:raise ValueError('没有可用的冻结赔率')
        results=[dict(settlement_rule_id=key,settlement_rule_name=snapshot['rule']['name'],diagnostics=staking_diagnostics(cfg['staking_policy'],risk_policy=cfg['risk_policy'],base_stake_cents=cfg['stake_cents'],metric=cfg['metric'],snapshot=snapshot)) for key,snapshot in snapshots.items()]
    except ValueError as exc:raise RuleLabError('invalid_input',str(exc)) from exc
    return dict(diagnostics=results[0]['diagnostics'],diagnostics_by_rule=results,staking_policy=cfg['staking_policy'],risk_policy=cfg['risk_policy'],stake_amount=cfg['stake_cents']/100,settlement_rule_id=results[0]['settlement_rule_id'])


def preview_staking_study(service,user_id,payload,*,now):
    with service.store._connect() as c:
        c.execute('BEGIN')
        return _selection(service,c,user_id,payload,now)[0]


def create_staking_study(service,user_id,payload,*,now):
    from pc28touzhu.services.rule_lab_store import RuleLabError,_dump
    from pc28touzhu.services.rule_lab_templates import validate_request,receipt,save_receipt,fingerprint
    from pc28touzhu.services.rule_lab_management import _insert_batch,allocate_id
    validate_request(payload,('source','start_date','end_date','initial_capital','candidates','name','request_id','preview_revision','enqueue'),optional=('max_stake','stake_amount','risk_policy','policy_version','staking_template'))
    if not isinstance(payload['name'],str) or not 1<=len(payload['name'].strip())<=80 or type(payload['enqueue']) is not bool or not isinstance(payload['preview_revision'],str):
        raise RuleLabError('invalid_input','名称、预览标识或入队开关无效')
    action='staking-study.create'
    with service.store._connect(write=True) as c:
        previous=receipt(c,user_id,action,payload)
        if previous:return previous
        raw={k:v for k,v in payload.items() if k not in ('name','request_id','preview_revision','enqueue')}
        preview,config=_selection(service,c,user_id,raw,now)
        if preview['preview_revision']!=payload['preview_revision']:
            raise RuleLabError('stale_revision','来源或策略配置已变化，请重新预览',409)
        if preview['blockers']:raise RuleLabError('capacity_exceeded',preview['blockers'][0]['message'],409)
        service.store._require_space();origin=preview['origin'];name=payload['name'].strip()
        definitions=[dict(condition_key=origin['condition_key'],name=origin['condition_name'],condition=origin['condition'],
            settlement_rule_id=origin['settlement_rule_id'],settlement_snapshot=origin['settlement_snapshot'])]
        ids=[]
        for variant in preview['variants']:
            child=dict(config,name=(name+' · '+variant['label'])[:80],stake_cents=round(variant['stake_amount']*100),risk_policy=variant['risk_policy'],risk_template_snapshot=variant['risk_template_snapshot'],staking_policy=variant['staking_policy'],creation_request_id=payload['request_id'])
            ids.append(_insert_batch(c,user_id,child,origin['predictor_name'],definitions,now))
        sid=allocate_id(c,'lab_studies')
        c.execute('''INSERT INTO lab_studies(id,user_id,request_id,name,source_batch_id,request_hash,created_at,updated_at,kind,origin_snapshot_json)
            VALUES(?,?,?,?,?,?,?,?,'staking',?)''',(sid,user_id,payload['request_id'],name,ids[0],fingerprint(payload),now,now,_dump(origin)))
        for index,(bid,variant) in enumerate(zip(ids,preview['variants'])):
            c.execute('INSERT INTO lab_study_batches(study_id,batch_id,variant_key,position,label,change_json) VALUES(?,?,?,?,?,?)',
                (sid,bid,variant['key'],index,variant['label'],_dump(['资金策略：'+variant['label']]+variant['changes'])))
        if origin.get('staking_template'):
            from pc28touzhu.services.rule_lab_history import register_study
            register_study(c,sid,user_id,config,config,now=now)
        if payload['enqueue']:
            from pc28touzhu.services.rule_lab_queue import register
            register(service.store,c,user_id,'study',sid,now,origin='study')
        result=dict(created=True,study=service.store._study(c,service.store._owned_study(c,user_id,sid)))
        save_receipt(c,user_id,action,payload,result,now)
        return result


FUNDING_CSV_FIELDS=['staking_mode','staking_policy','initial_capital','max_stake','balance','available_balance',
    'reserved_amount','funding_stop_reason','funding_stop_issue','staking_result','average_stake','max_actual_stake',
    'max_stake_percent_initial','turnover_multiple','execution_assumptions','stake_unit_count','amount_basis','entry_policy','selection_policy']


def funding_csv(policy,result):
    if not policy:return {}
    value=result or {}
    return dict(staking_mode=policy['mode'],staking_policy=json.dumps(policy,ensure_ascii=False,separators=(',',':')),
        initial_capital=policy['initial_capital'],max_stake=policy['max_stake'],
        balance=value.get('balance_cents',0)/100,available_balance=value.get('available_cents',0)/100,
        reserved_amount=value.get('reserved_cents',0)/100,funding_stop_reason=value.get('stop_reason',''),
        funding_stop_issue=value.get('stop_issue'),staking_result=json.dumps(value,ensure_ascii=False,separators=(',',':')),
        average_stake=value['average_stake_cents']/100 if value.get('average_stake_cents') is not None else None,
        max_actual_stake=value.get('max_stake_cents',0)/100,max_stake_percent_initial=value.get('max_stake_percent_initial'),
        turnover_multiple=value.get('turnover_multiple'),
        stake_unit_count=3 if policy.get('play_type')=='kill_group' else 1,
        amount_basis=('cycle_total' if policy['mode']=='win_streak_roll' else 'per_combo') if policy.get('play_type')=='kill_group' else 'single_stake',
        entry_policy=json.dumps(policy.get('entry',{}),ensure_ascii=False,separators=(',',':')),
        selection_policy=json.dumps(policy.get('selection',{}),ensure_ascii=False,separators=(',',':')),
        execution_assumptions=('按来源入库/抓取可用时间、上一期开奖可用时间和开轮时段回放；最晚开奖前40秒；' if uses_entry_timing(policy) else '开奖前40秒已生成的信号；')+
            ('三笔分别结算，整组净利推进；' if policy.get('play_type')=='kill_group' else '')+
            '已接纳下注；冻结赔率结算；无隐式补款；未模拟外部拒单、网络故障及到账延迟')
