"""资金实验的持久化边界；旧空配置不初始化或重写资金状态。"""
from __future__ import annotations

import json

from pc28touzhu.domain.rule_lab_staking import initial_staking_runtime, normalize_staking_policy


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
    return dict(modes=[dict(id='fixed',label='均注 · 资金模拟'),dict(id='martingale',label='有限倍投'),dict(id='win_streak_roll',label='单玩法过关')],
        max_candidates=2,initial_capital=dict(min=1,max=100000000),
        stake_limits={metric:dict(min=1,max=limit) for metric,limit in STAKE_LIMITS.items()},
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
        risk_template_snapshot=frozen.get('risk_template_snapshot',{})),revision


def _selection(service,c,user_id,payload,now):
    import copy
    from pc28touzhu.domain.rule_lab import normalize_batch_payload
    from pc28touzhu.services.rule_lab_store import RuleLabError
    from pc28touzhu.services.rule_lab_templates import validate_request,fingerprint
    from pc28touzhu.services.rule_lab_bulk import capacity,blockers_for
    validate_request(payload,('source','start_date','end_date','initial_capital','candidates'),optional=('max_stake',))
    origin,source_revision=_origin(service,c,user_id,payload['source'])
    candidates=payload['candidates']
    if not isinstance(candidates,list) or not 1<=len(candidates)<=2:
        raise RuleLabError('invalid_input','请选择1至2个资金策略候选')
    base_policy=dict(version=1,mode='fixed',initial_capital=payload['initial_capital'])
    if 'max_stake' in payload:base_policy['max_stake']=payload['max_stake']
    try:
        config=normalize_batch_payload(dict(name='资金策略基准',mode='backtest',predictor_id=origin['predictor_id'],
            metric=origin['metric'],stake_amount=origin['stake_amount'],start_date=payload['start_date'],end_date=payload['end_date'],
            risk_policy=origin['risk_policy'],staking_policy=base_policy),now=now)
    except ValueError as exc:raise RuleLabError('invalid_input',str(exc)) from exc
    config.update(template_pack='custom_v1',template_snapshot=origin['template_snapshot'],risk_template_snapshot=origin['risk_template_snapshot'])
    variants=[dict(key='baseline',label='均注基准',staking_policy=config['staking_policy'])]
    seen=set();warnings=[]
    for candidate in candidates:
        validate_request(candidate,('label','strategy'))
        if not isinstance(candidate['label'],str) or not 1<=len(candidate['label'].strip())<=60:
            raise RuleLabError('invalid_input','候选名称须为1至60个字符')
        strategy=candidate['strategy']
        if not isinstance(strategy,dict) or strategy.get('mode') not in ('martingale','win_streak_roll'):
            raise RuleLabError('invalid_input','候选仅支持有限倍投或单玩法过关')
        if set(strategy)-{'mode','multiplier','max_steps','refund_action','cap_action','target_streak','roll_mode','on_target','on_bust'}:
            raise RuleLabError('invalid_input','候选不能覆盖共用资金或包含未知字段')
        try:
            value=normalize_staking_policy(dict(base_policy,**strategy),metric=config['metric'],
                stake_cents=config['stake_cents'],risk_policy=config['risk_policy'])
        except ValueError as exc:raise RuleLabError('invalid_input',str(exc)) from exc
        identity=fingerprint(value)
        if identity in seen:
            warnings.append(candidate['label'].strip()+'：与已有候选相同，已合并');continue
        seen.add(identity);variants.append(dict(key='candidate_'+str(len(variants)),label=candidate['label'].strip(),staking_policy=value))
    cap=capacity(service.store,c,user_id);blocked=blockers_for(cap,len(variants),len(variants))
    revision='staking-study:'+fingerprint(dict(source_revision=source_revision,source=payload['source'],
        config=config,variants=variants))
    preview=dict(available=not blocked,preview_revision=revision,source_revision=source_revision,origin=copy.deepcopy(origin),
        variants=variants,new_experiments=len(variants),batch_count=len(variants),capacity=cap,blockers=blocked,warnings=warnings)
    return preview,config


def preview_staking_study(service,user_id,payload,*,now):
    with service.store._connect() as c:
        c.execute('BEGIN')
        return _selection(service,c,user_id,payload,now)[0]


def create_staking_study(service,user_id,payload,*,now):
    from pc28touzhu.services.rule_lab_store import RuleLabError,_dump
    from pc28touzhu.services.rule_lab_templates import validate_request,receipt,save_receipt,fingerprint
    from pc28touzhu.services.rule_lab_management import _insert_batch,allocate_id
    validate_request(payload,('source','start_date','end_date','initial_capital','candidates','name','request_id','preview_revision','enqueue'),optional=('max_stake',))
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
            child=dict(config,name=(name+' · '+variant['label'])[:80],staking_policy=variant['staking_policy'],creation_request_id=payload['request_id'])
            ids.append(_insert_batch(c,user_id,child,origin['predictor_name'],definitions,now))
        sid=allocate_id(c,'lab_studies')
        c.execute('''INSERT INTO lab_studies(id,user_id,request_id,name,source_batch_id,request_hash,created_at,updated_at,kind,origin_snapshot_json)
            VALUES(?,?,?,?,?,?,?,?,'staking',?)''',(sid,user_id,payload['request_id'],name,ids[0],fingerprint(payload),now,now,_dump(origin)))
        for index,(bid,variant) in enumerate(zip(ids,preview['variants'])):
            c.execute('INSERT INTO lab_study_batches(study_id,batch_id,variant_key,position,label,change_json) VALUES(?,?,?,?,?,?)',
                (sid,bid,variant['key'],index,variant['label'],_dump(['资金策略：'+variant['label']])))
        if payload['enqueue']:
            from pc28touzhu.services.rule_lab_queue import register
            register(service.store,c,user_id,'study',sid,now,origin='study')
        result=dict(created=True,study=service.store._study(c,service.store._owned_study(c,user_id,sid)))
        save_receipt(c,user_id,action,payload,result,now)
        return result


FUNDING_CSV_FIELDS=['staking_mode','staking_policy','initial_capital','max_stake','balance','available_balance',
    'reserved_amount','funding_stop_reason','funding_stop_issue','staking_result']


def funding_csv(policy,result):
    if not policy:return {}
    value=result or {}
    return dict(staking_mode=policy['mode'],staking_policy=json.dumps(policy,ensure_ascii=False,separators=(',',':')),
        initial_capital=policy['initial_capital'],max_stake=policy['max_stake'],
        balance=value.get('balance_cents',0)/100,available_balance=value.get('available_cents',0)/100,
        reserved_amount=value.get('reserved_cents',0)/100,funding_stop_reason=value.get('stop_reason',''),
        funding_stop_issue=value.get('stop_issue'),staking_result=json.dumps(value,ensure_ascii=False,separators=(',',':')))
