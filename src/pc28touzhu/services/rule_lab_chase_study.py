"""A source-wide finite chase study with frozen inputs and paired fixed baselines."""
from __future__ import annotations

import copy
from datetime import date,datetime,timedelta,timezone

from pc28touzhu.domain.rule_lab import METRICS,ALLOWED_SETTLEMENT_RULE_IDS
from pc28touzhu.domain.rule_lab_staking import normalize_staking_policy,_number
from pc28touzhu.services.rule_lab_store import RuleLabError,_dump
from pc28touzhu.services.rule_lab_templates import validate_request,fingerprint,receipt,save_receipt
from pc28touzhu.services.rule_lab_bulk import capacity,blockers_for


FIELDS=('predictor_id','metrics','start_date','end_date','initial_capital','base_total_amount','settlement_rule_id','cooldown_issues')
METRIC_NAMES={'big_small':'大小','odd_even':'单双','combo':'组合','kill_group':'杀组'}
# The fixed comparator follows the same profit/loss events and segment depth.
# Three-layer and four-layer candidates therefore need distinct baselines.
VARIANTS=(('fixed3','均注 · 3层段','fixed',1,3,'fixed3'),
          ('fixed4','均注 · 4层段','fixed',1,4,'fixed4'),
          ('m2s3','2倍 · 3层','martingale',2,3,'fixed3'),
          ('m2s4','2倍 · 4层','martingale',2,4,'fixed4'),
          ('m3s3','3倍 · 3层','martingale',3,3,'fixed3'),
          ('m4s3','4倍 · 3层','martingale',4,3,'fixed3'))


def _prepare(service,user_id,payload,now):
    validate_request(payload,FIELDS)
    metrics=payload['metrics']
    if not isinstance(metrics,list) or not 1<=len(metrics)<=4 or any(not isinstance(m,str) or m not in METRICS for m in metrics) or len(set(metrics))!=len(metrics):
        raise RuleLabError('invalid_input','请选择1至4种不重复的玩法')
    if not isinstance(payload['settlement_rule_id'],str) or payload['settlement_rule_id'] not in ALLOWED_SETTLEMENT_RULE_IDS:
        raise RuleLabError('invalid_input','请选择支持的冻结赔率')
    try:
        total=_number(payload['base_total_amount'],'每期基础总投入',minimum=1,maximum=500,integer=True)
        capital=_number(payload['initial_capital'],'共同初始本金',minimum=1,maximum=100000000)
        cooldown=_number(payload['cooldown_issues'],'开轮间隔',minimum=0,maximum=1000000,integer=True)
        if 'kill_group' in metrics and total%3:raise ValueError('包含杀组时，每期基础总投入须为3的整数倍')
        start=date.fromisoformat(payload['start_date']);end=date.fromisoformat(payload['end_date'])
        today=datetime.fromisoformat(now.replace('Z','+00:00')).astimezone(timezone(timedelta(hours=8))).date()
        if start>end or end>=today:raise ValueError('请选择完整历史日，结束日期最晚为昨天')
        if capital<total*21:raise ValueError('共同本金不足以覆盖4倍3层完整追损段所需的'+str(total*21)+'元')
    except (ValueError,TypeError) as exc:raise RuleLabError('invalid_input',str(exc)) from exc
    risk=dict(version=1,mode='round',round=dict(enabled=False),day=dict(enabled=False),cooldown_issues=cooldown,
              execution_contract_version=2,stat_date_basis='draw',admission_date_basis='decision')
    rows=[];summaries=[];paired={};predictor=None
    for metric in METRICS:
        if metric not in metrics:continue
        stake=total//3 if metric=='kill_group' else total
        common=dict(version=2,mode='fixed',initial_capital=capital,max_stake=500,
                    entry=dict(enabled=False),chase=dict(max_losses=3))
        config,predictor,definitions=service._resolve_definition(user_id,dict(name='来源倍投对照',mode='backtest',
            predictor_id=payload['predictor_id'],metric=metric,template_pack='basic_v2',stake_amount=stake,
            start_date=payload['start_date'],end_date=payload['end_date'],settlement_rule_ids=[payload['settlement_rule_id']],
            risk_policy=risk,staking_policy=common),now=now)
        variants=[]
        for key,label,mode,multiplier,layers,baseline in VARIANTS:
            policy=dict(common,mode=mode,chase=dict(max_losses=layers))
            if mode=='martingale':policy.update(multiplier=multiplier,max_steps=layers,refund_action='hold',cap_action='stop_round')
            try:policy=normalize_staking_policy(policy,metric=metric,stake_cents=config['stake_cents'],risk_policy=config['risk_policy'])
            except ValueError as exc:raise RuleLabError('invalid_input',str(exc)) from exc
            amounts=[total*multiplier**step for step in range(layers)]
            if stake*multiplier**(layers-1)>policy['max_stake']:
                raise RuleLabError('invalid_input',METRIC_NAMES[metric]+'的末层注额超过500元上限，请降低基础投入')
            variant=dict(key=metric+':'+key,label=METRIC_NAMES[metric]+' · '+label,
                baseline_key=metric+':'+baseline,staking_policy=policy,
                sequence_stakes=amounts,sequence_loss_amount=sum(amounts))
            variants.append(variant);paired[variant['key']]=variant['baseline_key']
            rows.append(dict(config=dict(config,staking_policy=policy),experiments=definitions,variant=variant))
        summaries.append(dict(metric=metric,name=METRIC_NAMES[metric],stake_amount=stake,base_total_amount=total,
            condition_count=len({e['condition_key'] for e in definitions}),experiment_count=len(definitions)*len(VARIANTS),variants=variants))
    origin=dict(kind='source_chase',plan_version=1,predictor_id=predictor['id'],predictor_name=predictor['name'],
        metrics=[m['metric'] for m in summaries],template_pack='basic_v2',settlement_rule_id=payload['settlement_rule_id'],
        start_date=payload['start_date'],end_date=payload['end_date'],initial_capital=capital,base_total_amount=total,
        comparison_settings=dict(comparison_basis='paired_chase',paired_baselines=paired,
            rule='单期整组净盈利结束；净亏损升层；整期持平保持；末层亏损结束；重新等待条件及开轮间隔',
            risk_policy=rows[0]['config']['risk_policy']))
    return rows,summaries,origin


def _preview(service,c,user_id,rows,summaries,origin):
    cap=capacity(service.store,c,user_id);blockers=blockers_for(cap)
    return dict(available=not blockers,preview_revision='chase-study:'+fingerprint(dict(rows=rows,origin=origin)),
        origin=origin,metrics=summaries,batch_count=len(rows),new_experiments=sum(len(r['experiments']) for r in rows),
        capacity=cap,blockers=blockers,warnings=[],comparison_basis='paired_chase')


def preview_chase_study(service,user_id,payload,*,now):
    rows,summaries,origin=_prepare(service,user_id,payload,now)
    with service.store._connect() as c:return _preview(service,c,user_id,rows,summaries,origin)


def create_chase_study(service,user_id,payload,*,now):
    from pc28touzhu.services.rule_lab_management import _insert_batch,allocate_id
    from pc28touzhu.services.rule_lab_history import register_study
    validate_request(payload,FIELDS+('name','request_id','preview_revision','enqueue'))
    if not isinstance(payload['name'],str) or not 1<=len(payload['name'].strip())<=80 or type(payload['enqueue']) is not bool or not isinstance(payload['preview_revision'],str):
        raise RuleLabError('invalid_input','名称、预览标识或入队开关无效')
    action='chase-study.create'
    with service.store._connect() as c:
        previous=receipt(c,user_id,action,payload)
        if previous:return previous
    rows,summaries,origin=_prepare(service,user_id,{key:payload[key] for key in FIELDS},now)
    with service.store._connect(write=True) as c:
        previous=receipt(c,user_id,action,payload)
        if previous:return previous
        preview=_preview(service,c,user_id,rows,summaries,origin)
        if preview['preview_revision']!=payload['preview_revision']:
            raise RuleLabError('stale_revision','来源或实验配置已变化，请重新预览',409)
        if preview['blockers']:raise RuleLabError('capacity_exceeded',preview['blockers'][0]['message'],409)
        service.store._require_space();ids=[];name=payload['name'].strip()
        for row in rows:
            config=copy.deepcopy(row['config']);config.update(name=(name+' · '+row['variant']['label'])[:80],creation_request_id=payload['request_id'])
            ids.append(_insert_batch(c,user_id,config,origin['predictor_name'],row['experiments'],now))
        sid=allocate_id(c,'lab_studies')
        c.execute('''INSERT INTO lab_studies(id,user_id,request_id,name,source_batch_id,request_hash,created_at,updated_at,kind,origin_snapshot_json)
            VALUES(?,?,?,?,?,?,?,?,'staking',?)''',(sid,user_id,payload['request_id'],name,ids[0],fingerprint(payload),now,now,_dump(origin)))
        for position,(bid,row) in enumerate(zip(ids,rows)):
            variant=row['variant']
            c.execute('INSERT INTO lab_study_batches(study_id,batch_id,variant_key,position,label,change_json) VALUES(?,?,?,?,?,?)',
                (sid,bid,variant['key'],position,variant['label'],_dump(['配对基准：'+variant['baseline_key'],origin['comparison_settings']['rule']])))
        register_study(c,sid,user_id,rows[0]['config'],origin,now=now)
        if payload['enqueue']:
            from pc28touzhu.services.rule_lab_queue import register
            register(service.store,c,user_id,'study',sid,now,origin='study')
        result=dict(created=True,study=service.store._study(c,service.store._owned_study(c,user_id,sid)))
        save_receipt(c,user_id,action,payload,result,now)
        return result
