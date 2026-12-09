"""Promote frozen experiment settings without changing either execution engine.

The laboratory is read-only here. A single business-ledger transaction owns every
new source, subscription, rule and durable provenance/idempotency receipt.
"""
from __future__ import annotations

import copy
import hashlib
import ipaddress
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import urlsplit

from pc28touzhu.domain.rule_lab import VALUES
from pc28touzhu.domain.execution_calendar import contract_version
from pc28touzhu.domain.settlement_rules import get_settlement_rule
from pc28touzhu.domain.subscription_strategy import normalize_subscription_strategy_input
from pc28touzhu.services.rule_lab_store import RuleLabError

DRAFT_FIELDS = {'rule_name','subscription_mode','source_mode','source_id','subscription_id',
                'subscription_name','delivery_target_ids','stake_amount','cooldown_issues',
                'max_starts_per_day','round_risk','day_risk'}
DRAFT_OPTIONAL_FIELDS = {'initial_capital'}
RULE_FIELDS = ('name','conditions','guard_groups','action','daily_risk_control','cooldown_issues',
               'cycle_policy','trigger_mode','schedule','routes','scope_mode','subscription_ids')
CONDITION_FIELDS = ('conditions','guard_groups','trigger_mode','schedule')
VERSION = 4


def _hash(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def _object(value, fields, required=()):
    if type(value) is not dict or set(value)-set(fields) or set(required)-set(value):
        raise RuleLabError('invalid_input','请求字段不完整或包含不支持的字段')
    return value


def _integer(value, label, minimum=1, maximum=9007199254740991):
    if type(value) is not int or not minimum <= value <= maximum:
        raise RuleLabError('invalid_input', label+'须为%s至%s的整数' % (minimum,maximum))
    return value


def _money(value, label, minimum=0):
    if type(value) not in (int,float):
        raise RuleLabError('invalid_input',label+'须为数字')
    try:
        number=Decimal(str(value))
        if not number.is_finite() or not Decimal(str(minimum))<=number<=100000000 or number*100!=(number*100).to_integral_value():
            raise ValueError()
    except (ValueError,InvalidOperation):
        raise RuleLabError('invalid_input',label+'超出范围或超过两位小数')
    return float(number)


def _text(value, label, maximum):
    if not isinstance(value,str) or not 1<=len(value.strip())<=maximum:
        raise RuleLabError('invalid_input',label+'长度须为1至%s个字符' % maximum)
    return value.strip()


def _origin(value):
    _object(value, {'kind','batch_id','experiment_id','favorite_id','expected_revision'}, ('kind',))
    keys={'experiment':{'kind','batch_id','experiment_id'},'favorite':{'kind','favorite_id','expected_revision'}}
    if not isinstance(value.get('kind'),str) or value['kind'] not in keys or set(value)!=keys[value['kind']]:
        raise RuleLabError('invalid_input','请选择具体实验版本或候选收藏')
    for key in keys[value['kind']]-{'kind'}:
        _integer(value[key],key)
    return dict(value)


@contextmanager
def _lab_connection(store):
    path=Path(store.db_path).resolve()
    connection=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.25)
    try:
        connection.row_factory=sqlite3.Row
        connection.execute('PRAGMA query_only=ON')
        connection.execute('BEGIN')
        yield connection
    finally:
        connection.close()


@contextmanager
def _definition(service,uid,origin):
    from pc28touzhu.services.rule_lab_favorites import definition
    with _lab_connection(service.store) as c:
        if origin['kind']=='favorite':
            row=c.execute('SELECT * FROM lab_favorites WHERE id=? AND user_id=? AND deleted_at IS NULL',
                          (origin['favorite_id'],uid)).fetchone()
            if row is None:raise RuleLabError('not_found','候选不存在',404)
            if row['revision']!=origin['expected_revision']:
                raise RuleLabError('stale_preview','候选已修改，请重新读取',409)
            saved=json.loads(row['snapshot_json'])
            frozen={key:copy.deepcopy(saved[key]) for key in ('predictor_id','metric','stake_cents','condition',
                      'settlement_rule_id','settlement_snapshot','risk_policy')}
            frozen['staking_policy']=copy.deepcopy(saved.get('staking_policy') or {})
            source=dict(batch_id=row['source_batch_id'],experiment_id=row['source_experiment_id'],favorite_id=row['id'],
                        batch_name=saved['batch_name'],experiment_name=saved['condition_name'],predictor_name=saved['predictor_name'])
        else:
            batch=c.execute('SELECT * FROM lab_batches WHERE id=? AND user_id=?',(origin['batch_id'],uid)).fetchone()
            if batch is None:raise RuleLabError('not_found','实验批次不存在',404)
            if batch['status']=='deleting':raise RuleLabError('stale_preview','实验正在删除',409)
            exp=c.execute('SELECT * FROM lab_experiments WHERE id=? AND batch_id=?',
                          (origin['experiment_id'],origin['batch_id'])).fetchone()
            if exp is None:raise RuleLabError('not_found','实验版本不存在',404)
            frozen=definition(batch,exp)
            frozen.setdefault('staking_policy',{})
            source=dict(batch_id=batch['id'],experiment_id=exp['id'],favorite_id=None,
                        batch_name=batch['name'],experiment_name=exp['name'],predictor_name=batch['predictor_name'])
        source.update(predictor_id=frozen['predictor_id'],metric=frozen['metric'],condition=copy.deepcopy(frozen['condition']),
                      settlement_rule_id=frozen['settlement_rule_id'],
                      settlement_rule_name=frozen['settlement_snapshot']['rule']['name'],
                      stake_amount=frozen['stake_cents']/100,risk_policy=copy.deepcopy(frozen['risk_policy']),
                      staking_policy=copy.deepcopy(frozen['staking_policy']),
                      settlement_odds=copy.deepcopy(frozen['settlement_snapshot'].get('resolved_odds') or frozen['settlement_snapshot'].get('implemented_odds') or {}))
        source['source_available']=bool(c.execute('''SELECT 1 FROM lab_experiments e JOIN lab_batches b ON b.id=e.batch_id
            WHERE b.id=? AND e.id=? AND b.user_id=? AND b.status!='deleting' ''',
            (source['batch_id'],source['experiment_id'],uid)).fetchone())
        yield source,frozen


def _url_identity(url, kind='signals'):
    if not isinstance(url,str):return None
    try:
        p=urlsplit(url)
        if p.scheme not in ('http','https') or not p.hostname or p.username or p.password or p.fragment:return None
        match=re.fullmatch(r'/api/export/predictors/([1-9][0-9]*)/'+kind+'/?',p.path)
        if not match:return None
        host=p.hostname.lower()
        origin=p.scheme+'://'+('['+host+']' if ':' in host else host)
        if p.port and p.port != (443 if p.scheme=='https' else 80):origin+=':'+str(p.port)
        return origin,int(match.group(1))
    except (ValueError,TypeError):return None


def _source_identity(source):
    if source.get('source_type')!='ai_trading_simulator_export' or source.get('status')=='archived':return None
    config=source.get('config')
    if not isinstance(config,dict) or not isinstance(config.get('fetch'),dict):return None
    fetch=config['fetch']
    identity=_url_identity(fetch.get('url',''))
    if not identity:return None
    if fetch.get('performance_url') and _url_identity(fetch['performance_url'],'performance')!=identity:return None
    return identity


def _public_source_identity(source):
    identity=_source_identity(source) if source else None
    return dict(source_id=source['id'],origin=identity[0],predictor_id=identity[1]) if identity else None


def _trusted_origin(sources):
    configured=os.environ.get('RULE_LAB_EXPORT_BASE_URL','').strip()
    if configured:
        try:
            p=urlsplit(configured)
            if p.path not in ('','/') or p.query or p.fragment:return None
            identity=_url_identity(configured.rstrip('/')+'/api/export/predictors/1/signals')
            return identity[0] if identity else None
        except ValueError:return None
    found=set()
    for source in sources:
        identity=_source_identity(source)
        if not identity:continue
        host=urlsplit(identity[0]).hostname
        try:local=host=='localhost' or ipaddress.ip_address(host).is_loopback
        except ValueError:local=False
        if local:found.add(identity[0])
    return next(iter(found)) if len(found)==1 else None


def _strategy(sub):
    return normalize_subscription_strategy_input(sub.get('strategy_v2') or sub.get('strategy') or {})


def _compatible(strategy,metric):
    staking=strategy['staking_policy'];play=strategy['play_filter']
    if staking['mode']=='win_streak_roll':
        if staking.get('structure')=='single_play':return staking.get('play_type')==metric
        return metric=='combo'  # existing two-leg structures derive both legs from a combo signal
    return play['mode']=='all' or any(key.partition(':')[0]==metric for key in play.get('selected_keys',[]))


def _reusable(strategy,frozen):
    """Keep the dispatcher family while freezing execution settings on routes."""
    funds=frozen.get('staking_policy') or {}
    if strategy['staking_policy']['mode']!=funds.get('mode','fixed') or not _compatible(strategy,frozen['metric']):
        return False
    selection=funds.get('selection') or {}
    if selection.get('mode')=='filter' and funds.get('mode')!='win_streak_roll':
        # Ordinary route overrides can select a metric, but cannot replace a
        # subscription's direction filter. Keep only an already exact filter.
        return strategy['play_filter']==dict(mode='selected',selected_keys=[frozen['metric']+':'+selection['value']])
    return True


def _lab_daily_starts(risk,staking=None):
    limits=[int(c.get('max_rounds') or 0) for c in [risk.get('day') or {}]+risk.get('additional_day_guards',[])
            if c.get('enabled') and c.get('max_rounds')]
    entry=(staking or {}).get('entry') or {}
    if entry.get('enabled') and entry.get('max_starts_per_day'):
        limits.append(int(entry['max_starts_per_day']))
    return min(limits) if limits else 0


def _staking_summary(strategy):
    staking=strategy['staking_policy'];mode=staking['mode']
    if mode=='win_streak_roll':
        if staking.get('structure')=='single_play':
            return '单玩法过关 · '+str(staking.get('play_type'))
        return '双腿过关 · 主注单双、辅注组合 · 结构'+str(staking.get('structure'))
    return {'fixed':'均注','martingale':'倍投','follow_source':'来源金额'}[mode]


def _risk(value,*,day=False):
    fields={'enabled','profit_target','loss_limit'}|({'hit_rate_gate'} if day else set())
    _object(value,fields,fields)
    if type(value['enabled']) is not bool:raise RuleLabError('invalid_input','风控启用须为开关')
    result={**value,'profit_target':_money(value['profit_target'],'止盈'),'loss_limit':_money(value['loss_limit'],'止损')}
    if day:
        gate=_object(value['hit_rate_gate'],{'enabled','threshold','min_settled_count','basis'},{'enabled','threshold','min_settled_count'})
        if type(gate['enabled']) is not bool:raise RuleLabError('invalid_input','命中率熔断须为开关')
        basis=gate.get('basis')
        if basis is not None and basis not in ('financial','prediction'):
            raise RuleLabError('invalid_input','命中率熔断统计口径无效')
        gate=dict(gate,threshold=_money(gate['threshold'],'命中率阈值'),
                  min_settled_count=_integer(gate['min_settled_count'],'最少结算数',1,1000000))
        if basis is not None:gate['basis']=basis
        if gate['threshold']>100 or gate['enabled'] and not 0<gate['threshold']<100:
            raise RuleLabError('invalid_input','命中率熔断阈值无效')
        result['hit_rate_gate']=gate
    if result['enabled'] and not(result['profit_target'] or result['loss_limit'] or result.get('hit_rate_gate',{}).get('enabled')):
        raise RuleLabError('invalid_input','启用风控须至少设置一项止盈、止损或命中率熔断')
    return result


def _default_risk(raw,day=False):
    raw=raw or {}
    result={key:raw.get(key,False if key=='enabled' else 0) for key in ('enabled','profit_target','loss_limit')}
    if day:result['hit_rate_gate']=copy.deepcopy(raw.get('hit_rate_gate') or {'enabled':False,'threshold':0,'min_settled_count':20})
    if not(result['profit_target'] or result['loss_limit'] or result.get('hit_rate_gate',{}).get('enabled')):result['enabled']=False
    return result


def _draft(source,options,raw):
    risk=source['risk_policy'];sources=options['sources']
    reusable=[s for s in options.get('subscriptions',[]) if s.get('reuse_compatible')]
    selected=reusable[0] if len(reusable)==1 else None
    default=dict(rule_name=(source['predictor_name']+' · '+source['experiment_name'])[:80],
        subscription_mode='reuse' if reusable else 'new',source_mode='existing' if sources else 'create',
        source_id=selected['source_id'] if selected else sources[0]['id'] if len(sources)==1 else None,
        subscription_id=selected['id'] if selected else None,
        subscription_name='' if reusable else (source['predictor_name']+' · '+{'big_small':'大小','odd_even':'单双','combo':'组合','kill_group':'杀组'}[source['metric']]+'实验方案')[:60],
        delivery_target_ids=[],stake_amount=source['stake_amount'],cooldown_issues=risk.get('cooldown_issues',0),
        max_starts_per_day=min(1000,_lab_daily_starts(risk,source.get('staking_policy'))),
        round_risk=_default_risk(risk.get('round')),day_risk=_default_risk(risk.get('day'),True))
    if raw is not None:
        _object(raw,DRAFT_FIELDS|DRAFT_OPTIONAL_FIELDS,DRAFT_FIELDS)
        default=copy.deepcopy(raw)
    d=default
    d['rule_name']=_text(d['rule_name'],'规则名称',80)
    if d['subscription_mode'] not in ('new','reuse','existing') or d['source_mode'] not in ('existing','create'):
        raise RuleLabError('invalid_input','方案或来源选择方式无效')
    for key in ('source_id','subscription_id'):
        if d[key] is not None:_integer(d[key],key)
    ids=d['delivery_target_ids']
    if type(ids) is not list or len(ids)>20 or any(type(i) is not int or i<1 for i in ids) or len(ids)!=len(set(ids)):
        raise RuleLabError('invalid_input','请选择最多20个不同投递目标')
    d['delivery_target_ids']=sorted(ids)
    d['cooldown_issues']=_integer(d['cooldown_issues'],'冷却期数',0,1000000)
    d['max_starts_per_day']=_integer(d['max_starts_per_day'],'每日最多开轮（0为不限）',0,1000)
    d['day_risk']=_risk(d['day_risk'],day=True)
    funds=source['staking_policy']
    if funds.get('chase') and d['subscription_mode'] != 'existing':
        d['initial_capital']=_money(d.get('initial_capital',funds['initial_capital']),'执行预算',1)
    elif 'initial_capital' in d:
        raise RuleLabError('invalid_input','执行预算仅适用于按实验配置创建的分段策略')
    if d['subscription_mode']!='existing':
        d['stake_amount']=_money(d['stake_amount'],'起注金额',.01)
        d['round_risk']=_risk(d['round_risk'])
        if d['subscription_mode']=='new':
            if d['subscription_id'] is not None:raise RuleLabError('invalid_input','新建方案不能指定已有方案')
            d['subscription_name']=_text(d['subscription_name'],'方案名称',60)
        elif d['source_mode']!='existing' or d['subscription_name']!='':
            raise RuleLabError('invalid_input','复用方案须选择已有来源，不能指定新方案名称')
        if d['source_mode']=='create' and d['source_id'] is not None:
            raise RuleLabError('invalid_input','新建来源不能同时指定已有来源')
    elif d['stake_amount'] is not None or d['round_risk'] is not None or d['subscription_name']!='' or d['source_mode']!='existing':
        raise RuleLabError('invalid_input','使用已有方案时只继承条件，请清除新建金额及单轮配置')
    return d


def _issue(items,code,field,message):
    items.append(dict(code=code,field=field,message=message))


def _new_strategy(frozen,draft,differences,blockers):
    initial_blockers=len(blockers)
    metric=frozen['metric'];funds=frozen.get('staking_policy') or {};mode=funds.get('mode','fixed')
    chase=funds.get('chase')
    selection=funds.get('selection') or {'mode':'follow'}
    amount=draft['stake_amount']
    if mode=='fixed':staking={'mode':'fixed','fixed_amount':amount}
    elif mode=='martingale':
        staking={key:funds[key] for key in ('mode','multiplier','max_steps','refund_action')}
        staking.update(base_stake=amount,cap_action=funds['cap_action'])
        if chase:
            staking['cap_action']='reset'
        elif staking['cap_action']=='stop_round':
            _issue(blockers,'unsupported_mapping','staking_policy.cap_action','实盘倍投不支持末层亏损后结束本轮；可选择已有方案仅采用条件')
    elif mode=='win_streak_roll':
        staking=dict(mode=mode,structure='single_play',play_type=metric,selection_mode='follow',base_amount=amount,
                     target_streak=funds['target_streak'],roll_mode=funds['roll_mode'],
                     on_target=funds.get('on_target','wait_condition'),
                     on_bust=funds.get('on_bust','wait_condition'))
        if selection.get('mode') in ('fixed','filter'):
            staking.update(selection_mode=selection['mode'],fixed_value=selection['value'])
        if funds.get('cycle_funding',{}).get('mode')=='equity_percent':
            _issue(blockers,'unsupported_mapping','staking_policy.cycle_funding','按账户权益比例拨款无法对应固定实盘起注；可选择已有方案仅采用条件')
        if funds.get('day_transition','carry')!='carry':
            _issue(blockers,'unsupported_mapping','staking_policy.day_transition','当前实盘不支持实验重置跨日余额，不能按完整资金策略创建')
    else:
        _issue(blockers,'unsupported_mapping','staking_policy','此资金策略尚不能新建实盘方案，请选择已有方案仅采用条件')
        return None
    if metric=='kill_group' and mode!='win_streak_roll' and selection['mode']=='fixed':
        _issue(blockers,'unsupported_mapping','staking_policy.selection','普通杀组方案不支持把来源方向改为固定排除方向；可选择已有方案仅采用条件')
    if funds and staking:
        entry=funds.get('entry') or {}
        if entry.get('enabled') and entry.get('receive_delay_seconds',0)>0:
            _issue(blockers,'unsupported_mapping','staking_policy.entry.receive_delay_seconds','实盘自动规则尚不支持实验的开轮接收延迟')
        if chase and entry.get('enabled'):
            _issue(blockers,'unsupported_mapping','staking_policy.entry','分段规则当前使用条件开段，暂不能完整采用带时段的分段实验')
        staking['execution_limits']=dict(version=1,initial_capital=draft.get('initial_capital',funds['initial_capital']),
                                           max_stake=funds['max_stake'],day_transition='carry')
        if chase:
            units=3 if metric=='kill_group' else 1
            budget=staking['execution_limits']['initial_capital']
            if not float(amount).is_integer():
                _issue(blockers,'unsupported_mapping','stake_amount','分段策略的起注须为整数元')
            if budget < amount*units or amount > funds['max_stake']:
                _issue(blockers,'unsupported_mapping','initial_capital','执行预算和单注上限须能覆盖首层')
            if budget != funds['initial_capital']:
                _issue(differences,'edited_capital','initial_capital',
                       '原实验本金 %g 元，本路由执行预算 %g 元。资金不足时的停投时点应以新预算回放核对。'
                       % (funds['initial_capital'],budget))
    risk=frozen['risk_policy']
    if chase and contract_version(risk)!=2:
        _issue(blockers,'unsupported_mapping','risk_policy.execution_contract_version','分段规则需要按当前执行口径回测后创建')
    for key in ('round','day'):
        if risk.get(key,{}).get('enabled') and risk[key].get('max_bets'):
            _issue(blockers,'unsupported_mapping',key+'.max_bets','当前实盘不支持实验的'+('单轮' if key=='round' else '每日')+'最多下注次数，不能按实验配置创建；可明确选择仅采用条件')
    if any(g.get('enabled') for g in risk.get('additional_day_guards',[])):
        _issue(blockers,'unsupported_mapping','risk_policy.additional_day_guards','附加实验日保护尚不能完整映射，不能按实验配置创建；可明确选择仅采用条件')
    snapshot=frozen['settlement_snapshot'];current=get_settlement_rule(frozen['settlement_rule_id'])
    if not current:
        _issue(blockers,'unsupported_mapping','settlement_policy','冻结赔率规则已不在当前实盘目录，可选择已有方案仅采用条件')
    else:
        old=copy.deepcopy(snapshot['rule']);new=copy.deepcopy(current)
        for item in (old,new):
            for key in ('name','description','implemented_odds'):item.pop(key,None)
        # Catalog tuples/integer map keys become lists/string keys in a frozen
        # JSON snapshot. Compare their persisted semantics, not Python types.
        if json.loads(json.dumps(old,ensure_ascii=False))!=json.loads(json.dumps(new,ensure_ascii=False)):
            _issue(blockers,'unsupported_mapping','settlement_policy','冻结结算规则的退本或结算定义与当前目录不同，不能自动替换')
    odds=copy.deepcopy(snapshot.get('resolved_odds') or snapshot.get('implemented_odds') or {})
    keys=[metric+':'+value for value in VALUES[metric]]
    if selection['mode']=='filter':keys=[metric+':'+selection['value']]
    strategy=dict(play_filter=dict(mode='selected',selected_keys=keys),
                  staking_policy=staking,settlement_policy=dict(rule_source='subscription_fixed',
                  settlement_rule_id=frozen['settlement_rule_id'],fallback_profit_ratio=1,odds_overrides=odds),
                  risk_control=draft['round_risk'],dispatch=dict(delivery_target_ids=draft['delivery_target_ids']))
    if len(blockers)>initial_blockers:return None
    try:
        strategy=normalize_subscription_strategy_input(strategy)
        if chase:
            strategy['staking_policy']['chase']=copy.deepcopy(chase)
        return strategy
    except ValueError as exc:
        _issue(blockers,'unsupported_mapping','subscription',str(exc))
        return None


def _clean_rule(rule):
    result={key:copy.deepcopy(rule.get(key)) for key in RULE_FIELDS}
    for route in result.get('routes') or []:
        for key in ('id','rule_id','user_id','created_at','updated_at','daily_stat'):route.pop(key,None)
    return result


def _build(service,repo,uid,origin,source,frozen,raw_draft,*,current_execution_contract=False):
    from pc28touzhu.services.auto_trigger_service import normalize_rule_payload
    from pc28touzhu.domain.rule_lab_templates import normalize_condition
    available=service.source.get_predictor(frozen['predictor_id'])
    if not available:raise RuleLabError('source_unavailable','预测来源已停用或不再公开分享逐期数据',503)
    if available.get('history_only'):
        raise RuleLabError('invalid_input','此实验使用历史信号快照；创建实盘规则前须另行核对当前共识来源及配置')
    sources=repo.list_rule_lab_available_sources(uid)
    trusted=_trusted_origin(sources)
    matching=[s for s in sources if trusted and _source_identity(s)==(trusted,frozen['predictor_id'])]
    sources_by_id={s['id']:s for s in matching}
    subscriptions=[];strategies={};selected_sub=None
    for sub in repo.list_subscriptions(uid):
        if sub['user_id']!=uid or sub.get('status')=='archived' or sub['source_id'] not in sources_by_id:continue
        try:strategy=_strategy(sub)
        except ValueError:continue
        strategies[sub['id']]=strategy
        display_name=sub.get('name') or sources_by_id[sub['source_id']]['name']+' · '+_staking_summary(strategy)
        subscriptions.append((sub,dict(id=sub['id'],name=display_name,source_id=sub['source_id'],status=sub['status'],
            staking_mode=strategy['staking_policy']['mode'],metric_compatible=_compatible(strategy,frozen['metric']),
            reuse_compatible=_reusable(strategy,frozen),
            summary=_staking_summary(strategy),condition_only=True)))
    targets={t['id']:t for t in repo.list_delivery_targets(uid)
             if t['user_id']==uid and t.get('status')=='active' and t.get('dispatch_mode')!='direct_only'}
    options=dict(sources=[dict(id=s['id'],name=s['name'],status=s['status']) for s in matching],
                 subscriptions=[item for _,item in subscriptions],
                 delivery_targets=[dict(id=t['id'],name=t.get('target_name') or '投递目标'+str(t['id'])) for t in targets.values()],
                 source_creation=dict(available=bool(trusted),reason='' if trusted else '尚无唯一可信的预测来源接入，请先在来源接入中心配置'))
    draft=_draft(source,options,raw_draft);differences=[];blockers=[]
    if not draft['delivery_target_ids']:_issue(blockers,'target_required','delivery_target_ids','请至少选择一个投递目标')
    chosen_targets=[]
    for tid in draft['delivery_target_ids']:
        target=targets.get(tid)
        if not target:
            _issue(blockers,'target_unavailable','delivery_target_ids','投递目标不存在、不可自动投递或不属于当前账号');continue
        if target.get('template_id'):
            template=repo.get_message_template(target['template_id'])
            if not template or template['user_id']!=uid or template.get('status')!='active' or template.get('lottery_type')!='pc28' or template.get('bet_type') not in ('*',frozen['metric']):
                _issue(blockers,'template_unavailable','delivery_target_ids','投递目标的默认模板不可用于此玩法')
        chosen_targets.append(target)
    if draft['subscription_mode'] in ('reuse','existing'):
        selected_sub=next((s for s,_ in subscriptions if s['id']==draft['subscription_id']),None)
        if not selected_sub or selected_sub['source_id']!=draft['source_id']:
            _issue(blockers,'subscription_unavailable','subscription_id','请选择属于当前账号的同源跟单方案')
            strategy=None
        else:
            base_strategy=strategies[selected_sub['id']]
            strategy=base_strategy
            if not _compatible(base_strategy,frozen['metric']):
                _issue(blockers,'metric_incompatible','subscription_id','该跟单方案的实际投注玩法与实验不兼容')
        if draft['subscription_mode']=='reuse':
            if selected_sub and not _reusable(strategies[selected_sub['id']],frozen):
                _issue(blockers,'strategy_incompatible','subscription_id','请选择同源、同玩法且资金策略类型一致的可复用方案')
            strategy=_new_strategy(frozen,draft,differences,blockers)
        else:
            _issue(differences,'condition_only','subscription','仅采用实验条件；下注金额、赔率、资金策略和单轮风控使用所选跟单方案，日风控使用下方独立设置')
            if strategy:
                if strategy['staking_policy']['mode']=='win_streak_roll':
                    _issue(differences,'existing_roll_structure','staking_policy.structure',
                           '实际执行：'+_staking_summary(strategy)+'；与实验回测的投注结构和资金路径分别看待')
                for key,label in (('staking_policy','资金策略和金额'),('settlement_policy','结算赔率'),('risk_control','单轮风控')):
                    _issue(differences,'existing_'+key,key,'采用已有方案的'+label+'，具体配置见实盘预览')
    else:
        if draft['source_mode']=='existing' and draft['source_id'] not in sources_by_id:
            _issue(blockers,'source_unavailable','source_id','请选择同一预测器的可信来源')
        if draft['source_mode']=='create' and not trusted:
            _issue(blockers,'source_unavailable','source_id',options['source_creation']['reason'])
        if draft['source_mode']=='create' and matching:
            _issue(differences,'duplicate_source','source_mode','已有同源接入；本次将另建一条未启用的来源')
        strategy=_new_strategy(frozen,draft,differences,blockers)
    if draft['source_mode']=='existing' and draft['source_id'] in sources_by_id and sources_by_id[draft['source_id']]['status']!='active':
        _issue(differences,'source_inactive','source_id','所选预测来源尚未启用，执行前需在来源接入中心启用')
    risk=frozen['risk_policy'];funds=frozen.get('staking_policy') or {};entry=funds.get('entry') or {}
    source_version=contract_version(risk)
    target_version=2 if source_version==2 or current_execution_contract else 1
    source['execution_contract_version']=source_version
    if source_version==1:
        if current_execution_contract and draft['subscription_mode']!='existing':
            _issue(blockers,'execution_contract_mismatch','risk_policy.execution_contract_version',
                '旧实验使用旧版执行口径，不能按当前口径完整转换并沿用旧成绩；请修改并新建当前口径实验，重跑后转换')
        elif current_execution_contract:
            _issue(differences,'execution_contract_condition_only','risk_policy.execution_contract_version',
                '仅采用旧实验的触发条件；新规则按开奖日记账、决策日准入，不继承旧实验的完整执行效果')
        else:
            _issue(differences,'legacy_execution_contract','risk_policy.execution_contract_version',
                '保留旧版执行口径；旧实验调度与实跑跨日行为仍可能不同，不能视为当前口径的一致性验证')
    lab_max=_lab_daily_starts(risk,funds)
    if lab_max!=draft['max_starts_per_day']:
        _issue(differences,'daily_starts','max_starts_per_day','实验每日开轮'+('不限' if not lab_max else '最多'+str(lab_max))+'；当前设置'+('不限' if not draft['max_starts_per_day'] else '每日最多'+str(draft['max_starts_per_day'])+'次'))
    if strategy and strategy['staking_policy']['mode']!='win_streak_roll' and draft['max_starts_per_day']:
        _issue(blockers,'unsupported_mapping','max_starts_per_day','普通均注、倍投尚不支持每日启动次数上限；填0表示不限，日止盈止损及熔断仍生效')
    if risk.get('mode')=='legacy':
        _issue(differences,'round_entry','risk_policy.mode','原实验逐期判断条件，自动规则在开轮时判断，轮内按方案继续')
    if draft['cooldown_issues']!=risk.get('cooldown_issues',0):
        _issue(differences,'edited_cooldown','cooldown_issues','实盘冷却已调整为'+str(draft['cooldown_issues'])+'期')
    if draft['subscription_mode']!='existing':
        if draft['stake_amount']!=source['stake_amount']:
            _issue(differences,'edited_stake','stake_amount','原实验起注'+str(source['stake_amount'])+'元；实盘起注'+str(draft['stake_amount'])+'元')
        if draft['round_risk']!=_default_risk(risk.get('round')):
            _issue(differences,'edited_risk','round_risk','实盘单轮风控已按当前表单调整')
    expected_day_risk=_default_risk(risk.get('day'),True)
    if draft['subscription_mode']!='existing':
        expected_day_risk['hit_rate_gate']['basis']='financial'
        draft['day_risk']['hit_rate_gate']['basis']='financial'
    if draft['day_risk']!=expected_day_risk:
        _issue(differences,'edited_risk','day_risk','实盘每日风控已按当前表单调整')
    if len(draft['delivery_target_ids'])>1:
        _issue(differences,'multiple_targets','delivery_target_ids','多个投递目标分别下注；每个路由各自拥有一份执行预算，资金暴露会随目标数增加；本规则日风控合计所有目标的实盘结算，与实验单份下注的日统计不同')
    rule_day_risk={**draft['day_risk'],**(dict(execution_contract_version=2,stat_date_basis='draw',
        admission_date_basis='decision') if target_version==2 else dict(stat_date_basis='settlement'))}
    condition=normalize_condition(frozen['metric'],frozen['condition'])
    mapped_condition={key:condition[key] for key in ('type','metric')}
    if condition['type']!='always':mapped_condition.update(operator=condition['operator'],threshold=condition['threshold'])
    if condition['type']=='hit_rate':mapped_condition.update(window_size=condition['window_size'],min_sample_count=condition['window_size'])
    if condition['type'] in ('draw_streak','draw_absence'):mapped_condition['bet_value']=condition['bet_value']
    cycles=dict(mode='rule',max_starts_per_day=draft['max_starts_per_day'],
                max_starts_per_window=int(entry.get('max_starts_per_window',1)) if entry.get('enabled') else 1,
                on_target='wait_condition',on_bust='wait_condition')
    if draft['subscription_mode']!='existing' and frozen.get('staking_policy',{}).get('mode')=='win_streak_roll':
        cycles.update({key:frozen['staking_policy'][key] for key in ('on_target','on_bust')})
    routes=[dict(delivery_target_id=tid,name='实验关联',subscription_risk_mode='inherit_subscription',
                 route_risk_mode='inherit_rule',staking_mode='inherit',settlement_mode='inherit',
                 play_filter_mode='keep',play_filter={}) for tid in draft['delivery_target_ids']]
    if strategy and (draft['subscription_mode']=='reuse' or strategy['staking_policy'].get('chase')):
        selection=(frozen.get('staking_policy') or {}).get('selection') or {}
        keep_filter=selection.get('mode')=='filter' and strategy['staking_policy']['mode']!='win_streak_roll'
        for route in routes:
            route.update(staking_mode='override',staking_policy=copy.deepcopy(strategy['staking_policy']),
                         settlement_mode='override',settlement_policy=copy.deepcopy(strategy['settlement_policy']),
                         subscription_risk_mode='override',subscription_risk_control=copy.deepcopy(draft['round_risk']),
                         play_filter_mode='keep' if keep_filter else 'fixed_metric',
                         play_filter={} if keep_filter else dict(fixed_metric=frozen['metric']))
    schedule={}
    trigger_mode='condition'
    if draft['subscription_mode']!='existing' and entry.get('enabled'):
        trigger_mode='condition_schedule'
        weekdays=('Mon','Tue','Wed','Thu','Fri','Sat','Sun')
        schedule=dict(timezone='Asia/Shanghai',weekdays=[weekdays[day-1] for day in entry['weekdays']],
            windows=[dict(id='lab-'+str(index),start=window['start'],end=window['end'])
                     for index,window in enumerate(entry['windows'],1)],
            signal_max_age_seconds=entry['signal_max_age_seconds'],
            allow_pre_window_signal=entry['allow_pre_window_signal'])
    rule=normalize_rule_payload(dict(name=draft['rule_name'],scope_mode='selected_subscriptions',
          subscription_ids=[selected_sub['id'] if selected_sub else 1],conditions=[mapped_condition],guard_groups=[],
          action=dict(play_filter_action='fixed_metric',fixed_metric=frozen['metric'],dispatch_latest_signal=True),
          trigger_mode=trigger_mode,schedule=schedule,cooldown_issues=draft['cooldown_issues'],daily_risk_control=rule_day_risk,
          cycle_policy=cycles,routes=routes))
    safe_rule=_clean_rule(rule)
    chosen=sources_by_id.get(draft['source_id'])
    binding=dict(version=VERSION,origin=origin,definition=frozen,draft=draft,trusted_origin=trusted,
                 current_execution_contract=current_execution_contract,
                 source=_hash(chosen) if chosen else None,
                 subscription=dict(id=selected_sub['id'],source_id=selected_sub['source_id'],strategy=strategy,
                                   base_strategy=strategies[selected_sub['id']],status=selected_sub['status']) if selected_sub else None,
                 targets=[_hash({key:value for key,value in t.items() if key not in ('updated_at','last_tested_at','last_test_status','last_test_error_code','last_test_message')}) for t in chosen_targets])
    if draft['source_mode']=='create':binding['existing_source_ids']=[s['id'] for s in matching]
    # Source synchronization timestamps do not alter the selected connection definition.
    if chosen:binding['source']=_hash({key:chosen.get(key) for key in ('id','owner_user_id','source_type','status','visibility','config')})
    settlement=None
    if strategy and strategy['settlement_policy']['rule_source']=='subscription_fixed':
        from pc28touzhu.domain.settlement_rules import build_settlement_snapshot
        policy=strategy['settlement_policy']
        settlement=build_settlement_snapshot(rule_source='subscription_fixed',settlement_rule_id=policy['settlement_rule_id'],
            fallback_profit_ratio=policy['fallback_profit_ratio'],odds_overrides=policy.get('odds_overrides'),resolved_from='rule_lab_link_preview')
    public=dict(origin=origin,source=source,draft=draft,options=options,current_execution_contract=current_execution_contract,
                mapped=dict(rule=safe_rule,subscription=strategy,settlement_snapshot=settlement),
                differences=differences,blockers=blockers,can_create=not blockers,preview_revision=_hash(binding))
    return public,dict(source=chosen,subscription=selected_sub,strategy=strategy,rule=rule,trusted_origin=trusted)


def preview(service,uid,payload):
    _object(payload,{'origin','draft','current_execution_contract'},{'origin'});origin=_origin(payload['origin'])
    current=payload.get('current_execution_contract',False)
    if type(current) is not bool:raise RuleLabError('invalid_input','当前执行口径须为开关')
    if service.platform_repository is None:raise RuleLabError('service_unavailable','实盘配置暂不可用',503)
    with _definition(service,uid,origin) as (source,frozen):
        public,_=_build(service,service.platform_repository,uid,origin,source,frozen,payload.get('draft'),current_execution_contract=current)
    related=links(service,uid,{'origin':origin})
    return dict(public,links=related['items'],links_next_cursor=related['next_cursor'])


def _retry(repo,uid,row,request_hash):
    if row['request_hash']!=request_hash:raise RuleLabError('request_conflict','相同请求编号对应不同内容，请重新预览',409)
    result=json.loads(row['receipt_json']);rule=repo.get_auto_trigger_rule(row['rule_id'])
    result.update(created=False,status=rule['status'] if rule else 'deleted',rule_deleted=rule is None,
                  rule_url='/auto-triggers?rule_id='+str(row['rule_id']) if rule else None)
    result['origin']=_present_origin(repo,row,current_rule=rule)
    return result


def create(service,uid,payload):
    fields={'origin','draft','preview_revision','request_id','acknowledge_differences'}
    _object(payload,fields|{'current_execution_contract'},fields);origin=_origin(payload['origin'])
    current=payload.get('current_execution_contract',False)
    if type(current) is not bool:raise RuleLabError('invalid_input','当前执行口径须为开关')
    request_id=_text(payload['request_id'],'请求编号',128)
    if not re.fullmatch(r'[A-Za-z0-9_.:-]+',request_id):raise RuleLabError('invalid_input','请求编号格式无效')
    _object(payload['draft'],DRAFT_FIELDS|DRAFT_OPTIONAL_FIELDS,DRAFT_FIELDS)
    if type(payload['acknowledge_differences']) is not bool or not isinstance(payload['preview_revision'],str) or not re.fullmatch('[a-f0-9]{64}',payload['preview_revision']):
        raise RuleLabError('invalid_input','请先预览并确认实际配置')
    try:request_hash=_hash(payload)
    except (ValueError,TypeError):raise RuleLabError('invalid_input','请求须为有效JSON')
    repo=service.platform_repository
    if repo is None:raise RuleLabError('service_unavailable','实盘配置暂不可用',503)
    prior=repo.get_auto_trigger_lab_receipt(uid,request_id)
    if prior:return _retry(repo,uid,prior,request_hash)
    with _definition(service,uid,origin) as (source,frozen):
        with repo.transaction() as unit:
            prior=unit.get_auto_trigger_lab_receipt(uid,request_id)
            if prior:return _retry(unit,uid,prior,request_hash)
            p,internal=_build(service,unit,uid,origin,source,frozen,payload['draft'],current_execution_contract=current)
            if p['preview_revision']!=payload['preview_revision']:
                raise RuleLabError('stale_preview','实验定义或执行配置已变化，请重新预览',409)
            if p['blockers']:raise RuleLabError('unsupported_mapping',p['blockers'][0]['message'],409)
            if p['differences'] and not payload['acknowledge_differences']:
                raise RuleLabError('differences_not_acknowledged','请确认预览中列出的配置差异',409)
            draft=p['draft'];connection=internal['source'];sub=internal['subscription']
            created_source=draft['source_mode']=='create';created_sub=draft['subscription_mode']=='new'
            if created_source:
                connection=unit.create_source_record(owner_user_id=uid,source_type='ai_trading_simulator_export',
                    name=source['predictor_name'],visibility='private',status='inactive',config=dict(fetch=dict(
                        url=internal['trusted_origin']+'/api/export/predictors/'+str(source['predictor_id'])+'/signals?view=latest',
                        headers={'Accept':'application/json'},timeout=10)))
            if created_sub:
                from pc28touzhu.services.platform_service import create_subscription
                sub=create_subscription(unit,dict(user_id=uid,source_id=connection['id'],name=draft['subscription_name'],
                    strategy_v2=internal['strategy'],require_delivery_targets=True))['item']
            rule_values=internal['rule'];rule_values['subscription_ids']=[sub['id']]
            rule=unit.create_auto_trigger_rule_record(user_id=uid,**rule_values)
            stamp=datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00','Z')
            snapshot=dict(schema_version=VERSION,origin=origin,source=source,experiment=frozen,rule=_clean_rule(rule),
                subscription=_strategy(sub),subscription_id=sub['id'],subscription_name=sub.get('name') or source['predictor_name']+' · '+_staking_summary(_strategy(sub)),
                execution_subscription=copy.deepcopy(internal['strategy']),
                creation_settlement_snapshot=copy.deepcopy(p['mapped']['settlement_snapshot']),
                adoption_mode='experiment_settings' if created_sub else 'reuse_experiment_settings' if draft['subscription_mode']=='reuse' else 'condition_only',differences=p['differences'],
                source_identity=_public_source_identity(connection))
            result=dict(created=True,rule_id=rule['id'],subscription_id=sub['id'],source_id=connection['id'],
                        created_subscription=created_sub,created_source=created_source,status='inactive',rule_deleted=False,
                        rule_url='/auto-triggers?rule_id='+str(rule['id']))
            row=dict(rule_id=rule['id'],user_id=uid,source_batch_id=source['batch_id'],source_experiment_id=source['experiment_id'],
                     source_favorite_id=source['favorite_id'],snapshot_json=json.dumps(snapshot),created_at=stamp)
            result['origin']=_present_origin(unit,row,current_rule=rule,source_available=source['source_available'])
            unit.save_auto_trigger_lab_origin(rule_id=rule['id'],user_id=uid,request_id=request_id,request_hash=request_hash,
                source_batch_id=source['batch_id'],source_experiment_id=source['experiment_id'],source_favorite_id=source['favorite_id'],
                snapshot=snapshot,receipt=result,created_at=stamp)
            return result


def _present_origin(repo,row,*,current_rule=None,subscriptions=None,sources=None,source_available=None,detail=False):
    saved=json.loads(row['snapshot_json']);source=saved['source']
    rule=current_rule if current_rule is not None else repo.get_auto_trigger_rule(row['rule_id'])
    sub=(subscriptions.get(saved['subscription_id']) if subscriptions is not None else repo.get_subscription(saved['subscription_id']))
    if sub and sub['user_id']!=row['user_id']:sub=None
    differences=[];condition_changed=False;execution_changed=False
    if rule:
        current=_clean_rule(rule);before=saved['rule']
        for key in RULE_FIELDS:
            if key=='name':continue
            if current.get(key)!=before.get(key):
                differences.append(dict(field='rule.'+key,before=before.get(key),after=current.get(key)))
                if key in CONDITION_FIELDS:condition_changed=True
                else:execution_changed=True
    else:execution_changed=True
    if sub:
        current_strategy=_strategy(sub)
        for key in set(saved['subscription'])|set(current_strategy):
            if saved['adoption_mode']=='reuse_experiment_settings':
                # Changes to shared defaults cannot alter explicit route values.
                # Keep tracking dispatch timing, inherited direction filters and
                # the dispatcher family (ordinary versus roll).
                routes=(rule or saved['rule']).get('routes') or []
                overridden={'risk_control':'subscription_risk_mode','settlement_policy':'settlement_mode','staking_policy':'staking_mode'}
                if routes and key in overridden and all(r.get(overridden[key])=='override' for r in routes):
                    if key!='staking_policy' or saved['subscription'][key]['mode']==current_strategy[key]['mode']:
                        continue
                if routes and key=='play_filter' and all(r.get('play_filter_mode')=='fixed_metric' for r in routes):
                    continue
            if saved['subscription'].get(key)!=current_strategy.get(key):
                differences.append(dict(field='subscription.'+key,before=saved['subscription'].get(key),after=current_strategy.get(key)))
                execution_changed=True
        if sub['source_id']!=saved['source_identity']['source_id']:
            differences.append(dict(field='subscription.source_id',before=saved['source_identity']['source_id'],after=sub['source_id']));execution_changed=True
        if sub.get('status')=='archived':execution_changed=True
    else:
        execution_changed=True
        differences.append(dict(field='subscription',before=saved['subscription_name'],after=None))
    source_id=sub['source_id'] if sub else saved['source_identity']['source_id']
    connection=sources.get(source_id) if sources is not None else repo.get_source(source_id)
    if connection and connection.get('owner_user_id')!=row['user_id'] and connection.get('visibility')!='public':connection=None
    identity=_public_source_identity(connection)
    if identity!=saved['source_identity']:
        execution_changed=True
        differences.append(dict(field='source.identity',before=saved['source_identity'],after=identity))
    result=dict(rule_id=row['rule_id'],rule_name=rule['name'] if rule else saved['rule']['name'],rule_status=rule['status'] if rule else 'deleted',
        subscription_id=saved['subscription_id'],subscription_name=(sub.get('name') if sub else None) or saved['subscription_name'],
        source_batch_id=row['source_batch_id'],source_experiment_id=row['source_experiment_id'],source_favorite_id=row['source_favorite_id'],
        source_name=source['batch_name'],experiment_name=source['experiment_name'],created_at=row['created_at'],
        adoption_mode=saved['adoption_mode'],condition_changed=condition_changed,execution_changed=execution_changed,
        source_available=source_available,differences=differences,original_condition=source['condition'],
        experiment_url=('/rule-lab?batch_id=%s&experiment_id=%s'%(row['source_batch_id'],row['source_experiment_id'])) if source_available is not False else None,
        rule_url='/auto-triggers?rule_id='+str(row['rule_id']) if rule else None)
    if detail:result['snapshot']=saved
    return result


def links(service,uid,payload):
    _object(payload,{'origin','limit','before_rule_id'},{'origin'});origin=_origin(payload['origin'])
    limit=_integer(payload.get('limit',20),'每页条数',1,50)
    before=payload.get('before_rule_id')
    if before is not None:_integer(before,'分页游标')
    with _definition(service,uid,origin):pass
    query={'favorite_id':origin['favorite_id']} if origin['kind']=='favorite' else {'experiment_id':origin['experiment_id']}
    rows=service.platform_repository.list_auto_trigger_lab_origins(uid,**query,before_rule_id=before,limit=limit+1)
    subscriptions={s['id']:s for s in service.platform_repository.list_subscriptions(uid)} if rows else {}
    sources={s['id']:s for s in service.platform_repository.list_rule_lab_available_sources(uid)} if rows else {}
    return dict(items=[_present_origin(service.platform_repository,r,subscriptions=subscriptions,sources=sources) for r in rows[:limit]],
                next_cursor=rows[limit-1]['rule_id'] if len(rows)>limit else None)


def attach_origins(repo,uid,rules):
    if not hasattr(repo,'list_auto_trigger_lab_origins'):
        return rules
    rows={r['rule_id']:r for r in repo.get_auto_trigger_lab_origins_for_rules(uid,[rule['id'] for rule in rules])}
    subs={s['id']:s for s in repo.list_subscriptions(uid)} if rows else {}
    sources={s['id']:s for s in repo.list_rule_lab_available_sources(uid)} if rows else {}
    return [dict(rule,lab_origin=_present_origin(repo,rows[rule['id']],current_rule=rule,subscriptions=subs,sources=sources)
                 if rule['id'] in rows else None) for rule in rules]


def rule_origin(repo,uid,rule_id,*,store=None):
    _integer(rule_id,'规则编号');rule=repo.get_auto_trigger_rule(rule_id)
    if not rule or rule['user_id']!=uid:raise RuleLabError('not_found','规则不存在',404)
    row=repo.get_auto_trigger_lab_origin(uid,rule_id)
    if not row:return {'origin':None}
    if store is None:
        from pc28touzhu.services.rule_lab_store import RuleLabStore
        store=RuleLabStore()  # Constructor only; never initialize or migrate on a GET.
    available=None
    try:
        with _lab_connection(store) as c:
            available=bool(c.execute('''SELECT 1 FROM lab_experiments e JOIN lab_batches b ON b.id=e.batch_id
                WHERE b.user_id=? AND b.id=? AND e.id=? AND b.status!='deleting' ''',
                (uid,row['source_batch_id'],row['source_experiment_id'])).fetchone())
    except (sqlite3.Error,OSError):pass
    return dict(origin=_present_origin(repo,row,current_rule=rule,source_available=available,detail=True))
