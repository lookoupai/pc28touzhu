"""Bounded hypothetical paths use the same money and risk rules as replay."""
from __future__ import annotations
import copy
from pc28touzhu.domain.rule_lab import VALUES,settle_bet
from pc28touzhu.domain.rule_lab_risk import empty_risk_runtime,empty_risk_day,settle_risk,close_risk_round
from pc28touzhu.domain.rule_lab_staking import (
    initial_staking_runtime,plan_stake,admit_staking,settle_stake,close_staking_round,
    cycle_allocation,_planned_cents,MAX_SAFE_CENTS,stake_units,maximum_total_stake,
)

NORMAL_COMBO_DRAWS = {'大单': [2, 6, 9], '大双': [3, 6, 9], '小单': [1, 4, 6], '小双': [1, 3, 6]}

STOP_LABELS={'round_profit_target':'单轮止盈','round_loss_limit':'单轮止损','round_max_bets':'单轮下注次数上限',
    'day_profit_target':'当日止盈','day_loss_limit':'当日止损','day_max_bets':'当日下注次数上限',
    'day_max_rounds':'当日开轮次数上限','daily_hit_rate_low':'当日实赔命中率熔断',
    'stake_limit':'单注超限','insufficient_base':'本金不足以起注','insufficient_next_stake':'余额不足以支付下一注',
    'insufficient_allocation':'按余额比例拨款不足1元'}

def _winning_triplet(snapshot,metric,value,winning_combo=None):
    if metric == 'kill_group':
        balls = NORMAL_COMBO_DRAWS[winning_combo]
        if settle_bet(snapshot, metric, value, 30000, balls)['result_type'] != 'hit':
            raise ValueError('该组合正常赔付仍不能覆盖整组投入')
        return balls
    for a in range(10):
        for b in range(10):
            for c in range(10):
                balls=[a,b,c]
                if settle_bet(snapshot,metric,value,10000,balls)['result_type']=='hit':return balls
    raise ValueError('冻结赔率中没有该方向的正常实赔结果')

def _path(policy,risk,base,snapshot,metric,value,outcome_kind,limit,winning_combo=None):
    funds=initial_staking_runtime(policy);risk_state=empty_risk_runtime();day=empty_risk_day('2000-01-01')
    rows=[];reason='';balls=_winning_triplet(snapshot,metric,value,winning_combo) if outcome_kind=='hit' else NORMAL_COMBO_DRAWS[value] if metric=='kill_group' else None
    for index in range(limit):
        issue=str(1000+index);at='2000-01-01T04:00:00Z'
        planned=plan_stake(policy,funds,base_stake_cents=base,issue_no=issue,feature_issue_no=str(int(issue)-1),stat_date=day['stat_date'],starting=risk_state.get('active_round') is None)
        decision=dict(issue_no=issue,decided_at=at,feature_issue_no=str(int(issue)-1),condition_matched=True,stake_cents=planned['stake_cents'])
        admitted=admit_staking(policy,funds,risk,risk_state,day,decision,base_stake_cents=base,pending_count=0)
        if not admitted['allowed']:reason=admitted['reason'];break
        amount=planned['stake_cents']
        economic=settle_bet(snapshot,metric,value,amount,balls) if balls else dict(result_type='miss',net_cents=-amount,direction_hit=False)
        out=dict(economic,status='settled',issue_no=issue,settled_at=at)
        settled=settle_stake(policy,admitted['runtime'],admitted['context'],out)
        risk_result=settle_risk(risk,admitted['risk_runtime'],admitted['day'],out)
        funds=settled['runtime'];risk_state=risk_result['runtime'];day=risk_result['day'];closed=risk_result['closed_round']
        if not closed and settled['strategy_close_reason']:
            closure=close_risk_round(risk_state,reason=settled['strategy_close_reason'],at=at,issue_no=issue)
            risk_state=closure['runtime'];closed=closure['closed_round']
        reason=closed['stop_reason'] if closed else ''
        if closed:
            funds=close_staking_round(policy,funds,round_summary=closed,reason=reason,issue_no=issue,stat_date=day['stat_date'],action=settled['after_close_action'])
        rows.append(dict(level=index+1,stake_cents=amount,payout_cents=amount+out['net_cents'],net_cents=out['net_cents'],
            cumulative_net_cents=funds['balance_cents']-round(policy['initial_capital']*100),balance_cents=funds['balance_cents'],stop_reason=reason))
        if metric == 'kill_group':
            rows[-1]['legs'] = out['group_settlement']['legs']
        if closed:break
    result = dict(direction=value,scenario='consecutive_paid_wins' if outcome_kind=='hit' else 'consecutive_losses',
        rows=rows,reached=len(rows),net_cents=funds['balance_cents']-round(policy['initial_capital']*100),stop_reason=reason)
    if metric == 'kill_group':
        result.update(direction='杀'+value+(' · 开'+winning_combo if winning_combo else ''),
                      excluded_combo=value, winning_combo=winning_combo)
    return result

def staking_diagnostics(policy,*,risk_policy,base_stake_cents,metric,snapshot):
    if not policy:return None
    risk=copy.deepcopy(risk_policy);capital=round(policy['initial_capital']*100);base=base_stake_cents
    result=dict(version=1,assumptions=['accepted_signals','frozen_odds','no_top_up','settle_before_next_bet'],
        explanation='下列为连续亏损或正常实赔的假设路径，不是收益预测；实际退本、条件和日风控会改变路径。',
        initial_capital_cents=capital,base_stake_cents=base,paths=[],warnings=[],requested_stakes_cents=[],sequence_loss_cents=None,
        precision='每笔沿冻结赔率取两位小数；过关注额向下取整到元',mode=policy['mode'])
    warnings=result['warnings'];mode=policy['mode'];values=VALUES[metric] if metric in ('combo','kill_group') else VALUES[metric][:1]
    group=metric=='kill_group';units=stake_units(policy);maximum=maximum_total_stake(policy)
    if 'entry' in policy:
        policy=copy.deepcopy(policy);policy['entry']={'enabled':False}
    if group:
        # These are money paths conditional on valid entry, not a replay of a
        # fabricated calendar or a forecast that one outcome keeps repeating.
        policy=copy.deepcopy(policy);policy['entry']={'enabled':False}
        if policy['selection']['mode']!='follow':values=(policy['selection']['value'],)
        result.update(amount_basis='cycle_total' if mode=='win_streak_roll' else 'per_combo',unit_count=3,
            precision='每个组合独立结算两位小数；过关每个组合向下取整到元，余款保留',
            explanation='以下是假设满足开轮条件的资金路径；每期等额投三个组合，覆盖命中也可能整组亏损。不是收益预测。')
    cases=[(value,winning) for value in values for winning in (tuple(v for v in VALUES[metric] if v!=value) if group else (None,))]
    if mode=='martingale':
        theoretical=dict(policy,max_stake=MAX_SAFE_CENTS/100)
        for step in range(1,policy['max_steps']+1):
            amount=_planned_cents(theoretical,base,step)
            if amount is None or amount>MAX_SAFE_CENTS:
                warnings.append(dict(code='amount_overflow',message='后续注额超过可精确展示范围，已停止展开。'));break
            result['requested_stakes_cents'].append(amount)
        total=sum(result['requested_stakes_cents'])
        result['sequence_loss_cents']=total if total<=MAX_SAFE_CENTS else None
        if total>capital:warnings.append(dict(code='capital_shortfall',message='连续亏损到末层所需本金超过当前初始本金。'))
        if max(result['requested_stakes_cents'],default=0)>maximum:warnings.append(dict(code='stake_limit',message='配置的后续层注额超过单注上限，会提前结束本轮。'))
        result['paths'].append(_path(policy,risk,base,snapshot,metric,values[0],'miss',policy['max_steps']))
        result['win_recovery']=[]
        for value,winning in cases:
            balls=_winning_triplet(snapshot,metric,value,winning);losses=0;rows=[]
            for step,amount in enumerate(result['requested_stakes_cents'],1):
                # Requested layers may exceed the venue cap or available
                # account. Do not advertise a recovery payout for a bet the
                # account could never place after the preceding losses.
                if step>result['paths'][0]['reached'] or amount>maximum or losses+amount>capital:break
                net=settle_bet(snapshot,metric,value,amount,balls)['net_cents']
                rows.append(dict(level=step,stake_cents=amount,sequence_net_cents=net-losses));losses+=amount
            result['win_recovery'].append(dict(direction=('杀'+value+' · 开'+winning) if group else value,rows=rows))
    elif mode=='win_streak_roll':
        allocation=cycle_allocation(policy,capital,base)
        result['cycle_allocation_cents']=allocation;result['allocation_percent']=round(allocation/capital*100,6)
        result['day_transition']=policy.get('day_transition','carry')
        natural=copy.deepcopy(risk)
        for control in [natural['round'],natural['day'],*natural.get('additional_day_guards',[])]:control['enabled']=False
        natural['cooldown_issues']=0
        result['natural_paths']=[]
        for value,winning in cases:
            result['paths'].append(_path(policy,risk,base,snapshot,metric,value,'hit',policy['target_streak'],winning))
            result['natural_paths'].append(_path(policy,natural,base,snapshot,metric,value,'hit',policy['target_streak'],winning))
        if allocation//(units*100)==0:warnings.append(dict(code='allocation_too_small',message='按当前余额比例拨出的资金不足%s元，无法起注。'%units))
        result['requested_stakes_cents']=[r['stake_cents'] for r in result['natural_paths'][0]['rows']]
    elif policy.get('chase'):
        layers=policy['chase']['max_losses']
        result['requested_stakes_cents']=[base*units]*layers
        result['sequence_loss_cents']=base*units*layers
        result['paths'].append(_path(policy,risk,base,snapshot,metric,values[0],'miss',layers))
    else:
        result['requested_stakes_cents']=[base*units];result['paths'].append(_path(policy,risk,base,snapshot,metric,values[0],'miss',1))
    if group:
        first=plan_stake(policy,initial_staking_runtime(policy),base_stake_cents=base,issue_no='1000',
            feature_issue_no='999',stat_date='2000-01-01',starting=True)
        result['group_examples']=[]
        if first['allowed']:
            for value in values:
                draws=[('正常赔付',NORMAL_COMBO_DRAWS[v]) for v in VALUES[metric] if v!=value]
                draws += [('特殊13',[1,3,9]),('特殊14',[1,5,8]),('开出排除项',NORMAL_COMBO_DRAWS[value])]
                for label,balls in draws:
                    outcome=settle_bet(snapshot,metric,value,first['stake_cents'],balls)
                    result['group_examples'].append(dict(outcome['group_settlement'],scenario=label,
                        direction_hit=outcome['direction_hit'],result_type=outcome['result_type'],triplet=balls))
    for path in result['paths']:
        stop=path['stop_reason']
        if stop.startswith(('round_','day_','daily_')):
            warnings.append(dict(code='early_risk_exit',message='假设路径在第%s笔由%s结束；后续层级或关数不会继续。'%(path['reached'],STOP_LABELS.get(stop,stop))))
        elif stop in ('stake_limit','insufficient_base','insufficient_next_stake','insufficient_allocation'):
            warnings.append(dict(code=stop,message='假设路径已完成%s笔，下一注因%s无法继续。'%(path['reached'],STOP_LABELS.get(stop,stop))))
    if risk['cooldown_issues']:
        warnings.append(dict(code='cooldown',message='开轮间隔%s期；等待条件重开也会减少实际下注次数。'%risk['cooldown_issues']))
    natural_rows=[r['stake_cents'] for p in result.get('natural_paths',[]) for r in p['rows']]
    result['max_requested_stake_cents']=max(result['requested_stakes_cents']+natural_rows,default=0)
    result['max_requested_percent']=round(result['max_requested_stake_cents']/capital*100,6)
    return result
