"""规则实验室的有限资金与倍投；所有函数纯计算，不创建执行任务。"""
from __future__ import annotations

import copy
import math
from decimal import Decimal, InvalidOperation

from pc28touzhu.domain.rule_lab_risk import normalize_risk_policy, admit_risk, close_risk_round, allows_funded_exit
from pc28touzhu.domain.rule_lab_entry import uses_entry_timing, normalize_entry, admit_entry


STAKING_VERSION = 1
MAX_SAFE_CENTS = 9007199254740991
STAKE_LIMITS = {'big_small': 1000, 'odd_even': 1000, 'combo': 500, 'kill_group': 500}
MODES = ('fixed', 'martingale', 'win_streak_roll')
END_ACTIONS = ('wait_condition', 'new_cycle', 'close_day')
REFUND_ACTIONS = ('hold', 'reset')
CAP_ACTIONS = ('stop_round', 'reset', 'hold')


def _number(value, label, *, minimum, maximum, decimals=2, integer=False):
    if type(value) not in (int, float) or integer and type(value) is not int:
        raise ValueError(label + '必须为' + ('整数' if integer else '数字'))
    try:
        number = Decimal(str(value))
        if not number.is_finite() or not Decimal(str(minimum)) <= number <= Decimal(str(maximum)):
            raise ValueError(label + '超出允许范围')
        scale = Decimal(10) ** decimals
        if number * scale != (number * scale).to_integral_value():
            raise ValueError(label + '超过允许的小数位数')
    except InvalidOperation as exc:
        raise ValueError(label + '无效') from exc
    return int(number) if integer else float(number)


def _cents(value):
    return int(Decimal(str(value)) * 100)


def _safe_money(value):
    if type(value) is not int or not 0 <= value <= MAX_SAFE_CENTS:
        raise ValueError('资金金额超出可精确表示范围')
    return value


def stake_units(policy):
    return 3 if policy.get('play_type') == 'kill_group' else 1


def maximum_total_stake(policy):
    return _cents(policy['max_stake']) * stake_units(policy)


def normalize_staking_policy(value, *, metric, stake_cents, risk_policy):
    if value is None or type(value) is dict and not value:
        return {}
    if type(value) is not dict:
        raise ValueError('资金策略必须为对象')
    mode = value.get('mode')
    if not isinstance(mode, str) or mode not in MODES:
        raise ValueError('资金策略仅支持均注、有限倍投或单玩法过关')
    allowed = {'version', 'mode', 'initial_capital', 'max_stake'}
    group = metric == 'kill_group'
    if group:
        allowed.update(('play_type', 'selection'))
    if mode == 'martingale':
        allowed.update(('multiplier', 'max_steps', 'refund_action', 'cap_action'))
    version = value.get('version', 1)
    if type(version) is int and version == 2:
        allowed.add('entry')
        if mode in ('fixed','martingale'):
            allowed.add('chase')
    if mode == 'win_streak_roll':
        allowed.update(('target_streak', 'roll_mode', 'on_target', 'on_bust'))
        if type(version) is int and version == 2:
            allowed.update(('cycle_funding', 'day_transition'))
    if set(value) - allowed:
        raise ValueError('资金策略包含不适用的字段')
    if type(version) is not int or version not in (1, 2):
        raise ValueError('资金策略版本无效')
    if group and (version != 2 or value.get('play_type', 'kill_group') != 'kill_group'):
        raise ValueError('杀组须使用版本2的杀组资金策略')
    if metric not in STAKE_LIMITS:
        raise ValueError('资金模拟不支持该玩法')
    units = 3 if group else 1
    roll = mode == 'win_streak_roll'
    if type(stake_cents) is not int or not (units if roll else 1)*100 <= stake_cents <= STAKE_LIMITS[metric] * 100 * (units if roll else 1):
        raise ValueError('资金模拟基础注额须在玩法允许范围内')
    risk = normalize_risk_policy(risk_policy, allow_natural_exit=allows_funded_exit(value))
    if risk['mode'] != 'round':
        raise ValueError('资金模拟必须使用按轮风控')
    capital = _number(value.get('initial_capital'), '初始本金', minimum=1, maximum=100000000)
    maximum = _number(value.get('max_stake', STAKE_LIMITS[metric]), '单注上限', minimum=1,
                      maximum=STAKE_LIMITS[metric])
    required = stake_cents if roll else stake_cents * units
    actual = stake_cents // (units*100) * (units*100) if roll else required
    if _cents(capital) < required or _cents(maximum)*units < (actual if group else stake_cents):
        raise ValueError('初始本金和单注上限不得低于基础注额')
    result = dict(version=version, mode=mode, initial_capital=capital, max_stake=maximum)
    if group:
        from pc28touzhu.domain.rule_lab_group import normalize_selection
        result.update(play_type='kill_group', selection=normalize_selection(value.get('selection')))
    if group or 'entry' in value:
        result['entry'] = normalize_entry(value.get('entry'))
    if mode == 'martingale':
        multiplier = _number(value.get('multiplier', 2), '倍数', minimum=1, maximum=10, decimals=4)
        if multiplier <= 1:
            raise ValueError('倍数必须大于1')
        steps = _number(value.get('max_steps', 5), '最大层数', minimum=1, maximum=20, integer=True)
        refund, cap = value.get('refund_action', 'hold'), value.get('cap_action', 'reset' if version==2 else 'stop_round')
        if not isinstance(refund, str) or refund not in REFUND_ACTIONS:
            raise ValueError('退本动作无效')
        if not isinstance(cap, str) or cap not in CAP_ACTIONS:
            raise ValueError('封顶动作无效')
        result.update(multiplier=multiplier, max_steps=steps, refund_action=refund, cap_action=cap)
    if 'chase' in value:
        chase=value['chase']
        if type(chase) is not dict or set(chase)!={'max_losses'}:
            raise ValueError('追损段须明确最大亏损层数')
        losses=_number(chase['max_losses'],'追损段最大亏损层数',minimum=1,maximum=20,integer=True)
        if stake_cents%100:
            raise ValueError('追损段起注须为整数元')
        if mode=='martingale' and (result['max_steps']!=losses or result['refund_action']!='hold' or
                result['cap_action']!='stop_round' or result['multiplier']!=int(result['multiplier'])):
            raise ValueError('追损段倍投须使用整数倍数、相同层数、退本保持和末层亏损退出')
        result['chase']=dict(max_losses=losses)
    if mode == 'win_streak_roll':
        target = _number(value.get('target_streak', 3), '目标关数', minimum=1, maximum=100, integer=True)
        roll = value.get('roll_mode', 'chain')
        if roll not in ('chain', 'all_in'):
            raise ValueError('滚仓方式无效')
        actions = {key: value.get(key, 'wait_condition') for key in ('on_target', 'on_bust')}
        if any(not isinstance(action, str) or action not in END_ACTIONS for action in actions.values()):
            raise ValueError('过关结束动作无效')
        result.update(target_streak=target, roll_mode=roll, **actions)
        if version == 2:
            allocation = value.get('cycle_funding', {'mode': 'fixed'})
            if type(allocation) is not dict or allocation.get('mode') not in ('fixed','equity_percent'):
                raise ValueError('每轮资金方式无效')
            expected = {'mode','percent'} if allocation['mode']=='equity_percent' else {'mode'}
            if set(allocation) != expected:
                raise ValueError('每轮资金配置字段无效')
            allocation = dict(allocation)
            if allocation['mode'] == 'equity_percent':
                allocation['percent'] = _number(allocation['percent'],'每轮余额比例',minimum=0.01,maximum=100)
            transition = value.get('day_transition','carry')
            if transition not in ('carry','restart'):
                raise ValueError('跨日动作无效')
            result.update(cycle_funding=allocation,day_transition=transition)
    return result


def initial_staking_runtime(policy):
    if not policy:
        return {}
    capital = _cents(policy['initial_capital'])
    result = dict(version=STAKING_VERSION, balance_cents=capital, reserved_cents=0,
                peak_equity_cents=capital, min_equity_cents=capital,
                max_drawdown_cents=0, max_drawdown_ratio=[0, 1], state='waiting',
                stop_reason='', stop_issue=None, stopped_day=None, last_closed_issue=None,
                step=1, max_step=0, step_counts=[0] * 20, cap_hits=0, max_stake_cents=0,
                insufficient_base_count=0, insufficient_next_count=0, stake_limit_stops=0)
    if policy['mode'] == 'win_streak_roll':
        result.update(roll_balance_cents=0, next_roll_stake_cents=0, win_streak=0,
                      max_win_streak=0, round_max_streak=0, stage_counts=[0] * 100,
                      roll_started=0, roll_completed=0, roll_success=0, roll_bust=0,
                      roll_other=0, roll_invalid=0, roll_profit_rounds=0,
                      roll_loss_rounds=0, roll_flat_rounds=0,
                      best_roll_net_cents=None, worst_roll_net_cents=None,
                      roll_active_no=None, roll_close_fact='')
    if policy['version'] == 2:
        result.update(version=2,stop_counts={},last_stop_event=None)
        if policy['mode'] == 'win_streak_roll':
            result.update(cycle_allocated_cents=0,cycle_start_day=None)
    if uses_entry_timing(policy):
        result.update(entry_runtime={}, entry_block_counts={}, last_settlement_available_at=None)
    if stake_units(policy) == 3:
        result['last_group_settlement'] = None
    return result


def _record_stop(runtime, reason, issue_no):
    event=[reason,str(issue_no)]
    if runtime.get('version') == 2 and runtime.get('last_stop_event')!=event:
        counts=runtime.setdefault('stop_counts',{})
        counts[reason]=counts.get(reason,0)+1
        runtime['last_stop_event']=event


def _stop(runtime, reason, issue_no):
    _record_stop(runtime,reason,issue_no)
    runtime.update(stop_reason=reason, stop_issue=str(issue_no))
    if reason in ('insufficient_base', 'insufficient_next_stake', 'insufficient_allocation'):
        runtime['state'] = 'exhausted'
        key = 'insufficient_base_count' if reason in ('insufficient_base','insufficient_allocation') else 'insufficient_next_count'
        runtime[key] += 1
    elif reason == 'stake_limit':
        runtime.update(state='waiting', last_closed_issue=str(issue_no), step=1)
        runtime['stake_limit_stops'] += 1
    return runtime


def cycle_allocation(policy, balance_cents, base_stake_cents):
    allocation=policy.get('cycle_funding',{'mode':'fixed'})
    if allocation['mode']=='fixed':return base_stake_cents
    return int(Decimal(balance_cents)*Decimal(str(allocation['percent']))/100)


def prepare_staking_day(policy, runtime, risk_runtime, *, stat_date, issue_no, at, pending_count=0):
    """Close an opted-in calendar cycle before admitting a new day's bet."""
    if (policy.get('version') != 2 or policy.get('mode') != 'win_streak_roll' or
        policy.get('day_transition') != 'restart' or pending_count or runtime.get('reserved_cents') or
        not risk_runtime.get('active_round') or not runtime.get('cycle_start_day') or
        stat_date <= runtime['cycle_start_day']):
        return dict(runtime=runtime,risk_runtime=risk_runtime,closed_round=None)
    closure=close_risk_round(risk_runtime,reason='calendar_reset',at=at,issue_no=issue_no)
    funds=close_staking_round(policy,runtime,round_summary=closure['closed_round'],reason='calendar_reset',
        issue_no=issue_no,stat_date=stat_date,action='wait_condition')
    # Today's current evidence is checked normally; there was no bet on this
    # issue to require waiting for a later draw.
    funds['last_closed_issue']=None
    return dict(runtime=funds,risk_runtime=closure['runtime'],closed_round=closure['closed_round'])


def _planned_cents(policy, base, step):
    maximum = _cents(policy['max_stake'])
    units = stake_units(policy)
    if policy['mode'] == 'fixed':
        return base * units if base <= maximum else None
    # 在合法层数下仍不先生成巨额金额。最终合法区间沿用生产float round口径。
    multiplier = policy['multiplier']
    if step > 1 and math.log(base) + (step - 1) * math.log(multiplier) > math.log(maximum + 1):
        return None
    amount = int(round(round(base / 100 * multiplier ** (step - 1), 2) * 100))
    return amount * units if amount <= maximum else None


def plan_stake(policy, runtime, *, base_stake_cents, issue_no, feature_issue_no, stat_date, starting):
    if not policy:
        raise ValueError('旧均注不使用资金计划')
    r = copy.deepcopy(runtime)
    result = dict(allowed=False, stake_cents=0, reason='', next_runtime=r,
                  issue_no=str(issue_no), stat_date=stat_date)
    if r['state'] == 'exhausted':
        return {**result, 'reason': r['stop_reason']}
    if r['reserved_cents']:
        return {**result, 'reason': 'pending_settlement'}
    if r['state'] == 'day_stopped':
        if stat_date <= r['stopped_day']:
            return {**result, 'reason': r['stop_reason']}
        r.update(state='waiting', stopped_day=None, stop_reason='', stop_issue=None)
    if r['state'] == 'continuation' and r.get('stop_issue') and int(issue_no) <= int(r['stop_issue']):
        return {**result, 'reason': 'waiting_next_signal'}
    if r.get('last_closed_issue') is not None and (
            feature_issue_no is None or int(feature_issue_no) <= int(r['last_closed_issue'])):
        return {**result, 'reason': 'waiting_new_evidence'}
    if starting:
        r['step'] = 1
    is_roll = policy['mode'] == 'win_streak_roll'
    units = stake_units(policy)
    minimum = units*100
    if is_roll:
        if starting:
            allocation=cycle_allocation(policy,r['balance_cents'],base_stake_cents)
            r.update(roll_balance_cents=allocation, next_roll_stake_cents=allocation,
                     win_streak=0, round_max_streak=0, roll_close_fact='')
            if policy['version']==2:r.update(cycle_allocated_cents=allocation,cycle_start_day=stat_date)
        raw = r['next_roll_stake_cents'] if policy['roll_mode'] == 'chain' else r['roll_balance_cents']
        amount = raw // minimum * minimum
        if amount > maximum_total_stake(policy): amount = None
    else:
        amount = _planned_cents(policy, base_stake_cents, r['step'])
    reason = 'stake_limit' if amount is None else ''
    available = r['balance_cents'] - r['reserved_cents']
    if not reason:
        if is_roll and starting and policy.get('cycle_funding',{}).get('mode')=='equity_percent' and amount<minimum:
            reason='insufficient_allocation'
        elif (not is_roll or starting and policy.get('cycle_funding',{}).get('mode')!='equity_percent') and available < base_stake_cents*(1 if is_roll else units):
            reason = 'insufficient_base'
        elif available < amount or is_roll and amount < minimum:
            reason = 'insufficient_next_stake'
    if reason:
        if is_roll and starting:
            r.update(roll_balance_cents=0,next_roll_stake_cents=0)
            if policy['version']==2:r.update(cycle_allocated_cents=0,cycle_start_day=None)
        return {**result, 'reason': reason, 'next_runtime': _stop(r, reason, issue_no)}
    return {**result, 'allowed': True, 'stake_cents': amount}


def reserve_stake(policy, runtime, plan, *, round_no):
    if not plan.get('allowed') or runtime['reserved_cents']:
        raise ValueError('当前资金计划不能预占')
    amount = _safe_money(plan['stake_cents'])
    if amount < stake_units(policy)*100 or amount > runtime['balance_cents'] or amount > maximum_total_stake(policy) or amount % stake_units(policy):
        raise ValueError('下注金额不能由当前余额支付')
    r = copy.deepcopy(plan['next_runtime'])
    if r['balance_cents'] != runtime['balance_cents'] or r['reserved_cents']:
        raise ValueError('资金计划已经过期')
    if policy['mode'] == 'win_streak_roll' and r.get('roll_active_no') is None:
        r['roll_started'] += 1
        r['roll_active_no'] = round_no
    context = dict(version=policy['version'], mode=policy['mode'], stake_cents=amount,
                   issue_no=plan['issue_no'], stat_date=plan['stat_date'], round_no=round_no,
                   step=r['step'], runtime_before=copy.deepcopy(runtime))
    r.update(reserved_cents=amount, state='active', stop_reason='', stop_issue=None, last_closed_issue=None)
    r['max_stake_cents'] = max(r['max_stake_cents'], amount)
    if policy['mode'] == 'martingale' or policy.get('chase'):
        r['step_counts'][r['step'] - 1] += 1
        r['max_step'] = max(r['max_step'], r['step'])
    return dict(runtime=r, context=context)


def chase_transition(step, max_losses, net_cents):
    if net_cents > 0:
        return 1, 'chase_profit'
    if net_cents < 0:
        if step == max_losses:
            return 1, 'chase_loss_cap'
        return step + 1, ''
    return step, ''


def _update_equity(runtime):
    balance = _safe_money(runtime['balance_cents'])
    runtime['peak_equity_cents'] = max(runtime['peak_equity_cents'], balance)
    runtime['min_equity_cents'] = min(runtime['min_equity_cents'], balance)
    loss = runtime['peak_equity_cents'] - balance
    runtime['max_drawdown_cents'] = max(runtime['max_drawdown_cents'], loss)
    numerator, denominator = runtime['max_drawdown_ratio']
    if loss * denominator > numerator * runtime['peak_equity_cents']:
        runtime['max_drawdown_ratio'] = [loss, runtime['peak_equity_cents']]


def settle_stake(policy, runtime, context, outcome):
    amount = context['stake_cents']
    if context.get('mode') != policy['mode'] or runtime['reserved_cents'] != amount or amount <= 0:
        raise ValueError('结算与冻结资金预占不一致')
    if str(outcome.get('issue_no')) != context['issue_no']:
        raise ValueError('结算期号与冻结资金不一致')
    if outcome['status'] == 'skipped':
        if outcome.get('net_cents') is not None or outcome.get('result_type') is not None:
            raise ValueError('跳过的资金计划不能记录盈亏')
        return dict(runtime=copy.deepcopy(context['runtime_before']), strategy_close_reason='', after_close_action='')
    if outcome['status'] != 'settled':
        raise ValueError('资金结算状态无效')
    kind, net = outcome.get('result_type'), outcome.get('net_cents')
    group = stake_units(policy) == 3
    if type(net) is not int or kind not in ('hit', 'refund', 'miss') or (
            kind == 'refund' and net != 0 or kind == 'miss' and (not -amount <= net < 0 if group else net != -amount) or kind == 'hit' and net < 0):
        raise ValueError('资金结算盈亏与结果不一致')
    if group:
        from pc28touzhu.domain.rule_lab_group import validate_group_outcome
        validate_group_outcome(outcome, amount)
        frozen=context.get('group')
        if frozen and (frozen['bet_value']!=outcome['group_settlement']['bet_value'] or
                       frozen['selected_combos']!=outcome['group_settlement']['selected_combos']):
            raise ValueError('杀组结算方向与预占时冻结的三笔不一致')
    r = copy.deepcopy(runtime)
    r.update(reserved_cents=0, balance_cents=r['balance_cents'] + net)
    if group:
        r['last_group_settlement'] = dict(copy.deepcopy(outcome['group_settlement']), issue_no=outcome['issue_no'],
            result_type=kind, direction_hit=outcome['direction_hit'])
    if uses_entry_timing(policy):
        r['last_settlement_available_at'] = outcome.get('available_at') or outcome.get('settled_at')
    _update_equity(r)
    close_reason = ''
    if policy.get('chase'):
        r['step'], close_reason = chase_transition(context['step'], policy['chase']['max_losses'], net)
        if close_reason == 'chase_loss_cap':
            r['cap_hits'] += 1
        if close_reason:
            r.update(state='waiting',step=1,stop_reason=close_reason,stop_issue=context['issue_no'],
                     last_closed_issue=context['issue_no'])
    elif policy['mode'] == 'martingale':
        step = context['step']
        if kind == 'hit' or kind == 'refund' and policy['refund_action'] == 'reset':
            r['step'] = 1
        elif kind == 'refund':
            r['step'] = step
        elif step < policy['max_steps']:
            r['step'] = step + 1
        else:
            r['cap_hits'] += 1
            r['step'] = step if policy['cap_action'] == 'hold' else 1
            if policy['cap_action'] == 'stop_round':
                close_reason = 'martingale_cap'
                r.update(state='waiting', stop_reason=close_reason, stop_issue=context['issue_no'],
                         last_closed_issue=context['issue_no'])
    action = 'wait_condition' if close_reason else ''
    if policy['mode'] == 'win_streak_roll':
        r['roll_balance_cents'] = _safe_money(r['roll_balance_cents'] + net)
        r['next_roll_stake_cents'] = amount + net
        if net > 0: r['win_streak'] += 1
        elif net < 0: r['win_streak'] = 0
        if r['win_streak'] > r['round_max_streak']:
            for stage in range(r['round_max_streak'], r['win_streak']):
                r['stage_counts'][stage] += 1
            r['round_max_streak'] = r['win_streak']
        r['max_win_streak'] = max(r['max_win_streak'], r['win_streak'])
        remaining = r['next_roll_stake_cents'] if policy['roll_mode'] == 'chain' else r['roll_balance_cents']
        close_reason = 'roll_target' if r['win_streak'] >= policy['target_streak'] else 'roll_bust' if remaining < stake_units(policy)*100 else ''
        r['roll_close_fact'] = close_reason
        action = policy['on_target' if close_reason == 'roll_target' else 'on_bust'] if close_reason else ''
    return dict(runtime=r, strategy_close_reason=close_reason, after_close_action=action)


def close_staking_round(policy, runtime, *, round_summary, reason, issue_no, stat_date, action):
    r = copy.deepcopy(runtime)
    if r['reserved_cents']:
        raise ValueError('存在待结算资金，不能关闭资金轮')
    if round_summary:_record_stop(r,reason,issue_no)
    is_roll = policy['mode'] == 'win_streak_roll'
    fact = r.get('roll_close_fact', '')
    if is_roll:
        active = r.get('roll_active_no')
        if active is not None:
            if round_summary.get('round_no') != active:
                raise ValueError('过关与风控轮次不一致')
            if round_summary['settled_count']:
                r['roll_completed'] += 1
                r['roll_success' if fact == 'roll_target' else 'roll_bust' if fact == 'roll_bust' else 'roll_other'] += 1
                net = round_summary['net_cents']
                r['roll_profit_rounds' if net > 0 else 'roll_loss_rounds' if net < 0 else 'roll_flat_rounds'] += 1
                r['best_roll_net_cents'] = net if r['best_roll_net_cents'] is None else max(r['best_roll_net_cents'], net)
                r['worst_roll_net_cents'] = net if r['worst_roll_net_cents'] is None else min(r['worst_roll_net_cents'], net)
            else:
                r['roll_invalid'] += 1
            r.update(roll_active_no=None, roll_balance_cents=0, next_roll_stake_cents=0,
                     win_streak=0, round_max_streak=0, roll_close_fact='')
            if policy['version']==2:r.update(cycle_allocated_cents=0,cycle_start_day=None)
        elif reason == 'no_valid_bets' and (r.get('stop_reason'),r.get('stop_issue')) != (reason,str(issue_no)):
            r['roll_started'] += 1
            r['roll_invalid'] += 1
        elif reason in ('roll_target', 'roll_bust'):
            return r  # Closing an already recorded round has no financial effect.
    if r['state'] == 'exhausted':
        return r
    r.update(state='waiting', step=1, stop_reason=reason, stop_issue=str(issue_no), stopped_day=None,
             last_closed_issue=str(issue_no) if is_roll or reason in ('martingale_cap', 'stake_limit','chase_profit','chase_loss_cap') else None)
    if reason.startswith(('day_', 'daily_')):
        r.update(state='day_stopped', stopped_day=stat_date)
    elif is_roll and reason in ('roll_target', 'roll_bust'):
        if action == 'new_cycle': r.update(state='continuation', last_closed_issue=None)
        elif action == 'close_day': r.update(state='day_stopped', stopped_day=stat_date)
    return r


def staking_view(policy, runtime, stats, risk_runtime):
    if not policy:
        return None
    r = copy.deepcopy(runtime)
    initial = _cents(policy['initial_capital'])
    numerator, denominator = r.pop('max_drawdown_ratio')
    sampled = bool(stats.get('settled_count'))
    result = dict(r, mode=policy['mode'], label={'fixed':'均注 · 资金模拟','martingale':'有限倍投','win_streak_roll':'单玩法过关'}[policy['mode']],
                initial_capital_cents=initial, available_cents=r['balance_cents'] - r['reserved_cents'],
                net_cents=r['balance_cents'] - initial,
                capital_return_percent=round((r['balance_cents'] - initial) / initial * 100, 6) if sampled else None,
                max_drawdown_percent=round(numerator / denominator * 100, 6) if sampled else None)
    result.update(total_stake_cents=stats.get('stake_cents',0),
        average_stake_cents=round(stats.get('stake_cents',0)/stats['settled_count'],4) if sampled else None,
        max_stake_percent_initial=round(r['max_stake_cents']/initial*100,6),
        turnover_multiple=round(stats.get('stake_cents',0)/initial,6),
        cycle_funding=copy.deepcopy(policy.get('cycle_funding',{'mode':'fixed'})) if policy['mode']=='win_streak_roll' else None,
        day_transition=policy.get('day_transition','carry') if policy['mode']=='win_streak_roll' else None)
    if policy['mode'] == 'win_streak_roll':
        result.update(roll_unfinished=int(bool(risk_runtime.get('active_round'))),
                      roll_success_percent=round(r['roll_success'] / r['roll_completed'] * 100, 6) if r['roll_completed'] else None)
    if policy.get('chase'):
        result['chase']=copy.deepcopy(policy['chase'])
        result['label']='分段均注' if policy['mode']=='fixed' else '分段倍投'
    if stake_units(policy)==3:
        result.update(play_type='kill_group',unit_count=3,amount_basis='cycle_total' if policy['mode']=='win_streak_roll' else 'per_combo',
                      selection=copy.deepcopy(policy['selection']))
    if uses_entry_timing(policy):
        result['entry'] = copy.deepcopy(policy['entry'])
    return result


def admit_staking(policy, runtime, risk_policy, risk_runtime, day, decision, *, base_stake_cents, pending_count):
    """只在风险和资金都准入后采用开轮/下注计数；调用方负责同事务保存。"""
    r=copy.deepcopy(runtime)
    issue=decision['issue_no'];at=decision['decided_at']
    prepared=prepare_staking_day(policy,r,risk_runtime,stat_date=day['stat_date'],issue_no=issue,at=at,pending_count=pending_count)
    r=prepared['runtime'];risk_runtime=prepared['risk_runtime']
    group=stake_units(policy)==3
    starting=risk_runtime.get('active_round') is None
    entry=decision.get('entry_event')
    if uses_entry_timing(policy) and (entry is not None or policy['entry']['enabled']):
        if entry is None:raise ValueError('开轮缺少冻结时段事件')
        gate=admit_entry(policy['entry'],r['entry_runtime'],entry,starting=starting)
        if not gate['allowed']:
            reason=gate['reason'];event=[reason,str(issue)]
            if r.get('last_entry_block')!=event:
                r['entry_block_counts'][reason]=r['entry_block_counts'].get(reason,0)+1
                r['last_entry_block']=event
            return dict(allowed=False,reason=reason,runtime=r,risk_runtime=risk_runtime,day=day,
                        context={},closed_round=prepared['closed_round'])
    continuing = policy['mode'] == 'win_streak_roll' and r['state'] == 'continuation'
    admission_policy = dict(risk_policy, cooldown_issues=0) if continuing else risk_policy
    admitted=admit_risk(admission_policy,risk_runtime,day,issue_no=issue,at=at,
        matched=continuing or decision.get('condition_matched') is True,pending_count=pending_count)
    result=dict(allowed=False,runtime=r,risk_runtime=risk_runtime,day=day,context={},closed_round=prepared['closed_round'])
    if not admitted['allowed']:
        if admitted['reason'].startswith(('day_','daily_')) and r['state']!='exhausted' and r.get('stopped_day')!=day['stat_date']:
            r.update(state='day_stopped',stopped_day=day['stat_date'],stop_reason=admitted['reason'],stop_issue=str(issue))
            _record_stop(r,admitted['reason'],issue)
        return dict(result,reason=admitted['reason'])
    planned=plan_stake(policy,r,base_stake_cents=base_stake_cents,issue_no=issue,
        feature_issue_no=decision.get('feature_issue_no'),stat_date=day['stat_date'],
        starting=starting)
    r=planned['next_runtime']
    if not planned['allowed']:
        closure=dict(runtime=risk_runtime,closed_round=None)
        if planned['reason'] in ('stake_limit','insufficient_base','insufficient_next_stake','insufficient_allocation'):
            closure=close_risk_round(risk_runtime,reason=planned['reason'],at=at,issue_no=issue)
            if closure['closed_round']:
                r=close_staking_round(policy,r,round_summary=closure['closed_round'],reason=planned['reason'],
                    issue_no=issue,stat_date=day['stat_date'],action='wait_condition')
        return dict(result,runtime=r,risk_runtime=closure['runtime'],closed_round=closure['closed_round'] or prepared['closed_round'],reason=planned['reason'])
    if decision['stake_cents']!=planned['stake_cents']:
        raise ValueError('下注金额与冻结资金策略不一致')
    reserved=reserve_stake(policy,prepared['runtime'],planned,round_no=admitted['runtime']['active_round']['round_no'])
    if uses_entry_timing(policy) and entry is not None:
        gate=admit_entry(policy['entry'],reserved['runtime']['entry_runtime'],entry,starting=starting,commit=True)
        if not gate['allowed']:raise ValueError('开轮准入在资金预占期间发生变化')
        reserved['runtime']['entry_runtime']=gate['runtime']
        reserved['context']['entry_event']=copy.deepcopy(entry)
    if group:
        if decision.get('bet_value') is not None:
            from pc28touzhu.domain.pc28_group_play import normalize_group_selection,group_stake_legs
            from pc28touzhu.domain.rule_lab_group import selected_value
            if selected_value({'combo':decision.get('origin_combo')},policy['selection'])!=decision['bet_value']:
                raise ValueError('杀组下注方向与冻结选择不一致')
            selection=normalize_group_selection('kill_group',decision['bet_value'])
            selection['legs']=group_stake_legs(selection,decision['stake_cents']/100)
            reserved['context']['group']=selection
    return dict(allowed=True,reason='',runtime=reserved['runtime'],context=reserved['context'],
        risk_runtime=admitted['runtime'],day=admitted['day'],closed_round=prepared['closed_round'])
