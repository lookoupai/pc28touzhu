"""Kill-group selection and frozen three-leg economics for the lab."""
from __future__ import annotations

from pc28touzhu.domain.pc28_group_play import COMBO_VALUES, OPPOSITE_COMBOS, normalize_group_selection
from pc28touzhu.domain.settlement_rules import resolve_pc28_group_settlement


def normalize_selection(value):
    value = {'mode': 'follow'} if value is None else value
    if type(value) is not dict or value.get('mode') not in ('follow', 'fixed', 'filter'):
        raise ValueError('杀组方向方式必须为跟随、固定或筛选')
    expected = {'mode'} if value['mode'] == 'follow' else {'mode', 'value'}
    if set(value) != expected or 'value' in expected and value.get('value') not in COMBO_VALUES:
        raise ValueError('请选择有效的杀组排除方向')
    return dict(value)


def source_value(prediction):
    """A source combo predicts the three groups excluding its opposite."""
    return OPPOSITE_COMBOS.get((prediction or {}).get('combo'))


def selected_value(prediction, selection):
    value = source_value(prediction)
    if value is None:
        return None
    if selection['mode'] == 'filter' and value != selection['value']:
        return None
    return selection['value'] if selection['mode'] == 'fixed' else value


def validate_decision_input(decision, prediction):
    """Tie the internal planned event to the actual frozen source metadata."""
    from pc28touzhu.domain.rule_lab_entry import moment
    if not prediction or decision.get('origin_combo') != prediction.get('combo'):
        raise ValueError('杀组原始组合与冻结预测不一致')
    event = decision.get('entry_event')
    if not isinstance(event, dict):
        raise ValueError('杀组决策缺少可用时刻与开轮依据')
    if not event.get('allowed'):
        return
    published = prediction.get('external_fetched_at') or prediction['created_at']
    available = max(moment(prediction['created_at']), moment(published))
    if (prediction.get('timing_invalid') or prediction.get('timing_conflict') or
            moment(event['published_at']) != moment(published) or moment(event['available_at']) != available or
            event['decided_at'] != decision['decided_at'] or event['entry_date'] != decision['risk_date']):
        raise ValueError('杀组决策时间与冻结信号或配额日期不一致')


def settle_group(snapshot, value, stake_cents, triplet):
    result = resolve_pc28_group_settlement(
        signal=dict(lottery_type='pc28', bet_type='kill_group', bet_value=value),
        stake_amount=stake_cents/100, settlement_rule_id=snapshot['settlement_rule_id'],
        draw_context={'triplet': triplet}, snapshot=snapshot,
    )
    group = result['group_settlement']
    # Keep integer money in lab results, using production's per-leg rounding.
    legs = [dict(bet_value=leg['bet_value'], stake_cents=round(leg['stake_amount']*100),
                 payout_cents=round(leg['payout_amount']*100), net_cents=round(leg['net_delta']*100),
                 result_type=leg['result_type'], refund_reason=leg['refund_reason'] or '', odds=leg['odds'])
            for leg in group['legs']]
    detail = dict(bet_value=value, selected_combos=group['selected_combos'], legs=legs,
                  stake_cents=stake_cents, payout_cents=sum(leg['payout_cents'] for leg in legs),
                  net_cents=sum(leg['net_cents'] for leg in legs), actual_value=result['actual_value'])
    return dict(result_type=result['result_type'], direction_hit=result['prediction_hit'],
                net_cents=detail['net_cents'], refund_reason=result['refund_reason'] or '', group_settlement=detail)


def validate_group_outcome(outcome, stake_cents):
    """An aggregate update must be backed by three consistent frozen legs."""
    group = outcome.get('group_settlement')
    if not isinstance(group, dict):
        raise ValueError('杀组结算缺少三笔明细')
    selection = normalize_group_selection('kill_group', group.get('bet_value'))
    legs = group.get('legs')
    if (not isinstance(legs, list) or len(legs) != 3 or
            group.get('selected_combos') != selection['selected_combos'] or
            [leg.get('bet_value') for leg in legs] != selection['selected_combos']):
        raise ValueError('杀组结算明细与排除方向不一致')
    if stake_cents % 3 or any(type(leg.get(key)) is not int for leg in legs
                             for key in ('stake_cents', 'payout_cents', 'net_cents')):
        raise ValueError('杀组结算金额必须为等额整数分')
    if any(leg['stake_cents'] != stake_cents//3 or leg['payout_cents'] < 0 or
           leg['payout_cents']-leg['stake_cents'] != leg['net_cents'] for leg in legs):
        raise ValueError('杀组结算子注金额不守恒')
    net = sum(leg['net_cents'] for leg in legs)
    kind = 'hit' if net > 0 else 'miss' if net < 0 else 'refund'
    if (group.get('stake_cents') != stake_cents or group.get('net_cents') != net or
            group.get('payout_cents') != stake_cents+net or outcome.get('net_cents') != net or
            outcome.get('result_type') != kind or
            outcome.get('direction_hit') is not (group.get('actual_value') in selection['selected_combos'])):
        raise ValueError('杀组整期结算与三笔汇总不一致')
