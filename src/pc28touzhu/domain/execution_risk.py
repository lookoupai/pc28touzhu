"""Shared daily limits over exact cent balances and explicit sample counts."""
from __future__ import annotations

from decimal import Decimal


def _integer(value, label, *, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(label + ' 必须为整数且不小于 ' + str(minimum))
    return value


def _decimal(value, label, *, maximum):
    if type(value) not in (int, float, Decimal):
        raise ValueError(label + ' 必须为数字')
    number = Decimal(str(value))
    if (not number.is_finite() or not 0 <= number <= maximum
            or number * 100 != (number * 100).to_integral_value()):
        raise ValueError(label + ' 超出范围或超过两位小数')
    return number


def _boolean(value, label):
    if type(value) is not bool:
        raise ValueError(label + ' 必须为开关')
    return value


def daily_stop_reason(control: dict, *, net_cents: int, hit_count: int,
                      miss_count: int, financial_hit_count=None,
                      financial_miss_count=None, settled_count=0,
                      starts_count=0, pending_count=0, starting=False,
                      stopped_reason='') -> str:
    """Evaluate one day's known results without guessing unavailable evidence.

    Limits are configured in yuan; the ledger and comparisons use integer cents.
    Financial gate samples describe completed logical bets, not individual legs.
    A caller must supply the two financial counts when that gate is enabled.
    """
    if not isinstance(control, dict):
        raise ValueError('日风控必须为对象')
    if type(net_cents) is not int:
        raise ValueError('net_cents 必须为整数分')
    hits = _integer(hit_count, 'hit_count')
    misses = _integer(miss_count, 'miss_count')
    settled = _integer(settled_count, 'settled_count')
    starts = _integer(starts_count, 'starts_count')
    pending = _integer(pending_count, 'pending_count')
    starting = _boolean(starting, 'starting')
    if not isinstance(stopped_reason, str):
        raise ValueError('stopped_reason 必须为字符串')
    for value, label in ((financial_hit_count, 'financial_hit_count'),
                         (financial_miss_count, 'financial_miss_count')):
        if value is not None:
            _integer(value, label)

    enabled = _boolean(control.get('enabled', False), '日风控 enabled')
    profit_target = int(_decimal(control.get('profit_target', 0), 'profit_target', maximum=100000000) * 100)
    loss_limit = int(_decimal(control.get('loss_limit', 0), 'loss_limit', maximum=100000000) * 100)
    max_bets = _integer(control.get('max_bets', 0), 'max_bets')
    max_rounds = _integer(control.get('max_rounds', 0), 'max_rounds')
    gate = control.get('hit_rate_gate', {})
    if not isinstance(gate, dict):
        raise ValueError('hit_rate_gate 必须为对象')
    gate_enabled = _boolean(gate.get('enabled', False), 'hit_rate_gate.enabled')
    threshold = _decimal(gate.get('threshold', 0), 'hit_rate_gate.threshold', maximum=100)
    minimum = _integer(gate.get('min_settled_count', 20), 'hit_rate_gate.min_settled_count', minimum=1)
    basis = gate.get('basis', 'prediction')
    if basis not in ('prediction', 'financial'):
        raise ValueError('hit_rate_gate.basis 仅支持 prediction 或 financial')
    if gate_enabled and not 0 < threshold < 100:
        raise ValueError('启用的命中率阈值必须大于 0 且小于 100')
    if enabled and gate_enabled and basis == 'financial':
        if financial_hit_count is None or financial_miss_count is None:
            raise ValueError('金融熔断缺少已结算金融胜负计数')
        hits, misses = financial_hit_count, financial_miss_count

    if stopped_reason:
        return stopped_reason
    if not enabled:
        return ''
    if profit_target and net_cents >= profit_target:
        return 'day_profit_target'
    if loss_limit and net_cents <= -loss_limit:
        return 'day_loss_limit'
    if max_bets and settled + pending >= max_bets:
        return 'day_max_bets'
    samples = hits + misses
    if gate_enabled and samples >= minimum and Decimal(hits) * 100 < threshold * samples:
        return 'daily_hit_rate_low'
    if starting and max_rounds and starts >= max_rounds:
        return 'day_max_rounds'
    return ''
