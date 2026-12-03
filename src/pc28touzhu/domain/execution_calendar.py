"""Explicit execution calendars; legacy policies are never implicitly upgraded."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone


SHANGHAI = timezone(timedelta(hours=8))

EXECUTION_CONTRACT_FIELDS = (
    'execution_contract_version', 'stat_date_basis', 'admission_date_basis',
)


def contract_version(policy: dict) -> int:
    if not isinstance(policy, dict):
        raise ValueError('执行契约必须为对象')
    version = policy.get('execution_contract_version', 1)
    if type(version) is not int or version not in (1, 2):
        raise ValueError('execution_contract_version 必须为整数 1 或 2')
    return version


def normalize_execution_contract(policy: dict, *, allow_legacy_bases=True) -> dict:
    """Return only explicit metadata, filling the fixed bases for version two."""
    version = contract_version(policy)
    if version == 2:
        if policy.get('stat_date_basis', 'draw') != 'draw':
            raise ValueError('执行契约 2 的 stat_date_basis 必须为 draw')
        if policy.get('admission_date_basis', 'decision') != 'decision':
            raise ValueError('执行契约 2 的 admission_date_basis 必须为 decision')
        return dict(execution_contract_version=2, stat_date_basis='draw',
                    admission_date_basis='decision')
    if 'admission_date_basis' in policy:
        raise ValueError('admission_date_basis 必须使用执行契约 2')
    result = {'execution_contract_version': 1} if 'execution_contract_version' in policy else {}
    if 'stat_date_basis' in policy:
        basis = policy['stat_date_basis']
        if not allow_legacy_bases or basis not in ('trigger', 'settlement'):
            raise ValueError('旧执行契约的 stat_date_basis 仅支持 trigger 或 settlement')
        result['stat_date_basis'] = basis
    return result


def _moment(value, label):
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
        except ValueError as exc:
            raise ValueError(label + ' 必须为带时区的 ISO 时间') from exc
    else:
        raise ValueError(label + ' 必须为带时区的 ISO 时间')
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(label + ' 必须包含时区')
    return parsed.astimezone(timezone.utc)


def _date(value, label):
    if not isinstance(value, str):
        raise ValueError(label + ' 必须为 YYYY-MM-DD 日期')
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(label + ' 必须为 YYYY-MM-DD 日期') from exc
    if parsed.isoformat() != value:
        raise ValueError(label + ' 必须为 YYYY-MM-DD 日期')
    return value


def _stamp(value):
    return value.isoformat().replace('+00:00', 'Z') if value is not None else None


def shanghai_day(value: str | datetime) -> str:
    return _moment(value, 'time').astimezone(SHANGHAI).date().isoformat()


def resolve_execution_dates(policy: dict, *, decision_at, start_day=None,
                            trigger_day=None, draw_open_at=None,
                            result_available_at=None, processed_at=None) -> dict:
    """Resolve independent admission, start and accounting dates.

    No current time is read here. For settlement callers, ``processed_at`` is
    required to check visibility and a missing availability timestamp is a wait.
    The known accounting day may be returned while waiting; only an empty
    ``reason`` permits settlement. Legacy callers retain their existing branches.
    """
    contract = normalize_execution_contract(policy)
    version = contract_version(policy)
    decision = _moment(decision_at, 'decision_at')
    admission_day = shanghai_day(decision)
    started = admission_day if start_day is None else _date(start_day, 'start_day')
    trigger = started if trigger_day is None else _date(trigger_day, 'trigger_day')
    if started > admission_day or trigger > admission_day:
        raise ValueError('开轮日期和触发日期不能晚于决策日期')
    draw = None if draw_open_at is None else _moment(draw_open_at, 'draw_open_at')
    available = None if result_available_at is None else _moment(result_available_at, 'result_available_at')
    processed = None if processed_at is None else _moment(processed_at, 'processed_at')
    if processed is not None and processed < decision:
        raise ValueError('processed_at 不能早于 decision_at')
    if draw is not None and draw < decision:
        raise ValueError('draw_open_at 不能早于 decision_at')
    if draw is not None and available is not None and available < draw:
        raise ValueError('result_available_at 不能早于 draw_open_at')
    if processed is not None and available is not None and available > processed:
        raise ValueError('result_available_at 尚未到达处理时刻')
    if processed is not None and draw is not None and draw > processed:
        raise ValueError('draw_open_at 尚未到达处理时刻')

    reason = ''
    if version == 2:
        accounting = shanghai_day(draw) if draw is not None else None
        if draw is None:
            reason = 'waiting_draw_time'
        elif processed is not None and available is None:
            reason = 'waiting_result_time'
    elif contract.get('stat_date_basis', 'trigger') == 'settlement':
        accounting = shanghai_day(processed) if processed is not None else None
        if processed is None:
            reason = 'waiting_processing_time'
    else:
        accounting = trigger
    return dict(admission_day=admission_day, start_day=started,
                accounting_day=accounting, draw_open_at=_stamp(draw),
                result_available_at=_stamp(available), reason=reason)
