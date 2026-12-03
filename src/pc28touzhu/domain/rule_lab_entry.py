"""Pure opening gates. These settings never create a scheduled task."""
from __future__ import annotations

import copy
import re
from datetime import datetime, timedelta, timezone

SHANGHAI = timezone(timedelta(hours=8))
UTC = timezone.utc


def uses_entry_timing(policy):
    """Explicit v2 entry opts single plays in; absent preserves old replay."""
    return bool(policy) and (policy.get('play_type') == 'kill_group' or 'entry' in policy)


def validate_decision_timing(decision, prediction):
    """Tie an internal opening event to its frozen source metadata."""
    event = decision.get('entry_event')
    if not prediction or not isinstance(event, dict):
        raise ValueError('决策缺少冻结预测或可用时刻与开轮依据')
    if not event.get('allowed'):
        return
    published = prediction.get('external_fetched_at') or prediction['created_at']
    available = max(moment(prediction['created_at']), moment(published))
    if (prediction.get('timing_invalid') or prediction.get('timing_conflict') or
            moment(event['published_at']) != moment(published) or moment(event['available_at']) != available or
            event['decided_at'] != decision['decided_at'] or event['entry_date'] != decision['risk_date']):
        raise ValueError('决策时间与冻结信号或配额日期不一致')


def moment(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('信号和决策时间必须包含时区')
    return parsed.astimezone(UTC)


def stamp(value):
    return value.astimezone(UTC).isoformat().replace('+00:00', 'Z')


def normalize_entry(value):
    if value is None:
        return {'enabled': False}
    allowed = {'enabled', 'windows', 'weekdays', 'allow_pre_window_signal', 'signal_max_age_seconds',
               'receive_delay_seconds', 'max_starts_per_window', 'max_starts_per_day'}
    if type(value) is not dict or set(value)-allowed or type(value.get('enabled')) is not bool:
        raise ValueError('开轮时段配置无效')
    if not value['enabled']:
        if set(value) != {'enabled'}:
            raise ValueError('未启用开轮时段时不能混入时段参数')
        return {'enabled': False}
    result = dict(enabled=True, weekdays=list(range(1, 8)), allow_pre_window_signal=False,
                  signal_max_age_seconds=300, receive_delay_seconds=0,
                  max_starts_per_window=1, max_starts_per_day=0)
    result.update(value)
    if type(result['allow_pre_window_signal']) is not bool:
        raise ValueError('允许时段前信号必须为开关')
    for field, lower, upper in (('signal_max_age_seconds', 1, 86400), ('receive_delay_seconds', 0, 3600),
                               ('max_starts_per_window', 0, 1000), ('max_starts_per_day', 0, 1000)):
        number = result[field]
        if type(number) is not int or not lower <= number <= upper:
            raise ValueError('开轮参数%s须为%s到%s的整数' % (field, lower, upper))
    weekdays = result['weekdays']
    if (not isinstance(weekdays, list) or not weekdays or len(weekdays) > 7 or
            any(type(day) is not int or not 1 <= day <= 7 for day in weekdays) or len(set(weekdays)) != len(weekdays)):
        raise ValueError('请选择一至七个不同的有效星期')
    result['weekdays'] = sorted(weekdays)
    windows = result.get('windows')
    if not isinstance(windows, list) or not 1 <= len(windows) <= 24:
        raise ValueError('请填写一至二十四个开轮时段')
    normalized = []
    for window in windows:
        if type(window) is not dict or set(window) != {'start', 'end'}:
            raise ValueError('时段须包含开始和结束时间')
        start, end = window['start'], window['end']
        if (not isinstance(start, str) or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d', start) or
                not isinstance(end, str) or not (end == '24:00' or re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d', end)) or
                start >= end):
            raise ValueError('时段须为有效HH:MM且结束晚于开始，跨午夜请拆分')
        normalized.append(dict(start=start, end=end))
    normalized.sort(key=lambda window: (window['start'], window['end']))
    if any(left['end'] > right['start'] for left, right in zip(normalized, normalized[1:])):
        raise ValueError('开轮时段不能重叠或重复')
    result['windows'] = normalized
    return result


def _bounds(day, window):
    def at(hm):
        h, m = map(int, hm.split(':'))
        return day+timedelta(hours=h, minutes=m)
    return at(window['start']), at(window['end'])


def _window_key(window):
    return window['start']+'-'+window['end']


def execution_opportunities(prediction, history, *, issue_no, entry=None, earliest=None):
    """Bounded v2 observations, forecasting solely from the preceding draw.

    Source rows may already contain later outcomes during replay. Their contents
    are not observations until both the draw and publication times have passed.
    """
    previous = next((row for row in history if int(row['issue_no']) == int(issue_no)-1), None)
    if (not previous or not previous.get('open_at') or not previous.get('draw_available_at') or
            previous.get('draw_conflict') or previous.get('conflict')):
        return dict(target_open_at=None, opportunities=[], reason='unknown_previous_draw')
    if not prediction or prediction.get('timing_invalid') or prediction.get('timing_conflict'):
        return dict(target_open_at=None, opportunities=[], reason='invalid_prediction_time')
    entry=entry or {'enabled':False}
    opened=moment(previous['open_at'])+timedelta(seconds=210)
    deadline=opened-timedelta(seconds=40)
    published=max(moment(prediction['created_at']),moment(prediction.get('external_fetched_at') or prediction['created_at']))
    observed=max(moment(previous['open_at']),moment(previous['draw_available_at']))
    begin=max(published,observed)+timedelta(seconds=entry.get('receive_delay_seconds',0))
    if earliest:begin=max(begin,moment(earliest))
    points={begin}
    # A condition can become evaluable when a preceding result or prediction
    # becomes visible, even though the current prediction has not changed.
    for row in history:
        for field in ('open_at','draw_available_at','prediction_created_at','prediction_settled_at','prediction_external_fetched_at'):
            if row.get(field):points.add(moment(row[field]))
    day=begin.astimezone(SHANGHAI).replace(hour=0,minute=0,second=0,microsecond=0)
    while day<=deadline:
        points.add(day)
        if entry.get('enabled') and day.isoweekday() in entry['weekdays']:
            points.update(_bounds(day,window)[0] for window in entry['windows'])
        day+=timedelta(days=1)
    return dict(target_open_at=stamp(opened),opportunities=[stamp(at) for at in sorted(points) if begin<=at<=deadline],reason='')


def entry_candidate(config, prediction, *, target_open_at, starting, previous_available_at=None, earliest=None):
    """First possible simulated decision, using only already available facts.

    The previous period's result is an explicit lower bound. If its metadata is
    absent, the existing 210-second PC28 cadence supplies only a time floor,
    never a made-up result. Actual history completeness remains a worker check.
    """
    opened = moment(target_open_at)
    try:
        created = moment(prediction['created_at'])
        fetched = moment(prediction['external_fetched_at']) if prediction.get('external_fetched_at') else None
    except (ValueError, TypeError, KeyError):
        return dict(allowed=False, reason='unknown_prediction_time')
    available = max(created, fetched) if fetched is not None else created
    published = fetched if fetched is not None else created
    delay = timedelta(seconds=config.get('receive_delay_seconds', 0))
    previous = moment(previous_available_at) if previous_available_at else opened-timedelta(seconds=210)
    candidate = max(available, previous, opened-timedelta(seconds=210))+delay
    if earliest:
        candidate = max(candidate, moment(earliest))
    if candidate > opened-timedelta(seconds=40):
        return dict(allowed=False, reason='window_too_short')

    def event(when, window=None):
        return dict(allowed=True, reason='', decided_at=stamp(when), target_open_at=stamp(opened),
                    published_at=stamp(published), available_at=stamp(available),
                    entry_date=when.astimezone(SHANGHAI).date().isoformat(),
                    window_key=_window_key(window) if window else None)

    if not starting or not config.get('enabled'):
        return event(candidate)
    day = candidate.astimezone(SHANGHAI).replace(hour=0, minute=0, second=0, microsecond=0)
    reason = 'outside_schedule_window'
    while day <= opened:
        if day.isoweekday() in config['weekdays']:
            for window in config['windows']:
                begin, end = _bounds(day, window)
                when = max(candidate, begin)
                if when >= end or when >= opened:
                    continue
                if not config['allow_pre_window_signal'] and published < begin:
                    reason = 'schedule_signal_before_window'
                    continue
                if (when-published).total_seconds() > config['signal_max_age_seconds']:
                    reason = 'schedule_signal_stale'
                    continue
                if when > opened-timedelta(seconds=40):
                    reason = 'window_too_short'
                    continue
                return event(when, window)
        day += timedelta(days=1)
    return dict(allowed=False, reason=reason)


def admit_entry(config, runtime, event, *, starting, commit=False):
    """Validate the chosen event; quota changes happen with paid reservation."""
    state = copy.deepcopy(runtime)
    result = dict(allowed=True, reason='', runtime=state)
    if not event.get('allowed'):
        return dict(result, allowed=False, reason=event.get('reason') or 'outside_schedule_window')
    at = moment(event['decided_at'])
    if (at > moment(event['target_open_at'])-timedelta(seconds=40) or
            at < moment(event['available_at'])+timedelta(seconds=config.get('receive_delay_seconds', 0))):
        raise ValueError('开轮决策早于信号可用或晚于封盘时间')
    if not starting or not config.get('enabled'):
        return result
    local = at.astimezone(SHANGHAI)
    day = local.date().isoformat()
    if day != event['entry_date']:
        raise ValueError('开轮配额日期与决策时间不一致')
    if state.get('day') and day < state['day']:
        raise ValueError('开轮事件不能倒退到已处理的日期')
    window = next((w for w in config['windows'] if _window_key(w) == event.get('window_key')), None)
    if window is None or local.isoweekday() not in config['weekdays']:
        return dict(result, allowed=False, reason='outside_schedule_window')
    begin, end = _bounds(local.replace(hour=0, minute=0, second=0, microsecond=0), window)
    if not begin <= local < end:
        return dict(result, allowed=False, reason='outside_schedule_window')
    published = moment(event['published_at'])
    if not config['allow_pre_window_signal'] and published < begin:
        return dict(result, allowed=False, reason='schedule_signal_before_window')
    if (at-published).total_seconds() > config['signal_max_age_seconds']:
        return dict(result, allowed=False, reason='schedule_signal_stale')
    current = state if state.get('day') == day else dict(day=day, starts=0, windows={})
    if config['max_starts_per_day'] and current['starts'] >= config['max_starts_per_day']:
        return dict(result, allowed=False, reason='schedule_day_limit')
    key = event['window_key']
    if config['max_starts_per_window'] and current['windows'].get(key, 0) >= config['max_starts_per_window']:
        return dict(result, allowed=False, reason='schedule_window_limit')
    if commit:
        current['starts'] += 1
        current['windows'][key] = current['windows'].get(key, 0)+1
        result['runtime'] = current
    return result
