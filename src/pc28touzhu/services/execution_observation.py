"""有界配对观测事实；所有写入复用调用方连接，绝不提交业务事务。"""
from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from uuid import UUID


MAX_ROWS = 25_000
MAX_BYTES = 32 * 1024 * 1024
MAX_PAYLOAD_BYTES = 8192
MAX_SESSIONS = 64
MAX_ACTIVE_SESSIONS = 4
RETENTION_DAYS = 7
PREPARATION_SECONDS = 60
STATES = ('pending', 'active', 'draining', 'completed', 'stopped', 'incomplete')
PHASES = ('candidate', 'admission', 'delivery', 'settlement', 'coverage', 'integrity')
_CODE = re.compile(r'[a-z][a-z0-9_]{0,95}\Z')
_KEY = re.compile(r'[A-Za-z0-9_.:-]{1,160}\Z')
_HASH = re.compile(r'[a-f0-9]{64}\Z')

_TIMES = {
    'published_at', 'source_created_at', 'source_observed_at', 'source_available_at',
    'prediction_settled_at', 'decision_at', 'draw_open_at', 'result_available_at',
    'settled_at', 'executed_at', 'checked_at', 'stopped_at', 'first_observed_at',
}
_COUNTS = {
    'source_id', 'predictor_id', 'signal_id', 'event_id', 'job_id', 'attempt_no',
    'round_no', 'settled_count', 'hit_count', 'miss_count', 'refund_count',
    'financial_settled_count', 'financial_hit_count', 'financial_miss_count',
    'financial_refund_count', 'pending_count', 'reserved_count', 'round_count',
    'candidate_count', 'gap_count', 'revision', 'max_bets', 'max_rounds',
}
_MONEY = {
    'stake_cents', 'net_cents', 'profit_cents', 'loss_cents', 'balance_cents',
    'reserved_cents', 'available_cents', 'initial_bankroll_cents',
    'financial_net_cents', 'financial_profit_cents', 'financial_loss_cents',
    'round_net_cents', 'day_net_cents', 'bankroll_cents', 'budget_cents',
}
_BOOLS = {
    'condition_matched', 'continuing', 'accepted', 'late', 'ignored', 'duplicate',
    'direction_hit', 'complete', 'stale', 'verified', 'waiting', 'enabled',
}
_CODES = {
    'reason', 'stop_reason', 'stop_scope', 'status', 'state', 'result_type',
    'transport_status', 'acceptance_status', 'reported_status', 'effective_status',
    'refund_reason', 'skip_reason', 'protocol_mode', 'failure_stage',
}
_DAYS = {'admission_day', 'accounting_day', 'stat_date'}
_ISSUES = {'feature_issue_no', 'latest_issue_no', 'start_issue_no', 'end_issue_no'}
_HASHES = {'input_hash', 'config_hash', 'source_hash'}
_COMMON = {'metric', 'reason', 'input_hash', 'config_hash', 'source_hash'}
_PHASE_FIELDS = {
    'candidate': _COMMON | _TIMES | _ISSUES | {
        'source_id', 'predictor_id', 'signal_id', 'bet_value', 'condition_matched',
        'condition_value', 'continuing', 'accepted', 'planned_legs', 'stake_cents',
        'admission_day', 'funds', 'risk_day', 'stale', 'verified',
    },
    'admission': _COMMON | _TIMES | _ISSUES | {
        'signal_id', 'event_id', 'job_id', 'bet_value', 'condition_matched',
        'condition_value', 'continuing', 'accepted', 'planned_legs', 'stake_cents',
        'admission_day', 'funds', 'risk_day', 'round_no', 'stop_reason', 'stop_scope',
    },
    'delivery': _COMMON | _TIMES | {
        'signal_id', 'event_id', 'job_id', 'attempt_no', 'transport_status',
        'acceptance_status', 'reported_status', 'effective_status', 'protocol_mode',
        'late', 'ignored', 'duplicate', 'failure_stage', 'accepted',
    },
    'settlement': _COMMON | _TIMES | _ISSUES | {
        'signal_id', 'event_id', 'job_id', 'status', 'result_type', 'direction_hit',
        'net_cents', 'stake_cents', 'admission_day', 'accounting_day', 'funds',
        'risk_day', 'round_no', 'stop_reason', 'stop_scope', 'refund_reason',
        'skip_reason', 'late', 'ignored', 'duplicate', 'waiting',
    },
    'coverage': _COMMON | _TIMES | _ISSUES | {
        'complete', 'candidate_count', 'gap_count', 'status',
    },
    'integrity': _COMMON | _TIMES | _ISSUES | {'complete', 'status'},
}
_FUNDS_FIELDS = _MONEY | {'state', 'pending_count', 'round_no'}
_DAY_FIELDS = _MONEY | _COUNTS | _DAYS | {'status', 'stopped_at', 'stop_reason', 'enabled'}
_CONFIG_FIELDS = {
    'metric', 'stake_cents', 'execution_contract_version', 'predictor_id', 'source_id',
    'target_id', 'source_identity_hash', 'target_identity_hash', 'condition_hash',
    'risk_hash', 'staking_hash', 'settlement_hash', 'subscription_hash',
    'condition', 'risk', 'odds',
}
_CONDITION_FIELDS = {'type', 'metric', 'operator', 'threshold', 'window_size', 'bet_value'}
_RISK_FIELDS = {
    'round_profit_target_cents', 'round_loss_limit_cents', 'round_max_bets',
    'day_profit_target_cents', 'day_loss_limit_cents', 'day_max_bets', 'day_max_rounds',
    'gate_threshold', 'gate_min_settled_count', 'cooldown_issues',
}


def timestamp(value):
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError('invalid_observation_time')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('observation_time_requires_timezone')
    # 固定微秒精度才能安全使用SQLite时间索引与文本比较。
    return parsed.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def _moment(value):
    return datetime.fromisoformat(timestamp(value).replace('Z', '+00:00'))


def _dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(_dump(value).encode('utf-8')).hexdigest()


def _row(cursor):
    value = cursor.fetchone()
    if value is None:
        return None
    return dict(zip((item[0] for item in cursor.description), value))


def _begin(conn):
    # 最外层SAVEPOINT的RELEASE会提交；显式BEGIN确保本模块从不偷偷提交。
    if not conn.in_transaction:
        conn.execute('BEGIN IMMEDIATE')


def initialize(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS execution_observation_sessions (
        id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, batch_id INTEGER NOT NULL,
        experiment_id INTEGER NOT NULL, rule_id INTEGER NOT NULL,
        subscription_id INTEGER NOT NULL, route_id INTEGER NOT NULL,
        metric TEXT NOT NULL CHECK(metric IN ('big_small','odd_even')),
        side TEXT NOT NULL CHECK(side IN ('lab','rule')),
        request_id TEXT NOT NULL, request_hash TEXT NOT NULL,
        config_hash TEXT NOT NULL, source_hash TEXT NOT NULL, config_json TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','active','draining','completed','stopped','incomplete')),
        started_at TEXT NOT NULL, ends_at TEXT NOT NULL, expires_at TEXT NOT NULL,
        prepared_until TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        incomplete_reason TEXT NOT NULL DEFAULT '',
        row_count INTEGER NOT NULL DEFAULT 0 CHECK(row_count>=0),
        byte_count INTEGER NOT NULL DEFAULT 0 CHECK(byte_count>=0),
        last_observed_at TEXT, last_issue_no TEXT,
        UNIQUE(user_id,request_id))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS execution_observation_events (
        id INTEGER PRIMARY KEY, session_id TEXT NOT NULL REFERENCES execution_observation_sessions(id),
        event_key TEXT NOT NULL, issue_no TEXT NOT NULL,
        phase TEXT NOT NULL CHECK(phase IN ('candidate','admission','delivery','settlement','coverage','integrity')),
        observed_at TEXT NOT NULL, occurred_at TEXT NOT NULL,
        payload_json TEXT NOT NULL, payload_bytes INTEGER NOT NULL CHECK(payload_bytes>=0),
        created_at TEXT NOT NULL, expires_at TEXT NOT NULL,
        UNIQUE(session_id,event_key))''')
    conn.execute('CREATE INDEX IF NOT EXISTS observation_events_issue ON execution_observation_events(session_id,issue_no,id)')
    conn.execute('CREATE INDEX IF NOT EXISTS observation_events_expiry ON execution_observation_events(expires_at,id)')
    conn.execute('CREATE INDEX IF NOT EXISTS observation_sessions_rule ON execution_observation_sessions(rule_id,state)')
    conn.execute('CREATE INDEX IF NOT EXISTS observation_sessions_experiment ON execution_observation_sessions(experiment_id,state)')
    conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS observation_active_rule ON execution_observation_sessions(rule_id) '
                 "WHERE state IN ('pending','active','draining')")
    conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS observation_active_experiment ON execution_observation_sessions(experiment_id) '
                 "WHERE state IN ('pending','active','draining')")


def get_session(conn, session_id):
    return _row(conn.execute('SELECT * FROM execution_observation_sessions WHERE id=?', (session_id,)))


def _integer(value, *, minimum=0):
    if type(value) is not int or not minimum <= value <= 2**63 - 1:
        raise ValueError('invalid_observation_integer')
    return value


def _number(value):
    if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > 2**53:
        raise ValueError('invalid_observation_number')
    return value


def _code(value, *, empty=True):
    if empty and value == '':
        return value
    if not isinstance(value, str) or not _CODE.fullmatch(value):
        raise ValueError('invalid_observation_code')
    return value


def _metric(value):
    if value not in ('big_small', 'odd_even'):
        raise ValueError('unsupported_observation_metric')
    return value


def _bet(value):
    if value not in ('大', '小', '单', '双', None):
        raise ValueError('invalid_observation_bet_value')
    return value


def _config(value):
    if not isinstance(value, dict) or set(value) - _CONFIG_FIELDS:
        raise ValueError('invalid_observation_config')
    result = {}
    for key, item in value.items():
        if key == 'metric':
            result[key] = _metric(item)
        elif key == 'execution_contract_version':
            if type(item) is not int or item != 2:
                raise ValueError('invalid_observation_contract')
            result[key] = item
        elif key.endswith('_hash'):
            if not isinstance(item, str) or not _HASH.fullmatch(item):
                raise ValueError('invalid_observation_hash')
            result[key] = item
        elif key == 'condition':
            if not isinstance(item, dict) or set(item) - _CONDITION_FIELDS:
                raise ValueError('invalid_observation_condition')
            result[key] = {}
            for field, data in item.items():
                if data is None:
                    result[key][field] = None
                elif field in ('threshold', 'window_size'):
                    result[key][field] = _number(data)
                elif field == 'metric':
                    result[key][field] = _metric(data)
                elif field == 'bet_value':
                    result[key][field] = _bet(data)
                else:
                    result[key][field] = _code(data, empty=False)
        elif key == 'risk':
            if not isinstance(item, dict) or set(item) - _RISK_FIELDS:
                raise ValueError('invalid_observation_risk')
            result[key] = {field: _number(data) for field, data in item.items()}
        elif key == 'odds':
            if not isinstance(item, dict) or set(item) - {'hit_multiplier', 'refund_multiplier'}:
                raise ValueError('invalid_observation_odds')
            result[key] = {field: _number(data) for field, data in item.items()}
        else:
            result[key] = _integer(item)
    return result


def prepare_session(conn, *, session_id, user_id, batch_id, experiment_id, rule_id,
                    subscription_id, route_id, metric, side, request_id, request_hash,
                    config_hash, source_hash, config, started_at, ends_at, now):
    if not isinstance(session_id, str) or str(UUID(session_id)) != session_id:
        raise ValueError('invalid_observation_id')
    ids = dict(user_id=user_id, batch_id=batch_id, experiment_id=experiment_id, rule_id=rule_id,
               subscription_id=subscription_id, route_id=route_id)
    for value in ids.values():
        _integer(value, minimum=1)
    _metric(metric)
    if side not in ('lab', 'rule') or not isinstance(request_id, str) or not _KEY.fullmatch(request_id) or len(request_id) > 96:
        raise ValueError('invalid_observation_identity')
    for value in (request_hash, config_hash, source_hash):
        if not isinstance(value, str) or not _HASH.fullmatch(value):
            raise ValueError('invalid_observation_hash')
    config_json = _dump(_config(config))
    if len(config_json.encode('utf-8')) > MAX_PAYLOAD_BYTES:
        raise ValueError('observation_config_too_large')
    started_at, ends_at, now = (timestamp(value) for value in (started_at, ends_at, now))
    length = (_moment(ends_at) - _moment(started_at)).total_seconds()
    if not 86400 <= length <= 7 * 86400:
        raise ValueError('invalid_observation_duration')
    values = dict(id=session_id, **ids, metric=metric, side=side, request_id=request_id,
                  request_hash=request_hash, config_hash=config_hash, source_hash=source_hash,
                  config_json=config_json, started_at=started_at, ends_at=ends_at)
    _begin(conn)
    existing = get_session(conn, session_id)
    if existing:
        if any(existing[key] != value for key, value in values.items()):
            raise ValueError('observation_request_conflict')
        return existing
    if _moment(started_at) < _moment(now):
        raise ValueError('observation_start_in_past')
    if conn.execute('SELECT 1 FROM execution_observation_sessions WHERE user_id=? AND request_id=?',
                    (user_id, request_id)).fetchone():
        raise ValueError('observation_request_conflict')
    if conn.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0] >= MAX_SESSIONS:
        raise ValueError('observation_session_capacity')
    if conn.execute("SELECT COUNT(*) FROM execution_observation_sessions WHERE state IN ('pending','active','draining')").fetchone()[0] >= MAX_ACTIVE_SESSIONS:
        raise ValueError('observation_active_capacity')
    if conn.execute("SELECT 1 FROM execution_observation_sessions WHERE (rule_id=? OR experiment_id=?) AND state IN ('pending','active','draining')",
                    (rule_id, experiment_id)).fetchone():
        raise ValueError('observation_pair_already_active')
    values.update(state='pending', expires_at=timestamp((_moment(ends_at) + timedelta(days=RETENTION_DAYS)).isoformat()),
                  prepared_until=timestamp((_moment(now) + timedelta(seconds=PREPARATION_SECONDS)).isoformat()),
                  created_at=now, updated_at=now)
    fields = tuple(values)
    conn.execute('INSERT INTO execution_observation_sessions (' + ','.join(fields) + ') VALUES (' +
                 ','.join('?' for _ in fields) + ')', tuple(values[key] for key in fields))
    return get_session(conn, session_id)


def mark_incomplete(conn, session_id, reason, *, now):
    reason, now = _code(reason, empty=False), timestamp(now)
    _begin(conn)
    conn.execute("""UPDATE execution_observation_sessions SET state='incomplete',
        incomplete_reason=CASE WHEN incomplete_reason='' THEN ? ELSE incomplete_reason END,updated_at=? WHERE id=?""",
                 (reason, now, session_id))
    return get_session(conn, session_id)


def activate_session(conn, session_id, *, now):
    now = timestamp(now)
    _begin(conn)
    row = get_session(conn, session_id)
    if not row:
        raise ValueError('observation_session_not_found')
    if row['state'] != 'pending':
        return row
    if now >= row['prepared_until']:
        return mark_incomplete(conn, session_id, 'preparation_expired', now=now)
    conn.execute("UPDATE execution_observation_sessions SET state='active',updated_at=? WHERE id=? AND state='pending'",
                 (now, session_id))
    return get_session(conn, session_id)


def stop_session(conn, session_id, *, now):
    now = timestamp(now)
    _begin(conn)
    row = get_session(conn, session_id)
    if not row:
        raise ValueError('observation_session_not_found')
    conn.execute("UPDATE execution_observation_sessions SET state='stopped',updated_at=? WHERE id=? AND state IN ('pending','active','draining')",
                 (now, session_id))
    return get_session(conn, session_id)


def _payload_field(key, value):
    if value is None:
        return None
    if key in _TIMES:
        return timestamp(value)
    if key in _COUNTS:
        return _integer(value)
    if key in _MONEY:
        return _integer(value, minimum=-(2**63) + 1)
    if key in _BOOLS:
        if type(value) is not bool:
            raise ValueError('invalid_observation_boolean')
        return value
    if key in _CODES:
        return _code(value)
    if key in _DAYS:
        if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
            raise ValueError('invalid_observation_day')
        return value
    if key in _ISSUES:
        if not isinstance(value, str) or not value.isascii() or not value.isdigit() or not 0 < int(value) < 2**63:
            raise ValueError('invalid_observation_issue')
        return value
    if key in _HASHES:
        if not isinstance(value, str) or not _HASH.fullmatch(value):
            raise ValueError('invalid_observation_hash')
        return value
    if key == 'metric':
        return _metric(value)
    if key == 'bet_value':
        return _bet(value)
    if key == 'condition_value':
        return _number(value)
    if key == 'planned_legs':
        if not isinstance(value, list) or len(value) > 16:
            raise ValueError('invalid_observation_legs')
        result = []
        for leg in value:
            if not isinstance(leg, dict) or set(leg) != {'metric', 'bet_value', 'stake_cents'}:
                raise ValueError('invalid_observation_leg')
            result.append(dict(metric=_metric(leg['metric']), bet_value=_bet(leg['bet_value']),
                               stake_cents=_integer(leg['stake_cents'], minimum=1)))
        return result
    if key in ('funds', 'risk_day'):
        fields = _FUNDS_FIELDS if key == 'funds' else _DAY_FIELDS
        if not isinstance(value, dict) or set(value) - fields:
            raise ValueError('invalid_observation_snapshot')
        return {field: _payload_field(field, item) for field, item in value.items()}
    raise ValueError('invalid_observation_field')


def _payload(phase, value):
    if phase not in _PHASE_FIELDS or not isinstance(value, dict) or set(value) - _PHASE_FIELDS[phase]:
        raise ValueError('invalid_observation_payload')
    return {key: _payload_field(key, item) for key, item in value.items()}


def _append(conn, *, session_id, event_key, issue_no, phase, observed_at, occurred_at, payload):
    row = get_session(conn, session_id)
    if not row:
        return dict(status='skipped', reason='session_not_found')
    if row['state'] == 'pending':
        return dict(status='skipped', reason='session_not_active')
    observed_at, occurred_at = timestamp(observed_at), timestamp(occurred_at)
    if observed_at >= row['expires_at']:
        mark_incomplete(conn, session_id, 'evidence_expired', now=observed_at)
        return dict(status='incomplete', reason='evidence_expired')
    if observed_at < row['started_at']:
        return dict(status='skipped', reason='session_not_started')
    if not isinstance(event_key, str) or not _KEY.fullmatch(event_key):
        raise ValueError('invalid_observation_key')
    _payload_field('latest_issue_no', issue_no)
    content = _dump(_payload(phase, payload))
    size = len(content.encode('utf-8'))
    if size > MAX_PAYLOAD_BYTES:
        mark_incomplete(conn, session_id, 'payload_budget_reached', now=observed_at)
        return dict(status='incomplete', reason='payload_budget_reached')
    existing = _row(conn.execute('SELECT * FROM execution_observation_events WHERE session_id=? AND event_key=?',
                                 (session_id, event_key)))
    if existing:
        # 相同事实重试不移动首次观察时间，也不重复占用预算。
        if any(existing[key] != value for key, value in dict(issue_no=issue_no, phase=phase,
                                                             occurred_at=occurred_at, payload_json=content).items()):
            mark_incomplete(conn, session_id, 'event_conflict', now=observed_at)
            return dict(status='incomplete', reason='event_conflict')
        return dict(status='duplicate', event_id=existing['id'])
    if phase in ('delivery', 'settlement'):
        known = conn.execute("SELECT 1 FROM execution_observation_events WHERE session_id=? AND issue_no=? AND phase='admission' AND json_extract(payload_json,'$.accepted')=1 LIMIT 1",
                             (session_id, issue_no)).fetchone()
        if not known:
            if row['state'] == 'active' and row['started_at'] <= occurred_at < row['ends_at']:
                mark_incomplete(conn, session_id, 'missing_admission', now=observed_at)
                return dict(status='incomplete', reason='missing_admission')
            return dict(status='skipped', reason='unknown_admission')
    elif row['state'] != 'active':
        return dict(status='skipped', reason='session_not_active')
    elif observed_at >= row['ends_at']:
        conn.execute("UPDATE execution_observation_sessions SET state='draining',updated_at=? WHERE id=? AND state='active'",
                     (observed_at, session_id))
        return dict(status='skipped', reason='session_window_ended')
    totals = conn.execute('SELECT COALESCE(SUM(row_count),0),COALESCE(SUM(byte_count),0) FROM execution_observation_sessions').fetchone()
    reason = ('row_budget_reached' if totals[0] >= MAX_ROWS else
              'byte_budget_reached' if totals[1] + size > MAX_BYTES else '')
    if reason:
        mark_incomplete(conn, session_id, reason, now=observed_at)
        return dict(status='incomplete', reason=reason)
    cursor = conn.execute('''INSERT INTO execution_observation_events
        (session_id,event_key,issue_no,phase,observed_at,occurred_at,payload_json,payload_bytes,created_at,expires_at)
        VALUES(?,?,?,?,?,?,?,?,?,?)''',
        (session_id, event_key, issue_no, phase, observed_at, occurred_at, content, size, observed_at, row['expires_at']))
    conn.execute('''UPDATE execution_observation_sessions SET row_count=row_count+1,byte_count=byte_count+?,
        last_observed_at=CASE WHEN last_observed_at IS NULL OR last_observed_at<? THEN ? ELSE last_observed_at END,
        last_issue_no=CASE WHEN last_issue_no IS NULL OR CAST(last_issue_no AS INTEGER)<? THEN ? ELSE last_issue_no END,
        updated_at=? WHERE id=?''',
        (size, observed_at, observed_at, int(issue_no), issue_no, observed_at, session_id))
    return dict(status='inserted', event_id=cursor.lastrowid)


def append_event(conn, *, session_id, event_key, issue_no, phase, observed_at, occurred_at, payload):
    """只隔离观测错误；业务调用方的异常和事务提交仍由调用方处理。"""
    started = False
    try:
        _begin(conn)
        conn.execute('SAVEPOINT observation_append')
        started = True
        result = _append(conn, session_id=session_id, event_key=event_key, issue_no=issue_no,
                         phase=phase, observed_at=observed_at, occurred_at=occurred_at, payload=payload)
        conn.execute('RELEASE observation_append')
        return result
    except (sqlite3.Error, ValueError, TypeError, OverflowError) as exc:
        reason = 'capture_storage_error' if isinstance(exc, sqlite3.Error) else 'invalid_payload'
        if started:
            try:
                conn.execute('ROLLBACK TO observation_append')
                conn.execute('RELEASE observation_append')
            except sqlite3.Error:
                # SQLite整体I/O故障可能已终止事务；不重新提交或回滚业务。
                pass
        try:
            mark_incomplete(conn, session_id, reason, now=observed_at)
        except (sqlite3.Error, ValueError, TypeError, OverflowError):
            # 调用方必须保留该不健康结果；不可根据缺失记录宣称通过。
            return dict(status='incomplete', reason=reason, persisted=False)
        return dict(status='incomplete', reason=reason)


def prune(conn, *, now, limit=500):
    now = timestamp(now)
    limit = _integer(limit, minimum=1)
    limit = min(500, limit)
    _begin(conn)
    rows = conn.execute('SELECT id,session_id,payload_bytes FROM execution_observation_events WHERE expires_at<=? ORDER BY expires_at,id LIMIT ?',
                        (now, limit)).fetchall()
    changes = {}
    for event_id, session_id, size in rows:
        values = changes.setdefault(session_id, [0, 0])
        values[0] += 1
        values[1] += size
    if rows:
        conn.executemany('DELETE FROM execution_observation_events WHERE id=?', [(row[0],) for row in rows])
    for session_id, (count, size) in changes.items():
        mark_incomplete(conn, session_id, 'evidence_expired', now=now)
        conn.execute('UPDATE execution_observation_sessions SET row_count=row_count-?,byte_count=byte_count-? WHERE id=?',
                     (count, size, session_id))
    # 元数据也有固定上限，只清理事件已清空且已过期的会话。
    deleted = conn.execute('''DELETE FROM execution_observation_sessions WHERE id IN (
        SELECT id FROM execution_observation_sessions WHERE expires_at<=? AND row_count=0
        AND NOT EXISTS(SELECT 1 FROM execution_observation_events e WHERE e.session_id=execution_observation_sessions.id)
        ORDER BY expires_at,id LIMIT ?)''', (now, limit)).rowcount
    conn.execute("UPDATE execution_observation_sessions SET state='incomplete',incomplete_reason='preparation_expired',updated_at=? WHERE state='pending' AND prepared_until<=?",
                 (now, now))
    return dict(deleted_events=len(rows), deleted_sessions=deleted)
