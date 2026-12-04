"""有界配对观测事实；所有写入复用调用方连接，绝不提交业务事务。"""
from __future__ import annotations

import hashlib
import copy
import json
import logging
import math
import os
import re
import sqlite3
import sys
import time
from functools import wraps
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
# 单例实验/条件worker的启动标识仅用于证据连续性；不用于认证或跨进程互斥。
_PROCESS_EPOCH = hashlib.sha256(('%s:%s' % (os.getpid(), time.monotonic_ns())).encode()).hexdigest()
_OBSERVER_LANE = hashlib.sha256(os.path.basename(sys.argv[0]).encode()).hexdigest()[:12]
_UNPERSISTED_FAILURES = set()
_PROCESS_UNHEALTHY = False
_PROCESS_FAILURE_AT = None
_ERROR_LOG_TIMES = {}
RECOVERABLE_REASONS = ('capture_storage_error', 'observer_restarted', 'invalid_payload',
                       'event_conflict', 'missing_admission', 'admission_cutoff_unavailable',
                       'candidate_issue_unavailable')
# A gap is permanent evidence, but it must not disable subsequent collection.
CAPTURE_SQL = "(state IN ('pending','active','draining') OR (state='incomplete' AND stopped_at IS NULL AND incomplete_reason IN (" + ','.join("'"+r+"'" for r in RECOVERABLE_REASONS) + ')))'


def collecting(row, now):
    return bool(row and not row.get('stopped_at') and
                (row['state']=='active' or row['state']=='incomplete' and row['incomplete_reason'] in RECOVERABLE_REASONS) and
                row['started_at'] <= timestamp(now) < min(row['ends_at'],row['expires_at']))


def log_failure(exc, stage, *, session_id=None):
    """Bounded diagnostics without exception text, payloads, paths or credentials."""
    code=getattr(exc,'sqlite_errorname',None) or getattr(exc,'code',None) or type(exc).__name__
    code=str(code)
    if not re.fullmatch(r'[A-Za-z0-9_]{1,64}',code):code='unknown_error'
    key=(stage,code,session_id);now=time.monotonic()
    if now-_ERROR_LOG_TIMES.get(key,-60)<60:return
    if len(_ERROR_LOG_TIMES)>=64:_ERROR_LOG_TIMES.clear()
    _ERROR_LOG_TIMES[key]=now
    logging.getLogger(__name__).warning('observation_failure stage=%s code=%s session=%s',stage,code,session_id or 'unknown')


_TIMES = {
    'published_at', 'source_created_at', 'source_observed_at', 'source_available_at',
    'prediction_settled_at', 'decision_at', 'draw_open_at', 'result_available_at',
    'settled_at', 'executed_at', 'checked_at', 'stopped_at', 'first_observed_at',
    'processed_at', 'expires_at',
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
    'condition_matched', 'condition_evaluated', 'continuing', 'accepted', 'late', 'ignored', 'duplicate',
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
        'condition_value', 'condition_evaluated', 'continuing', 'accepted', 'planned_legs', 'stake_cents',
        'admission_day', 'funds', 'risk_day', 'stale', 'verified',
    },
    'admission': _COMMON | _TIMES | _ISSUES | {
        'signal_id', 'event_id', 'job_id', 'bet_value', 'condition_matched',
        'condition_value', 'condition_evaluated', 'continuing', 'accepted', 'planned_legs', 'stake_cents',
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
    'lab_hash', 'rule_hash', 'start_issue_no', 'initial_capital_cents', 'protocol_mode',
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


def _source_publication_time(value):
    # AITradingSimulator exports naive created_at/published_at as UTC. Match
    # the lab source adapter without weakening timestamps on public APIs.
    from pc28touzhu.services.rule_lab_source import _utc
    return timestamp(_utc(value))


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
        last_observed_at TEXT, last_issue_no TEXT, stopped_at TEXT,
        UNIQUE(user_id,request_id))''')
    columns={row[1] for row in conn.execute('PRAGMA table_info(execution_observation_sessions)')}
    if 'stopped_at' not in columns:conn.execute('ALTER TABLE execution_observation_sessions ADD COLUMN stopped_at TEXT')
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
    for name,column in (('observation_active_rule','rule_id'),('observation_active_experiment','experiment_id')):
        old=conn.execute('SELECT sql FROM sqlite_master WHERE type=\'index\' AND name=?',(name,)).fetchone()
        if old and 'incomplete_reason' not in old[0]:conn.execute('DROP INDEX '+name)
        conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS '+name+' ON execution_observation_sessions('+column+') WHERE '+CAPTURE_SQL)
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='auto_trigger_rules'").fetchone():
        conn.execute('''CREATE TABLE IF NOT EXISTS execution_trial_leases (
            rule_id INTEGER PRIMARY KEY REFERENCES auto_trigger_rules(id) ON DELETE CASCADE,
            user_id INTEGER NOT NULL,run_until TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)''')


def get_session(conn, session_id):
    return _row(conn.execute('SELECT * FROM execution_observation_sessions WHERE id=?', (session_id,)))


def trial_lease(conn, *, user_id, rule_id):
    return _row(conn.execute('SELECT * FROM execution_trial_leases WHERE user_id=? AND rule_id=?',(user_id,rule_id)))


def trial_verdict(conn, *, user_id, rule_id, now):
    """明确配置的截止是执行约束；与采集状态和执行契约版本无关。"""
    lease=trial_lease(conn,user_id=user_id,rule_id=rule_id)
    if not lease:return dict(allowed=True,reason='',run_until=None)
    at=timestamp(now if isinstance(now,str) else now.isoformat())
    return dict(allowed=at<lease['run_until'],reason='' if at<lease['run_until'] else 'trial_expired',run_until=lease['run_until'])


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
        elif key=='start_issue_no':
            result[key]=_payload_field('start_issue_no',item)
        elif key=='protocol_mode':
            if item not in ('legacy','announcement','delay','receipt_only'):raise ValueError('invalid_observation_protocol')
            result[key]=item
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
    if conn.execute('SELECT COUNT(*) FROM execution_observation_sessions WHERE '+CAPTURE_SQL).fetchone()[0] >= MAX_ACTIVE_SESSIONS:
        raise ValueError('observation_active_capacity')
    if conn.execute('SELECT 1 FROM execution_observation_sessions WHERE (rule_id=? OR experiment_id=?) AND '+CAPTURE_SQL,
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
        incomplete_reason=CASE WHEN incomplete_reason='' THEN ? ELSE incomplete_reason END,updated_at=?
        WHERE id=? AND (state!='incomplete' OR incomplete_reason='')""",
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
    conn.execute("UPDATE execution_observation_sessions SET state='stopped',stopped_at=COALESCE(stopped_at,?),updated_at=? WHERE id=? AND state IN ('pending','active','draining','incomplete')",
                 (now, now, session_id))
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
            if collecting(row,occurred_at):
                mark_incomplete(conn, session_id, 'missing_admission', now=observed_at)
                return dict(status='incomplete', reason='missing_admission')
            return dict(status='skipped', reason='unknown_admission')
    elif row.get('stopped_at') or (row['state']!='active' and not (row['state']=='incomplete' and row['incomplete_reason'] in RECOVERABLE_REASONS)):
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
        log_failure(exc,'append',session_id=session_id)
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


def _remember_failure(session_id=None):
    global _PROCESS_UNHEALTHY, _PROCESS_FAILURE_AT
    if session_id and len(_UNPERSISTED_FAILURES) < MAX_SESSIONS:
        _UNPERSISTED_FAILURES.add(session_id)
    else:
        # Remember which sessions could have missed this fact; future sessions
        # must not inherit an unrelated process-wide historical failure.
        _PROCESS_FAILURE_AT=timestamp(datetime.now(timezone.utc).isoformat())
        _PROCESS_UNHEALTHY = True


def _guard_observation(function):
    @wraps(function)
    def guarded(conn, *args, **kwargs):
        try:
            return function(conn, *args, **kwargs)
        except (sqlite3.Error, ValueError, TypeError, KeyError, OverflowError) as exc:
            log_failure(exc,function.__name__)
            # 捕获范围仅此观测函数，不包住任何原业务操作。
            now = datetime.now(timezone.utc).isoformat()
            try:
                sessions = conn.execute('SELECT id FROM execution_observation_sessions WHERE '+CAPTURE_SQL+' LIMIT ?',
                                        (MAX_ACTIVE_SESSIONS,)).fetchall()
                for row in sessions:
                    _remember_failure(row[0])
                    try:
                        mark_incomplete(conn, row[0], 'capture_storage_error', now=now)
                    except (sqlite3.Error, ValueError, TypeError):
                        pass
            except sqlite3.Error:
                _remember_failure()
            return None
    return guarded


def observe_repository(repository, function, **kwargs):
    """独立观察连接的进入与提交失败也不能改变原业务分支。"""
    if not hasattr(repository,'_connect'):return None
    try:
        with repository._connect() as conn:
            return function(conn,**kwargs)
    except (sqlite3.Error, ValueError, TypeError, KeyError, OverflowError) as exc:
        log_failure(exc,'repository_observation')
        _remember_failure()
        return None


def sessions_for(conn, *, side, rule_id=None, experiment_id=None, batch_id=None, source_id=None, metric=None):
    clauses = ['side=?']; args = [side]
    for field, value in (('rule_id',rule_id), ('experiment_id',experiment_id), ('batch_id',batch_id), ('metric',metric)):
        if value is not None:
            clauses.append(field+'=?'); args.append(value)
    if source_id is not None:
        clauses.append("json_extract(config_json,'$.source_id')=?"); args.append(source_id)
    # 已停止会话仍接收已冻结候选的迟到结果；全表最多64个元数据行。
    cursor = conn.execute('SELECT * FROM execution_observation_sessions WHERE '+' AND '.join(clauses)+' ORDER BY created_at,id LIMIT ?',
                          args+[MAX_SESSIONS])
    names = [column[0] for column in cursor.description]
    return [dict(zip(names,row)) for row in cursor]


@_guard_observation
def has_observation(conn, *, side, batch_id=None):
    if batch_id is None:
        return bool(conn.execute('SELECT 1 FROM execution_observation_sessions WHERE side=? LIMIT 1',(side,)).fetchone())
    return bool(conn.execute('SELECT 1 FROM execution_observation_sessions WHERE side=? AND batch_id=? LIMIT 1',(side,batch_id)).fetchone())


@_guard_observation
def record_fact(conn, *, side, issue_no, phase, observed_at, payload, occurred_at=None,
                identity=None, actor=None, **selection):
    """逻辑事实去重保留首次时刻；每次轮询的墙上时间不成为新事实。"""
    sessions = sessions_for(conn, side=side, **selection)
    for session in sessions:
        sid = session['id']
        if check_configuration(conn,session,now=observed_at) is not True:continue
        if (_PROCESS_UNHEALTHY and (_PROCESS_FAILURE_AT is None or session['created_at']<=_PROCESS_FAILURE_AT)) or sid in _UNPERSISTED_FAILURES:
            mark_incomplete(conn, sid, 'capture_storage_error', now=observed_at)
            session=get_session(conn,sid)
        if phase == 'admission' and payload.get('accepted') and (
                session['state']=='pending' or timestamp(occurred_at or payload.get('decision_at') or observed_at)<session['started_at']):
            mark_incomplete(conn, sid, 'initial_baseline_incomplete', now=observed_at)
            continue
        if actor and collecting(session,observed_at):
            # 只用于单例lab_worker/trigger_worker；source/dispatch/callback正常多进程不互相比较PID。
            observer_key = 'observer:'+actor+':'+_OBSERVER_LANE
            previous = conn.execute('SELECT payload_json FROM execution_observation_events WHERE session_id=? AND event_key=?',
                                    (sid,observer_key)).fetchone()
            if previous and json.loads(previous[0]).get('input_hash') != _PROCESS_EPOCH:
                restart_key=observer_key+':restart:'+_PROCESS_EPOCH
                if not conn.execute('SELECT 1 FROM execution_observation_events WHERE session_id=? AND event_key=?',(sid,restart_key)).fetchone():
                    mark_incomplete(conn,sid,'observer_restarted',now=observed_at)
                    status=append_event(conn,session_id=sid,event_key=restart_key,issue_no=str(issue_no),phase='integrity',
                        observed_at=observed_at,occurred_at=observed_at,payload={'reason':'observer_restarted','input_hash':_PROCESS_EPOCH})
                    if status.get('persisted') is False:_remember_failure(sid)
            elif not previous:
                status = append_event(conn,session_id=sid,event_key=observer_key,issue_no=str(issue_no),
                    phase='integrity',observed_at=observed_at,occurred_at=observed_at,
                    payload={'reason':'observer_started','input_hash':_PROCESS_EPOCH})
                if status.get('persisted') is False:_remember_failure(sid)
        session=get_session(conn,sid)
        if session['state']=='incomplete' and collecting(session,observed_at):
            resume_key='integrity:resumed:'+_PROCESS_EPOCH
            if not conn.execute('SELECT 1 FROM execution_observation_events WHERE session_id=? AND event_key=?',(sid,resume_key)).fetchone():
                status=append_event(conn,session_id=sid,event_key=resume_key,issue_no=str(issue_no),phase='integrity',
                    observed_at=observed_at,occurred_at=observed_at,
                    payload={'reason':'capture_resumed','complete':False,'start_issue_no':str(issue_no)})
                if status.get('persisted') is False:_remember_failure(sid)
        semantic = {key:value for key,value in payload.items() if key not in
                    {'decision_at','checked_at','source_observed_at','first_observed_at'}}
        key = phase+':'+(str(identity) if identity is not None else str(issue_no)+':'+digest(semantic))
        if conn.execute('SELECT 1 FROM execution_observation_events WHERE session_id=? AND event_key=?', (sid,key)).fetchone():
            continue
        status = append_event(conn,session_id=sid,event_key=key,issue_no=str(issue_no),phase=phase,
            observed_at=observed_at,occurred_at=occurred_at or payload.get('decision_at') or observed_at,payload=payload)
        if status.get('persisted') is False:_remember_failure(sid)


def _json(value, default=None):
    return json.loads(value) if value else ({} if default is None else default)


def configuration_fingerprint(conn, session):
    """只从本侧实际表读取语义并摘要；不读取另一个库、不保存秘密。"""
    if session['side']=='lab':
        row=_row(conn.execute('''SELECT b.predictor_id,b.metric,b.stake_cents,b.mode,b.risk_policy_json,
            b.staking_policy_json,e.condition_json,e.settlement_rule_id,e.settlement_snapshot_json
            FROM lab_batches b JOIN lab_experiments e ON e.batch_id=b.id
            WHERE b.id=? AND e.id=? AND b.user_id=?''',
            (session['batch_id'],session['experiment_id'],session['user_id'])))
        if not row:raise ValueError('observation_lab_missing')
        for key in tuple(row):
            if key.endswith('_json'):row[key]=_json(row[key])
        return digest(row)
    rule=_row(conn.execute('SELECT * FROM auto_trigger_rules WHERE id=? AND user_id=?',(session['rule_id'],session['user_id'])))
    sub=_row(conn.execute('SELECT * FROM user_subscriptions WHERE id=? AND user_id=?',(session['subscription_id'],session['user_id'])))
    route=_row(conn.execute('SELECT * FROM auto_trigger_rule_routes WHERE id=? AND rule_id=?',(session['route_id'],session['rule_id'])))
    if not rule or not sub or not route:raise ValueError('observation_rule_missing')
    rule_fields=('scope_mode','subscription_ids_json','condition_mode','conditions_json','guard_groups_json',
        'action_json','daily_risk_control_json','cooldown_issues','trigger_mode','schedule_json','cycle_policy_json')
    route_fields=('delivery_target_id','status','risk_mode','risk_control_json','route_risk_mode','route_risk_control_json',
        'subscription_risk_mode','subscription_risk_control_json','settlement_mode','settlement_policy_json',
        'staking_mode','staking_policy_json','play_filter_mode','play_filter_json','template_mode','template_id')
    normalized=lambda row,fields:{key:_json(row.get(key)) if key.endswith('_json') else row.get(key) for key in fields}
    source=_row(conn.execute('SELECT source_type,config_json FROM signal_sources WHERE id=?',(sub['source_id'],)))
    target=_row(conn.execute('SELECT * FROM delivery_targets WHERE id=?',(route['delivery_target_id'],)))
    if not source or not target:raise ValueError('observation_source_or_target_missing')
    from pc28touzhu.services.rule_lab_auto_trigger import _source_identity
    identity=_source_identity(dict(source_type=source['source_type'],config=_json(source['config_json']),status='active'))
    target_identity={key:target.get(key) for key in ('id','executor_type','target_key','telegram_account_id','dispatch_mode','template_id','betting_protocol_json')}
    if target.get('telegram_account_id'):
        account=_row(conn.execute('SELECT session_path FROM telegram_accounts WHERE id=?',(target['telegram_account_id'],)))
        target_identity['account_fingerprint']=digest(account or {})
    template_id=route.get('template_id') if route.get('template_mode')=='override' else target.get('template_id')
    template=_row(conn.execute('SELECT template_text,config_json FROM message_templates WHERE id=?',(template_id,))) if template_id else None
    return digest(dict(rule=normalized(rule,rule_fields),route=normalized(route,route_fields),
        subscription=dict(source_id=sub['source_id'],strategy=_json(sub['strategy_json'])),
        source_identity=identity,target_fingerprint=digest(target_identity),template_fingerprint=digest(template)))


@_guard_observation
def check_configuration(conn, session, *, now):
    config=_json(session['config_json'])
    expected=config.get(session['side']+'_hash')
    if not expected:return True
    actual=configuration_fingerprint(conn,session)
    if actual!=expected:
        mark_incomplete(conn,session['id'],'configuration_changed',now=now)
        # Stop this definition even when an earlier recoverable gap is the
        # first retained reason. Restoring configuration cannot erase drift.
        conn.execute('UPDATE execution_observation_sessions SET stopped_at=COALESCE(stopped_at,?) WHERE id=?',
                     (timestamp(now),session['id']))
        return False
    return True


def risk_snapshot(value):
    value = dict(value or {})
    result = {key:value[key] for key in _DAY_FIELDS if key in value and value[key] is not None}
    if value.get('stopped_reason') is not None:result['stop_reason']=value['stopped_reason']
    if 'bet_count' in value:result['settled_count']=value['bet_count']
    elif all(key in value for key in ('financial_hit_count','financial_miss_count','financial_refund_count')):
        result['settled_count']=sum(value[key] for key in ('financial_hit_count','financial_miss_count','financial_refund_count'))
    elif 'settled_event_count' in value:result['settled_count']=value['settled_event_count']
    return result


def funds_snapshot(value):
    value = dict(value or {})
    result={key:value[key] for key in _FUNDS_FIELDS if key in value and value[key] is not None}
    if 'balance_cents' in result and 'reserved_cents' in result:
        result['available_cents']=result['balance_cents']-result['reserved_cents']
    return result


@_guard_observation
def record_lab_candidates(conn, batch_id, candidates, *, now):
    for candidate in candidates:
        day=_moment(now).astimezone(timezone(timedelta(hours=8))).date().isoformat()
        current=conn.execute('SELECT state_json FROM lab_risk_days WHERE experiment_id=? AND stat_date=?',
                             (candidate['experiment_id'],day)).fetchone()
        payload={**candidate['payload'],'risk_day':risk_snapshot(_json(current[0]) if current else {})}
        record_fact(conn,side='lab',batch_id=batch_id,experiment_id=candidate['experiment_id'],
            issue_no=candidate['issue_no'],phase='candidate',observed_at=now,
            payload=payload,actor='lab_worker')


@_guard_observation
def record_lab_admission(conn, *, batch, decision, accepted, reason, now, day=None, funds=None):
    metric=batch['metric']
    if metric not in ('big_small','odd_even'):return
    amount=decision['stake_cents']
    payload=dict(metric=metric,accepted=accepted,reason=reason,bet_value=decision['bet_value'],
        stake_cents=amount if accepted else 0,
        planned_legs=[dict(metric=metric,bet_value=decision['bet_value'],stake_cents=amount)] if accepted else [],
        decision_at=decision['decided_at'],feature_issue_no=decision.get('feature_issue_no'),
        condition_matched=decision.get('condition_matched'),condition_evaluated=True,
        condition_value=decision.get('condition_value'),admission_day=decision.get('risk_date'),
        funds=funds_snapshot(funds),risk_day=risk_snapshot(day))
    record_fact(conn,side='lab',batch_id=batch['id'],experiment_id=decision['experiment_id'],
        issue_no=decision['issue_no'],phase='admission',observed_at=now,payload=payload,
        identity='accepted:'+str(decision['issue_no']) if accepted else None)


@_guard_observation
def record_lab_settlement(conn, *, batch, pending, outcome, now, day=None, funds=None, closed=None):
    if batch['metric'] not in ('big_small','odd_even'):return
    risk=risk_snapshot(day)
    reason=risk.get('stop_reason') or (closed or {}).get('stop_reason') or ''
    payload=dict(metric=batch['metric'],status=outcome['status'],result_type=outcome.get('result_type'),
        net_cents=outcome.get('net_cents'),stake_cents=pending['stake_cents'],
        admission_day=pending['risk_date'],accounting_day=_moment(outcome['settled_at']).astimezone(timezone(timedelta(hours=8))).date().isoformat(),
        settled_at=outcome['settled_at'],draw_open_at=outcome.get('draw_open_at'),
        result_available_at=outcome.get('result_available_at') or outcome.get('available_at'),
        processed_at=outcome.get('processed_at') or now,risk_day=risk,funds=funds_snapshot(funds),
        stop_reason=reason,stop_scope='day' if risk.get('stop_reason') else 'round' if reason else '',
        refund_reason=outcome.get('refund_reason') or '',skip_reason=outcome.get('skip_reason') or '')
    record_fact(conn,side='lab',batch_id=batch['id'],experiment_id=outcome['experiment_id'],
        issue_no=outcome['issue_no'],phase='settlement',observed_at=now,occurred_at=outcome.get('processed_at') or now,payload=payload,
        identity=str(outcome['issue_no'])+':'+outcome['status'])


@_guard_observation
def record_source(conn, *, source_id, signal_id, issue_no, metric, bet_value, published_at, observed_at):
    if metric not in ('big_small','odd_even'):return
    if not sessions_for(conn,side='rule',source_id=source_id,metric=metric):return
    payload=dict(metric=metric,source_id=source_id,signal_id=signal_id,bet_value=bet_value,
        published_at=_source_publication_time(published_at),source_observed_at=observed_at,reason='source_observed')
    payload['input_hash']=digest({key:payload[key] for key in ('metric','source_id','bet_value','published_at')})
    record_fact(conn,side='rule',source_id=source_id,metric=metric,issue_no=issue_no,phase='candidate',
                observed_at=observed_at,payload=payload,identity='source:'+str(signal_id))


def _day_snapshot(conn, session, day):
    row = _row(conn.execute('SELECT * FROM auto_trigger_risk_days WHERE rule_id=? AND route_id=0 AND stat_date=?',
                           (session['rule_id'],day)))
    return risk_snapshot(row)


def _funding_snapshot(conn, session, repository):
    if repository is None:return {}
    route=_row(conn.execute('SELECT staking_mode,staking_policy_json FROM auto_trigger_rule_routes WHERE id=?',(session['route_id'],)))
    sub=_row(conn.execute('SELECT strategy_json FROM user_subscriptions WHERE id=?',(session['subscription_id'],)))
    if not route or not sub:return {}
    policy=(json.loads(route['staking_policy_json'] or '{}') if route['staking_mode']=='override'
            else json.loads(sub['strategy_json'] or '{}').get('staking_policy',{}))
    limits=policy.get('execution_limits') or {}
    if not limits:return {}
    unit=copy.copy(repository);unit._transaction_connection=conn
    ledger=unit.get_auto_trigger_execution_funding_ledger(user_id=session['user_id'],rule_id=session['rule_id'],
        subscription_id=session['subscription_id'],route_id=session['route_id'],
        initial_capital_cents=round(limits['initial_capital']*100))
    return dict(balance_cents=ledger['initial_capital_cents']+ledger['settled_net_cents'],
                reserved_cents=ledger['reserved_cents'],available_cents=ledger['available_cents'])


@_guard_observation
def record_rule_candidate(conn, *, rule, subscription, performance, reason, now, draw_clock=None, matched=None):
    sessions = sessions_for(conn,side='rule',rule_id=rule['id'])
    if not sessions:return
    performance=performance or {};clock=draw_clock or {}
    latest=str(performance.get('latest_settled_issue') or clock.get('latest_issue_no') or '')
    source_id=subscription['source_id']
    for session in sessions:
        signal=_row(conn.execute('SELECT id,issue_no,bet_value,published_at FROM normalized_signals WHERE source_id=? AND bet_type=? ORDER BY id DESC LIMIT 1',
                                 (source_id,session['metric'])))
        issue=str(int(latest)+1) if latest.isdigit() else signal['issue_no'] if signal else ''
        if not issue.isdigit():
            mark_incomplete(conn,session['id'],'candidate_issue_unavailable',now=now);continue
        condition=next((c for c in rule.get('conditions',[]) if c.get('metric')==session['metric']),{})
        kind=condition.get('type');metric_stats=performance.get('metrics',{}).get(session['metric'],{})
        from pc28touzhu.domain.prediction_streak import prediction_streak_count
        value=(prediction_streak_count(metric_stats.get('streaks',{}).get('current_'+str(kind))) if kind in ('miss_streak','hit_streak')
               else 1 if kind=='always' else None)
        safe_reason=reason if isinstance(reason,str) and _CODE.fullmatch(reason) else 'evaluation_failed'
        payload=dict(metric=session['metric'],source_id=source_id,reason=safe_reason,condition_value=value if matched is not None else None,
                     condition_matched=matched,condition_evaluated=matched is not None,
                     continuing=safe_reason in ('route_has_open_run','subscription_has_open_run'),
                     decision_at=now,feature_issue_no=latest if latest.isdigit() else None)
        day=_moment(now).astimezone(timezone(timedelta(hours=8))).date().isoformat()
        payload['risk_day']=_day_snapshot(conn,session,day)
        if signal and signal['issue_no']==issue:
            payload.update(signal_id=signal['id'],bet_value=signal['bet_value'],published_at=_source_publication_time(signal['published_at']))
        record_fact(conn,side='rule',rule_id=rule['id'],experiment_id=session['experiment_id'],issue_no=issue,
                    phase='candidate',observed_at=now,payload=payload,actor='trigger_worker')


@_guard_observation
def record_dispatch(conn, *, signal_id, result, now, draw_clock=None, subscription_id=None, auto_trigger_context=None, funding_repository=None):
    if not conn.execute("SELECT 1 FROM execution_observation_sessions WHERE side='rule' LIMIT 1").fetchone():return
    signal=_row(conn.execute('SELECT * FROM normalized_signals WHERE id=?',(signal_id,)))
    if not signal or signal['bet_type'] not in ('big_small','odd_even'):return
    for session in sessions_for(conn,side='rule',source_id=signal['source_id'],metric=signal['bet_type']):
        event=_row(conn.execute('SELECT * FROM subscription_progression_events WHERE signal_id=? AND auto_trigger_rule_id=? AND subscription_id=? AND auto_trigger_route_id=? ORDER BY id LIMIT 1',
                               (signal_id,session['rule_id'],session['subscription_id'],session['route_id'])))
        latest=str((draw_clock or {}).get('latest_issue_no') or '')
        if event:
            snapshot=json.loads(event['execution_snapshot_json'] or '{}')
            at=snapshot.get('decision_at') or event['created_at']
            amount=round(event['stake_amount']*100)
            payload=dict(metric=signal['bet_type'],signal_id=signal_id,event_id=event['id'],accepted=True,
                reason='execution_admitted',bet_value=signal['bet_value'],stake_cents=amount,
                planned_legs=[dict(metric=signal['bet_type'],bet_value=signal['bet_value'],stake_cents=amount)],
                decision_at=at,feature_issue_no=latest if latest.isdigit() else None,
                admission_day=event['admission_stat_date'],risk_day=_day_snapshot(conn,session,event['admission_stat_date']))
            payload['funds']=_funding_snapshot(conn,session,funding_repository)
            record_fact(conn,side='rule',rule_id=session['rule_id'],issue_no=signal['issue_no'],phase='admission',
                        observed_at=now,occurred_at=at,payload=payload,identity='event:'+str(event['id']))
            if not latest.isdigit():mark_incomplete(conn,session['id'],'admission_cutoff_unavailable',now=now)
        else:
            skipped=[r for r in result.get('skipped_routes',[]) if r.get('route_id')==session['route_id']]
            context=auto_trigger_context or {}
            explicitly_selected=(context.get('rule_id')==session['rule_id'] and subscription_id==session['subscription_id'])
            if not skipped and not explicitly_selected:continue
            reason=next((r.get('reason') for r in skipped if r.get('reason')),result.get('skip_reason') or 'not_dispatched')
            if not isinstance(reason,str) or not _CODE.fullmatch(reason):reason='not_dispatched'
            payload=dict(metric=signal['bet_type'],signal_id=signal_id,accepted=False,reason=reason,
                         bet_value=signal['bet_value'],decision_at=now,
                         feature_issue_no=latest if latest.isdigit() else None)
            day=_moment(now).astimezone(timezone(timedelta(hours=8))).date().isoformat()
            payload['risk_day']=_day_snapshot(conn,session,day)
            record_fact(conn,side='rule',rule_id=session['rule_id'],issue_no=signal['issue_no'],phase='admission',
                        observed_at=now,payload=payload)


@_guard_observation
def record_delivery(conn, *, job_id, now, identity, reported_status=None, executed_at=None, ignored=False, attempt_no=None):
    if not conn.execute("SELECT 1 FROM execution_observation_sessions WHERE side='rule' LIMIT 1").fetchone():return
    row=_row(conn.execute('''SELECT j.id,j.signal_id,j.progression_event_id,j.status,j.acceptance_status,j.betting_protocol_json,j.expire_at,
        e.auto_trigger_rule_id,e.issue_no FROM execution_jobs j JOIN subscription_progression_events e ON e.id=j.progression_event_id WHERE j.id=?''',(job_id,)))
    if not row or not row['auto_trigger_rule_id']:return
    protocol=json.loads(row['betting_protocol_json'] or '{}').get('mode','legacy')
    acceptance='unknown' if protocol=='legacy' else row['acceptance_status'] or 'unknown'
    payload=dict(job_id=job_id,event_id=row['progression_event_id'],signal_id=row['signal_id'],
                 transport_status=row['status'],acceptance_status=acceptance,protocol_mode=protocol,
                 reported_status=reported_status or row['status'],effective_status=row['status'],
                 ignored=ignored,late=timestamp(now)>=timestamp(row['expire_at']),
                 executed_at=executed_at or now,expires_at=row['expire_at'])
    if attempt_no is not None:payload['attempt_no']=int(attempt_no)
    record_fact(conn,side='rule',rule_id=row['auto_trigger_rule_id'],issue_no=row['issue_no'],phase='delivery',
                observed_at=now,occurred_at=executed_at or now,payload=payload,identity=str(identity))


@_guard_observation
def record_settlement(conn, *, event_id, now, funding_repository=None):
    if not conn.execute("SELECT 1 FROM execution_observation_sessions WHERE side='rule' LIMIT 1").fetchone():return
    event=_row(conn.execute('SELECT * FROM subscription_progression_events WHERE id=?',(event_id,)))
    if not event or not event['auto_trigger_rule_id'] or event['execution_contract_version']!=2:return
    if event['status'] not in ('settled','void','reset'):return
    for session in sessions_for(conn,side='rule',rule_id=event['auto_trigger_rule_id']):
        day=event['accounting_stat_date']
        risk=_day_snapshot(conn,session,day)
        context=json.loads(event['result_context_json'] or '{}')
        runtime=None
        if event['auto_trigger_runtime_run_id']:
            runtime=_row(conn.execute('SELECT * FROM auto_trigger_route_subscription_runtime_runs WHERE id=?',
                                     (event['auto_trigger_runtime_run_id'],)))
        reason=risk.get('stop_reason') or ((runtime or {}).get('end_reason') if (runtime or {}).get('status')=='closed' else '') or ''
        if not _CODE.fullmatch(reason):reason=''
        payload=dict(event_id=event_id,status=event['status'],result_type=event['resolved_result_type'],
                     net_cents=round(event['net_delta']*100),stake_cents=round(event['stake_amount']*100),
                     admission_day=event['admission_stat_date'],accounting_day=day or None,
                     draw_open_at=event['draw_open_at'],result_available_at=event['result_available_at'],
                     settled_at=event['settled_at'],risk_day=risk,stop_reason=reason,
                     stop_scope='day' if risk.get('stop_reason') else 'round' if reason else '')
        payload['funds']=_funding_snapshot(conn,session,funding_repository)
        record_fact(conn,side='rule',rule_id=session['rule_id'],issue_no=event['issue_no'],phase='settlement',
                    observed_at=now,occurred_at=event['settled_at'] or now,payload=payload,
                    identity='event:'+str(event_id)+':'+event['status'])


@_guard_observation
def record_report(conn, *, members, now, reported_status, executed_at, attempt_no, funding_repository=None):
    if not has_observation(conn,side='rule'):return
    for member in members:
        attempt=conn.execute('SELECT id FROM execution_attempts WHERE job_id=? ORDER BY id DESC LIMIT 1',(member,)).fetchone()
        if not attempt:continue
        record_delivery(conn,job_id=member,now=now,identity='attempt:'+str(attempt[0]),
                        reported_status=reported_status,executed_at=executed_at,attempt_no=attempt_no)
        event=conn.execute('SELECT progression_event_id FROM execution_jobs WHERE id=?',(member,)).fetchone()
        if event and event[0]:record_settlement(conn,event_id=event[0],now=now,funding_repository=funding_repository)


def maintenance(conn, *, now):
    savepoint=False
    try:
        if conn.execute('SELECT 1 FROM execution_observation_sessions LIMIT 1').fetchone():
            _begin(conn)
            conn.execute('SAVEPOINT observation_maintenance');savepoint=True
            result=prune(conn,now=now,limit=500)
            conn.execute('RELEASE observation_maintenance')
            return result
        return dict(deleted_events=0,deleted_sessions=0)
    except (sqlite3.Error,ValueError,TypeError) as exc:
        # No business fact is being captured here. Cleanup retries next tick;
        # even a storage error must not poison every observation in the process.
        log_failure(exc,'maintenance')
        if savepoint:
            try:
                conn.execute('ROLLBACK TO observation_maintenance')
                conn.execute('RELEASE observation_maintenance')
            except sqlite3.Error:pass
        return None
