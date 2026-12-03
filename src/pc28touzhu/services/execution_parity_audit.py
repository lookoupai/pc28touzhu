"""Bounded local evidence; never initializes databases, schedules, or sends."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from contextlib import ExitStack, contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

MAX_ROWS = 50_000
MAX_BYTES = 64 * 1024 * 1024
FIELDS = ('issue_no', 'metric', 'bet_value', 'planned_legs', 'accepted', 'decision_at', 'feature_issue_no', 'stake_cents',
          'admission_day', 'accounting_day', 'net_cents', 'stop_scope', 'stop_reason')


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
        separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def timestamp(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('evidence_time_requires_timezone')
    return parsed.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


class Incomplete(ValueError):
    pass


class EvidenceWriter:
    def __init__(self, output, *, max_rows=MAX_ROWS, max_bytes=MAX_BYTES):
        if type(max_rows) is not int or not 1 <= max_rows <= MAX_ROWS:
            raise ValueError('invalid_row_budget')
        if type(max_bytes) is not int or not 1024 <= max_bytes <= MAX_BYTES:
            raise ValueError('invalid_byte_budget')
        self.path = Path(output)
        self.path.mkdir(mode=0o700)  # Existing output is never overwritten.
        self.stream = (self.path / 'trace.jsonl').open('x', encoding='utf-8')
        self.rows = self.bytes = 0
        self.max_rows, self.max_bytes = max_rows, max_bytes
        self.hash = hashlib.sha256()

    def emit(self, value):
        encoded = (json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)+'\n').encode()
        if self.rows >= self.max_rows or self.bytes + len(encoded) > self.max_bytes - 1024:
            raise Incomplete('trace_budget_reached')
        self.stream.write(encoded.decode())
        self.rows += 1
        self.bytes += len(encoded)
        self.hash.update(encoded)

    def finish(self, summary):
        self.stream.close()
        summary = dict(summary, rows=self.rows, trace_bytes=self.bytes, trace_sha256=self.hash.hexdigest())
        # Summary has fixed bounded fields; detailed differences live in JSONL.
        content = json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2)+'\n'
        if len(content.encode()) > 1024:
            raise ValueError('summary_budget_exceeded')
        (self.path/'summary.json').write_text(content, encoding='utf-8')
        return summary


def canonical(row):
    if set(FIELDS)-set(row):
        raise Incomplete('missing_decision_fields')
    value = {key: row[key] for key in FIELDS}
    issue = str(value['issue_no'])
    if not issue.isascii() or not issue.isdigit() or int(issue) <= 0:
        raise Incomplete('invalid_issue')
    value['issue_no'] = issue
    if value['metric'] not in ('big_small','odd_even','combo','kill_group','double_group'):
        raise Incomplete('invalid_metric')
    if (type(value['accepted']) is not bool or type(value['stake_cents']) is not int
            or value['stake_cents'] < 0):
        raise Incomplete('invalid_decision')
    if value['net_cents'] is not None and type(value['net_cents']) is not int:
        raise Incomplete('invalid_money')
    try:
        if value['decision_at']:
            value['decision_at'] = timestamp(value['decision_at'])
        elif value['accepted']:
            raise ValueError('missing_decision_time')
        for key in ('admission_day', 'accounting_day'):
            if value[key] and date.fromisoformat(value[key]).isoformat() != value[key]:
                raise ValueError('invalid_day')
    except (ValueError, TypeError) as exc:
        raise Incomplete('invalid_time') from exc
    if value['accepted'] and (not value['accounting_day'] or value['net_cents'] is None):
        raise Incomplete('unsettled_decision')
    if value['accepted'] and (not value['admission_day'] or not value['stake_cents']):
        raise Incomplete('invalid_admission')
    if value['accepted'] and (not isinstance(value['bet_value'],str) or not value['bet_value']):
        raise Incomplete('missing_bet_direction')
    legs = value['planned_legs']
    if not isinstance(legs,list) or len(legs)>16 or value['accepted'] and not legs:
        raise Incomplete('missing_planned_legs')
    normalized=[]
    for leg in legs:
        if (not isinstance(leg,dict) or set(leg)!={'metric','bet_value','stake_cents'}
                or leg['metric'] not in ('big_small','odd_even','combo')
                or not isinstance(leg['bet_value'],str) or not leg['bet_value']
                or type(leg['stake_cents']) is not int or leg['stake_cents']<=0):
            raise Incomplete('invalid_planned_leg')
        normalized.append(dict(leg))
    value['planned_legs']=sorted(normalized,key=lambda leg:(leg['metric'],leg['bet_value'],leg['stake_cents']))
    if sum(leg['stake_cents'] for leg in legs)!=value['stake_cents']:
        raise Incomplete('planned_legs_amount_mismatch')
    if not value['accepted'] and (value['stake_cents'] or value['net_cents'] is not None):
        raise Incomplete('rejected_decision_has_money')
    if value['feature_issue_no'] is not None:
        value['feature_issue_no'] = str(value['feature_issue_no'])
        if not value['feature_issue_no'].isdigit() or not 0 < int(value['feature_issue_no']) < int(issue):
            raise Incomplete('invalid_condition_cutoff')
    elif value['accepted']:
        raise Incomplete('missing_condition_cutoff')
    return value


def compare_traces(left, right, output, *, metadata=None, max_rows=MAX_ROWS, max_bytes=MAX_BYTES):
    """Compare actual ordered observations, retaining the first concrete difference."""
    writer = EvidenceWriter(output, max_rows=max_rows, max_bytes=max_bytes)
    meta = metadata or {}
    difference = None
    differences = candidates = 0
    prior = [0, 0]
    prior_times = [None, None]
    first_time = None
    status, reason = 'pass', ''
    try:
        writer.emit(dict(kind='metadata', evidence_kind=meta.get('evidence_kind', 'offline'),
            input_hash=meta.get('input_hash', ''), config_hash=meta.get('config_hash', ''),
            metric=meta.get('metric', ''), start=meta.get('start'), end=meta.get('end')))
        a, b = iter(left), iter(right)
        while True:
            l, r = next(a, None), next(b, None)
            if l is None and r is None:
                break
            values = [canonical(row) if row is not None else None for row in (l, r)]
            for index, row in enumerate(values):
                if row is not None:
                    key = int(row['issue_no'])
                    if key <= prior[index]:
                        raise Incomplete('duplicate_or_unordered_issue')
                    prior[index] = key
                    if row['decision_at']:
                        at = datetime.fromisoformat(row['decision_at'].replace('Z','+00:00'))
                        if prior_times[index] is not None and at < prior_times[index]:
                            raise Incomplete('unordered_decision_time')
                        prior_times[index] = at
                        first_time = min(first_time, at) if first_time else at
                        if (at-first_time).total_seconds() > 7*86400:
                            raise Incomplete('seven_day_budget_reached')
            fields = list(FIELDS) if None in values else [key for key in FIELDS if values[0][key] != values[1][key]]
            writer.emit(dict(kind='comparison', left=values[0], right=values[1], differences=fields))
            candidates += 1
            if fields:
                differences += 1
                if difference is None:
                    difference = dict(row=candidates, issue_no=(values[0] or values[1])['issue_no'], fields=fields)
        if not candidates:
            raise Incomplete('no_candidate_evidence')
        if first_time is None:
            raise Incomplete('no_timed_decision_evidence')
        if differences:
            status = 'different'
    except (Incomplete, ValueError, TypeError, OSError) as exc:
        status, reason = 'incomplete', str(exc)[:100]
    result = dict(status=status, reason=reason, candidate_count=candidates, difference_count=differences,
        first_difference=difference, evidence_kind=meta.get('evidence_kind', 'offline'), online_shadow='pending')
    return writer.finish(result)


def read_trace(path):
    """Stream a bounded canonical JSONL input; never load an arbitrary-size file."""
    path = Path(path)
    if path.stat().st_size > MAX_BYTES:
        raise Incomplete('input_byte_budget_reached')
    with path.open(encoding='utf-8') as stream:
        lines = 0
        while True:
            line = stream.readline(65537)
            if not line:
                return
            lines += 1
            if lines > MAX_ROWS or len(line.encode()) > 65536:
                raise Incomplete('input_row_budget_reached')
            value = json.loads(line)
            if not isinstance(value, dict):
                raise Incomplete('invalid_trace_row')
            yield value


def shadow_readiness(*, evidence_kind, started_at, ended_at, midnight_count, candidates_by_metric,
                     difference_count, complete):
    """The offline seven-day fixture never satisfies the production observation gate."""
    elapsed = (datetime.fromisoformat(timestamp(ended_at).replace('Z','+00:00'))-
               datetime.fromisoformat(timestamp(started_at).replace('Z','+00:00'))).total_seconds()
    checks = dict(production=evidence_kind == 'production_shadow', duration=elapsed >= 72*3600,
        midnights=type(midnight_count) is int and midnight_count >= 3,
        samples=all(type(candidates_by_metric.get(metric)) is int and candidates_by_metric[metric] >= 1000
                    for metric in ('big_small', 'odd_even')),
        zero_differences=type(difference_count) is int and difference_count == 0, complete=complete is True)
    return dict(ready=all(checks.values()), checks=checks)


@contextmanager
def readonly(path):
    database = Path(path).resolve(strict=True)
    if not database.is_file():
        raise ValueError('input_is_not_a_database')
    connection = sqlite3.connect(database.as_uri()+'?mode=ro', uri=True, timeout=.25)
    connection.row_factory = sqlite3.Row
    deadline = time.monotonic()+30
    try:
        connection.execute('PRAGMA query_only=ON')
        connection.execute('PRAGMA cache_size=-2048')
        connection.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        connection.execute('BEGIN')
        yield connection
    finally:
        connection.close()


def capture(*, platform_db, lab_db, source_db, user_id, rule_id, experiment_id,
            start_date, end_date, output, max_rows=MAX_ROWS, max_bytes=MAX_BYTES):
    """Capture explicitly selected stored facts. Deleted lab history is incomplete.

    This intentionally does not manufacture a historical comparison from a new
    replay. Each input database has one read-only snapshot; no credentials or raw
    execution configuration are exported.
    """
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if not 0 <= (end-start).days < 7:
        raise ValueError('capture_requires_one_to_seven_days')
    if any(type(value) is not int or value <= 0 for value in (user_id, rule_id, experiment_id)):
        raise ValueError('invalid_owner_or_selection')
    writer = EvidenceWriter(output, max_rows=max_rows, max_bytes=max_bytes)
    status, reason = 'incomplete', 'stored_capture_requires_decision_comparison'
    counts = {'lab_terminal':0, 'expected_lab_terminal':0}
    try:
        with ExitStack() as stack:
            platform, lab, source = [stack.enter_context(readonly(path)) for path in (platform_db, lab_db, source_db)]
            rule = platform.execute('''SELECT id,substr(daily_risk_control_json,1,65537) AS daily_risk_control_json,
                                    substr(conditions_json,1,65537) AS conditions_json FROM auto_trigger_rules WHERE id=? AND user_id=?''',
                                    (rule_id,user_id)).fetchone()
            experiment = lab.execute('''SELECT e.id,e.batch_id,substr(e.condition_json,1,65537) AS condition_json,
                substr(e.settlement_snapshot_json,1,65537) AS settlement_snapshot_json,
                b.predictor_id,b.metric,b.stake_cents,substr(b.risk_policy_json,1,65537) AS risk_policy_json,
                substr(b.staking_policy_json,1,65537) AS staking_policy_json
                FROM lab_experiments e JOIN lab_batches b ON b.id=e.batch_id WHERE e.id=? AND b.user_id=?''',
                (experiment_id,user_id)).fetchone()
            if rule is None or experiment is None:
                raise Incomplete('selection_not_owned_or_missing')
            if any(isinstance(value,str) and len(value)>65536 for row in (rule,experiment) for value in row):
                raise Incomplete('oversized_configuration')
            control = json.loads(rule['daily_risk_control_json'])
            risk = json.loads(experiment['risk_policy_json'])
            writer.emit(dict(kind='selection', rule_id=rule_id, experiment_id=experiment_id,
                predictor_id=experiment['predictor_id'], metric=experiment['metric'],
                rule_contract=control.get('execution_contract_version',1), lab_contract=risk.get('execution_contract_version',1),
                config_hash=digest([dict(rule),dict(experiment)]), start_date=start_date,end_date=end_date,
                snapshot_scope='one_read_transaction_per_database'))
            condition = json.loads(experiment['condition_json'])
            writer.emit(dict(kind='condition', **{key:condition[key] for key in
                ('type','metric','operator','threshold','window_size','prediction_value') if key in condition}))
            if control.get('execution_contract_version',1) != 2 or risk.get('execution_contract_version',1) != 2:
                reason = 'legacy_contract_requires_new_replay'
            def emit_query(connection, kind, sql, params=()):
                # Bound fetched rows as well as output, and stop immediately at the first limit.
                remaining = max_rows - writer.rows
                cursor = connection.execute(sql+' LIMIT ?', (*params,remaining+1))
                for row in cursor:
                    value = dict(row)
                    for key in ('reason','skip_reason','stopped_reason'):
                        if key in value and value[key] and not re.fullmatch(r'[a-z][a-z0-9_]{0,79}',value[key]):
                            value[key]='unstructured_reason_omitted'
                    writer.emit(dict(kind=kind, **value))
                    yield value
            days = list(emit_query(lab,'lab_day','''SELECT stat_date,settled_count,hit_count,miss_count,
                refund_count,net_cents FROM lab_daily WHERE experiment_id=? AND stat_date BETWEEN ? AND ? ORDER BY stat_date''',
                (experiment_id,start_date,end_date)))
            counts['expected_lab_terminal'] = sum(row['settled_count'] for row in days)
            for row in emit_query(lab,'lab_decision','''SELECT issue_no,bet_value,stake_cents,decided_at,
                feature_issue_no,risk_date,status,settled_at,result_type,net_cents,skip_reason
                FROM lab_decisions WHERE experiment_id=? AND (risk_date BETWEEN ? AND ? OR substr(settled_at,1,10) BETWEEN ? AND ?)
                ORDER BY issue_key''', (experiment_id,start_date,end_date,start_date,end_date)):
                counts['lab_terminal'] += row['status']=='settled'
            for _ in emit_query(platform,'runtime_event','''SELECT e.id,e.issue_no,e.leg_key,e.stake_amount,e.status,
                e.resolved_result_type,e.net_delta,e.execution_contract_version,e.admission_stat_date,e.accounting_stat_date,
                e.draw_open_at,e.result_available_at,e.risk_group_id,e.auto_trigger_route_id,
                json_extract(e.execution_snapshot_json,'$.decision_at') AS decision_at,
                e.auto_trigger_rule_run_id,e.auto_trigger_runtime_run_id
                FROM subscription_progression_events e WHERE e.user_id=? AND e.auto_trigger_rule_id=?
                AND (e.admission_stat_date BETWEEN ? AND ? OR e.accounting_stat_date BETWEEN ? AND ?)
                ORDER BY CAST(e.issue_no AS INTEGER),e.id''',(user_id,rule_id,start_date,end_date,start_date,end_date)):
                pass
            for _ in emit_query(platform,'runtime_day','''SELECT route_id,stat_date,net_cents,financial_net_cents,
                financial_hit_count,financial_miss_count,financial_refund_count,status,stopped_reason
                FROM auto_trigger_risk_days WHERE user_id=? AND rule_id=? AND stat_date BETWEEN ? AND ? ORDER BY stat_date,route_id''',
                (user_id,rule_id,start_date,end_date)):
                pass
            for _ in emit_query(platform,'runtime_condition_evaluation','''SELECT latest_issue_no AS feature_issue_no,
                subscription_id,status,substr(reason,1,300) AS reason,created_at,
                json_extract(snapshot_json,'$.stat_date') AS admission_day
                FROM auto_trigger_events WHERE user_id=? AND rule_id=?
                AND json_extract(snapshot_json,'$.stat_date') BETWEEN ? AND ? ORDER BY id''',
                (user_id,rule_id,start_date,end_date)):
                pass
            # Read only public, selected prediction directions. URLs, headers,
            # tokens, target identifiers and arbitrary JSON are never emitted.
            public = source.execute('''SELECT id FROM predictors WHERE id=? AND enabled=1 AND share_predictions=1
                AND share_level IN ('records','analysis') AND lottery_type='pc28' ''',(experiment['predictor_id'],)).fetchone()
            if public is None:
                raise Incomplete('source_not_public_or_missing')
            from pc28touzhu.services.rule_lab_source import RuleLabSource
            remaining = max_rows-writer.rows
            draws = source.execute('''SELECT id,issue_no,open_time,result_number,substr(source_payload,1,16385) AS source_payload,created_at
                FROM lottery_draws WHERE lottery_type='pc28' AND substr(open_time,1,10) BETWEEN ? AND ?
                ORDER BY CAST(issue_no AS INTEGER) LIMIT ?''',(start_date,end_date,remaining+1))
            observed = datetime.now(timezone.utc).isoformat()
            for raw in draws:
                draw = RuleLabSource._draw(raw,observed)
                writer.emit(dict(kind='draw', **{key:draw[key] for key in
                    ('issue_no','open_at','source_created_at','triplet','input_hash')}))
                pred = source.execute('''SELECT issue_no,substr(prediction_big_small,1,10) AS big_small,
                    substr(prediction_odd_even,1,10) AS odd_even,substr(prediction_combo,1,10) AS combo,
                    substr(created_at,1,64) AS created_at,substr(settled_at,1,64) AS settled_at,substr(status,1,16) AS status
                    FROM predictions WHERE predictor_id=? AND issue_no=? LIMIT 2''',
                    (experiment['predictor_id'],draw['issue_no'])).fetchall()
                if len(pred) != 1:
                    raise Incomplete('missing_or_duplicate_prediction')
                value = dict(pred[0])
                for key,allowed in (('big_small',{'大','小'}),('odd_even',{'单','双'}),('combo',{'大单','大双','小单','小双'})):
                    if value[key] is not None and value[key] not in allowed:
                        raise Incomplete('invalid_prediction_direction')
                from pc28touzhu.services.rule_lab_source import _utc
                value['created_at'] = _utc(value['created_at'])
                if value['settled_at']:
                    value['settled_at'] = _utc(value['settled_at'])
                writer.emit(dict(kind='prediction', **value, input_hash=digest(value)))
            if counts['lab_terminal'] != counts['expected_lab_terminal']:
                reason = 'lab_terminal_history_unavailable'
    except (Incomplete, sqlite3.Error, OSError, ValueError, KeyError, TypeError) as exc:
        reason = str(exc)[:100] if isinstance(exc, Incomplete) else 'input_schema_or_data_unavailable'
    return writer.finish(dict(status=status,reason=reason,**counts,online_shadow='pending'))
