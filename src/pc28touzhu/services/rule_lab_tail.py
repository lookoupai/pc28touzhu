"""Bounded settlement at a closed day's edge, without starting another issue."""
from datetime import date, datetime, timedelta

from pc28touzhu.domain.rule_lab_entry import uses_entry_timing
from pc28touzhu.services.rule_lab_store import RuleLabError, SHANGHAI, _dump, _load, _time


def settlement_plan(c, batch):
    from pc28touzhu.services.rule_lab_archive import read_input
    from pc28touzhu.services.rule_lab_series import work_context, _unpack, _stamp
    context = work_context(c, batch)
    if not context or context['segment_kind'] == 'baseline':
        return None
    segment = c.execute('SELECT * FROM lab_segments WHERE id=?', (context['segment_id'],)).fetchone()
    cursor = _load(batch['cursor_json'])
    last = int(cursor.get('last_issue_no') or 0)
    if (last != segment['cutoff_issue'] or not _load(segment['summary_json']).get('time_complete')
            or batch['status'] not in ('running', 'completed')):
        return None
    stream = c.execute('SELECT source_key FROM lab_capture_streams WHERE id=?', (context['stream_id'],)).fetchone()
    following = read_input(c, stream['source_key'], 'draw', 0, last+1, segment['archive_revision'])
    current = read_input(c, stream['source_key'], 'draw', 0, last, segment['archive_revision'])
    if current is None:
        checkpoint_id = segment['id'] if segment['status']=='completed' else segment['predecessor_id']
        checkpoint = c.execute('SELECT payload FROM lab_checkpoints WHERE segment_id=? AND batch_id=?',
                               (checkpoint_id, batch['id'])).fetchone()
        if checkpoint:
            current = _unpack(checkpoint[0]).get('warm_inputs', {}).get(str(last), {}).get('draw')
    if (not current or not following or current.get('conflict') or following.get('conflict')
            or current.get('retracted') or following.get('retracted')):
        return None
    next_open = _time(following['open_at'])
    if max(next_open, _time(following['source_created_at'])) > _time(segment['cutoff_at']):
        return None
    if next_open <= _time(current['open_at']):
        raise RuleLabError('archive_conflict', '相邻期开奖时间倒退，不能提前结算段末记录', 409)
    boundary = datetime.combine(date.fromisoformat(segment['requested_end_date'])+timedelta(days=1),
                                datetime.min.time(), tzinfo=SHANGHAI)
    if next_open < boundary:
        return None  # The segment has not proved that all issues in this day were processed.
    next_decision = next_open-timedelta(seconds=40)
    funding = _load(batch['staking_policy_json'])
    if uses_entry_timing(funding):
        # A signal can be entered before the ordinary -40s decision point.
        # Do not use round/window state to push this lower bound later.
        prediction = read_input(c, stream['source_key'], 'prediction', batch['predictor_id'],
                                last+1, segment['archive_revision'])
        earliest = max(next_open-timedelta(seconds=210), _time(current['open_at']),
                       _time(current['source_created_at']))
        if prediction:
            if prediction.get('timing_invalid') or prediction.get('timing_conflict'):
                return None
            earliest = max(earliest, _time(prediction['created_at']),
                           _time(prediction.get('external_fetched_at') or prediction['created_at']))
        earliest += timedelta(seconds=funding.get('entry', {}).get('receive_delay_seconds', 0))
        next_decision = min(next_decision, earliest)
    horizon = min(boundary, next_decision, _time(segment['cutoff_at']))
    if not cursor.get('simulation_time') or horizon < _time(cursor['simulation_time']):
        return None
    return dict(version=1, segment_id=segment['id'], available_at=_stamp(horizon),
                next_issue=str(last+1), next_input_hash=following['input_hash'],
                archive_revision=segment['archive_revision'])


def plan(store, batch_id):
    with store._connect() as c:
        batch = c.execute('SELECT * FROM lab_batches WHERE id=?', (batch_id,)).fetchone()
        return settlement_plan(c, batch) if batch else None


def prepare(store, user_id, kind, owner_id, *, expected_revision, now):
    """Explicit repair: append a zero-decision segment, preserving prior checkpoints."""
    from pc28touzhu.services.rule_lab_series import (
        _owner, _revision, _configuration, _snapshot, _pack, _segment_json, _start_children,
    )
    from pc28touzhu.domain.rule_lab_continuation import fingerprint
    with store._connect(write=True) as c:
        batches, _ = _owner(store, c, user_id, kind, owner_id)
        series = c.execute('SELECT * FROM lab_series WHERE owner_kind=? AND owner_id=?', (kind, owner_id)).fetchone()
        if not series or _revision(series) != expected_revision:
            raise RuleLabError('stale_revision', '续算状态已变化，请刷新后重试', 409)
        prior = c.execute('SELECT * FROM lab_segments WHERE series_id=? ORDER BY sequence DESC LIMIT 1',
                          (series['id'],)).fetchone()
        if not prior or prior['status']!='completed' or any(b['status']!='completed' for b in batches):
            raise RuleLabError('segment_active', '请先完成当前计算段再补结尾单', 409)
        if _configuration(c, batches) != series['configuration_hash']:
            raise RuleLabError('configuration_changed', '策略配置已变化，不能补结原实验', 409)
        if c.execute("SELECT 1 FROM lab_continuation_requests WHERE series_id=? AND status='waiting_inputs'", (series['id'],)).fetchone():
            raise RuleLabError('append_waiting', '已有追加请求等待执行，不能插入补结段', 409)
        # Only create work if the earliest pending issue can actually settle.
        due = False
        for batch in batches:
            bound = settlement_plan(c, batch)
            if not bound:
                continue
            pending = c.execute('''SELECT d.issue_no FROM lab_decisions d JOIN lab_experiments e ON e.id=d.experiment_id
                WHERE e.batch_id=? AND d.status='pending' ORDER BY d.issue_key LIMIT 1''', (batch['id'],)).fetchone()
            if pending:
                from pc28touzhu.services.rule_lab_archive import read_input
                source = c.execute('SELECT source_key FROM lab_capture_streams WHERE id=?', (series['stream_id'],)).fetchone()[0]
                draw = read_input(c, source, 'draw', 0, int(pending[0]), prior['archive_revision'])
                if draw and not draw.get('conflict') and max(_time(draw['open_at']), _time(draw['source_created_at'])) <= _time(bound['available_at']):
                    due = True
        if not due:
            return dict(created=False, segment=None)
        manifest = fingerprint(dict(kind='settlement', predecessor=prior['id'],
            archive_revision=prior['archive_revision'], configuration_hash=series['configuration_hash']))
        sid = c.execute('''INSERT INTO lab_segments(series_id,sequence,predecessor_id,kind,requested_end_date,
            cutoff_issue,cutoff_at,archive_revision,manifest_hash,status,summary_json,created_at)
            VALUES(?,?,?,'settlement',?,?,?,?,?,'queued',?,?)''',
            (series['id'],prior['sequence']+1,prior['id'],prior['requested_end_date'],prior['cutoff_issue'],
             prior['cutoff_at'],prior['archive_revision'],manifest,_dump(dict(time_complete=True)),now)).lastrowid
        for batch in batches:
            before = _snapshot(c, batch)
            c.execute("INSERT INTO lab_segment_batches(segment_id,batch_id,status,baseline_json) VALUES(?,?,'queued',?)",
                      (sid,batch['id'],_pack(before)))
            cursor = _load(batch['cursor_json'])
            cursor.update(replay_complete=True, continuation_segment_id=sid)
            c.execute("UPDATE lab_batches SET cursor_json=?,status='paused',revision=revision+1,updated_at=? WHERE id=?",
                      (_dump(cursor),now,batch['id']))
        c.execute("UPDATE lab_series SET revision=revision+1,state='running',error='',updated_at=? WHERE id=?", (now,series['id']))
        segment = c.execute('SELECT * FROM lab_segments WHERE id=?', (sid,)).fetchone()
        _start_children(store, c, series, segment, now)
        return dict(created=True, segment=_segment_json(segment))
