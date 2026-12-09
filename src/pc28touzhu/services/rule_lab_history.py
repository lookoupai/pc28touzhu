"""Complete comparison inputs, prepared in bounded pages and frozen before replay.

This module owns input preparation only. Queue intent, simulation results and
future daily continuation retain their existing independent lifecycles.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from datetime import date, datetime, timedelta, timezone

from pc28touzhu.services.rule_lab_store import RuleLabError, _load, _dump
from pc28touzhu.services.rule_lab_source import _hash, _VALUES
from pc28touzhu.services.rule_lab_archive import (
    ArchiveSource, COMPLETE_CLASSES, _payload, _save_page, _time, archive_revision,
)

SOURCE_KEY = 'pc28-upstream'
SHANGHAI = timezone(timedelta(hours=8))
MAX_RANGE_DAYS = 3660


class _BudgetExhausted(Exception):
    pass


def _check_budget(deadline):
    if deadline is not None and time.monotonic() >= deadline:
        raise _BudgetExhausted()


def init_schema(c):
    c.execute('''CREATE TABLE IF NOT EXISTS lab_history_jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,study_id INTEGER NOT NULL UNIQUE REFERENCES lab_studies(id),
        user_id INTEGER NOT NULL,predictor_id INTEGER NOT NULL,source_key TEXT NOT NULL,
        source_identity TEXT NOT NULL DEFAULT '',stream_id INTEGER,
        start_date TEXT NOT NULL,end_date TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'pending',
        revision INTEGER NOT NULL DEFAULT 0,first_issue INTEGER,through_issue INTEGER,warm_first_issue INTEGER,
        collect_after_issue INTEGER,verify_after_issue INTEGER,archive_revision INTEGER,cutoff_at TEXT,
        manifest_hash TEXT NOT NULL DEFAULT '',boundary_json TEXT NOT NULL DEFAULT '{}',
        prepared_periods INTEGER NOT NULL DEFAULT 0,verified_periods INTEGER NOT NULL DEFAULT 0,
        total_periods INTEGER,error TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL,updated_at TEXT NOT NULL)''')
    c.execute('CREATE INDEX IF NOT EXISTS lab_history_jobs_state ON lab_history_jobs(state,id)')
    c.execute('CREATE INDEX IF NOT EXISTS lab_history_draw_date ON lab_draws(open_at,issue_key)')
    c.execute('''CREATE INDEX IF NOT EXISTS lab_history_input_date
        ON lab_input_versions(source_key,kind,predictor_id,open_at,issue_key,revision)''')


def _exists(c):
    return c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='lab_history_jobs'").fetchone() is not None


def default_range(c, batch, *, now=None):
    """Use a completed segment boundary, never the target of an active append."""
    from pc28touzhu.services.rule_lab_series import public_summary
    row = dict(batch)
    completed = None
    summary = public_summary(c, batch)
    today=(_time(now) if now is not None else datetime.now(timezone.utc)).astimezone(SHANGHAI).date()
    if summary.get('completed_through_date') and summary['completed_through_date']<today.isoformat():
        completed = summary['completed_through_date']
    elif not summary.get('enabled') and row['status'] == 'completed':
        frontier=_load(row['cursor_json']).get('retention_v1') or {}
        def stored_day(key):
            try:
                return _time(frontier[key]).astimezone(SHANGHAI).date() if frontier.get(key) else None
            except (ValueError,TypeError):
                return None
        first_day=stored_day('first_open_at');processed_day=stored_day('processed_open_at')
        cutoff_day=stored_day('replay_cutoff_at')
        end=date.fromisoformat(row['end_date']) if row.get('end_date') else None
        # A completed finite replay may have stopped at today's then-visible
        # horizon. Passing midnight later cannot turn that partial day complete.
        if end and processed_day==end and cutoff_day and cutoff_day>end and end<today:
            completed=end.isoformat()
        elif first_day and processed_day and first_day<processed_day and end:
            crossed=min(processed_day-timedelta(days=1),end,today-timedelta(days=1))
            if crossed>=date.fromisoformat(row['start_date']):
                completed=crossed.isoformat()
    message='默认采用来源已确认完成的日期；保存后仍须完整核对输入。' if completed else (
        '来源仅完成当时可见部分，或缺少完整日证据；保留配置日期，请选择完整日期后核对。'
        if row['status']=='completed' else '采用来源配置日期，尚未证明全段输入完整；保存后先准备并核对。')
    return dict(start_date=row['start_date'], end_date=completed or row['end_date'],
                basis='completed' if completed else 'configured', completed_through_date=completed,
                partial=False, message=message)


def resolve_range(c, batch, payload, *, now):
    result = default_range(c, batch, now=now)
    supplied = {'start_date', 'end_date'} & set(payload)
    if supplied and supplied != {'start_date', 'end_date'}:
        raise RuleLabError('invalid_input', '比较开始和结束日期必须同时提供')
    if supplied:
        result.update(start_date=payload['start_date'], end_date=payload['end_date'])
    try:
        if any(not isinstance(result[key], str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', result[key])
               for key in ('start_date', 'end_date')):
            raise ValueError()
        start, end = date.fromisoformat(result['start_date']), date.fromisoformat(result['end_date'])
        today = _time(now).astimezone(SHANGHAI).date()
        if end < start or (end-start).days >= MAX_RANGE_DAYS or end >= today:
            raise ValueError()
    except (ValueError, TypeError):
        raise RuleLabError('invalid_input', '比较日期须为有效完整日，结束日最晚为昨天，且区间不超过3660天') from None
    if supplied and (result['start_date'], result['end_date']) != (batch['start_date'], result['completed_through_date'] or batch['end_date']):
        result['message'] = '使用本次选择的完整日期区间；保存后先准备并核对全部输入。'
    return result


def register_study(c, study_id, user_id, batch, selected_range, *, now):
    c.execute('''INSERT OR IGNORE INTO lab_history_jobs(study_id,user_id,predictor_id,source_key,
        start_date,end_date,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)''',
        (study_id,user_id,batch['predictor_id'],SOURCE_KEY,selected_range['start_date'],selected_range['end_date'],now,now))
    return study_history(c, study_id)


def study_history(c, study_id):
    if not _exists(c):
        return None
    row = c.execute('SELECT * FROM lab_history_jobs WHERE study_id=?', (study_id,)).fetchone()
    if row is None:
        return None
    result = {key:row[key] for key in ('state','start_date','end_date','prepared_periods','verified_periods',
                                      'total_periods','error','archive_revision')}
    result.update(first_issue=str(row['first_issue']) if row['first_issue'] else None,
                  through_issue=str(row['through_issue']) if row['through_issue'] else None,
                  input_basis='frozen_archive' if row['state']=='ready' else 'preparing')
    return result


def work_context(c, batch):
    if not _exists(c):
        return None
    row = c.execute('''SELECT h.* FROM lab_history_jobs h JOIN lab_study_batches s ON s.study_id=h.study_id
        WHERE s.batch_id=? AND h.state='ready' ''', (batch['id'],)).fetchone()
    if row is None:
        return None
    return dict(history_job_id=row['id'], predictor_id=row['predictor_id'], archive_revision=row['archive_revision'],
                cutoff_issue=str(row['through_issue']), cutoff_at=row['cutoff_at'], source_key=row['source_key'],
                first_issue=str(row['first_issue']), warm_first_issue=str(row['warm_first_issue']))


def archive_source(store, context):
    return ArchiveSource(store, context['predictor_id'], context['archive_revision'], context['cutoff_issue'],
                         context['cutoff_at'], source_key=context['source_key'])


def validate_step_inputs(c, batch, draws, predictions, decisions, outcomes):
    """Ledger writes must consume the same immutable view as prepared readers.

    Recomputing source hashes ties the values to their hash; comparing only a
    caller-supplied hash would accept changed balls or prediction directions.
    Mutable publication metadata is compared to the cutoff-adjusted view too.
    """
    from pc28touzhu.services.rule_lab_archive import read_input
    from pc28touzhu.domain.rule_lab_entry import uses_entry_timing, validate_decision_timing
    context=work_context(c,batch)
    if context is None:
        return False
    low,first,last=int(context['warm_first_issue']),int(context['first_issue']),int(context['cutoff_issue'])
    funding=_load(batch['staking_policy_json']);timed=uses_entry_timing(funding)
    cache={}
    def saved(kind,issue):
        if not low<=issue<=last:
            raise RuleLabError('archive_conflict','输入期号不属于冻结比较区间',409)
        key=(kind,issue)
        if key not in cache:
            raw=read_input(c,context['source_key'],kind,0 if kind=='draw' else batch['predictor_id'],
                           issue,context['archive_revision'])
            value=_validated(raw,kind,batch['predictor_id'],issue) if raw is not None else None
            if value and kind=='prediction':
                if _time(value['created_at'])>_time(context['cutoff_at']):
                    value=None
                elif value.get('settled_at') and _time(value['settled_at'])>_time(context['cutoff_at']):
                    value=dict(value,settled_at=None,status='pending')
            cache[key]=value
        return cache[key]
    for kind,items in (('draw',draws),('prediction',predictions)):
        for item in items:
            issue=int(item['issue_no']);expected=saved(kind,issue)
            value=_validated(item,kind,batch['predictor_id'],issue)
            fields=('issue_no','open_at','source_created_at','triplet','input_hash') if kind=='draw' else (
                'predictor_id','issue_no','created_at','settled_at','status','big_small','odd_even','combo','input_hash')
            if expected is None or any(value.get(key)!=expected.get(key) for key in fields):
                raise RuleLabError('archive_conflict','提交内容与比较组冻结输入不一致',409)
            if timed and kind=='prediction' and value.get('external_fetched_at')!=expected.get('external_fetched_at'):
                raise RuleLabError('archive_conflict','提交信号时间与比较组冻结输入不一致',409)
    for decision in decisions:
        issue=int(decision['issue_no'])
        if not first<=issue<=last:
            raise RuleLabError('archive_conflict','决策不属于冻结比较区间，暖机期不能下注',409)
        prediction=saved('prediction',issue);draw=saved('draw',issue)
        value=prediction.get(batch['metric']) if prediction else None
        try:
            if timed:
                validate_decision_timing(decision,prediction)
            if batch['metric']=='kill_group' and prediction:
                from pc28touzhu.domain.rule_lab_group import selected_value,source_value,validate_decision_input
                value=selected_value(prediction,funding['selection'])
                if value is None and decision.get('entry_event',{}).get('reason')=='selection_filtered':
                    value=source_value(prediction)
                validate_decision_input(decision,prediction)
                if decision.get('origin_combo')!=prediction.get('combo'):
                    raise ValueError()
            if not prediction or not draw or value!=decision['bet_value']:
                raise ValueError()
            allowed=not timed or decision.get('entry_event',{}).get('allowed')
            if allowed and (_time(decision['decided_at'])<_time(prediction['created_at']) or
                            _time(decision['decided_at'])>_time(draw['open_at'])-timedelta(seconds=40)):
                raise ValueError()
        except (ValueError,TypeError,KeyError):
            raise RuleLabError('archive_conflict','决策方向或时刻与冻结比较输入不一致',409) from None
    for outcome in outcomes:
        issue=int(outcome['issue_no'])
        if not first<=issue<=last or saved('draw',issue) is None:
            raise RuleLabError('archive_conflict','结算不属于冻结比较区间',409)
    return True


def protected_ranges(c):
    if not _exists(c):
        return []
    result=[]
    for row in c.execute('''SELECT h.* FROM lab_history_jobs h JOIN lab_studies s ON s.id=h.study_id
        WHERE s.status NOT IN ('completed','deleting')'''):
        # Keep the following boundary issue too until preparation/verification ends.
        result.append(dict(predictor_id=row['predictor_id'],first_issue=row['warm_first_issue'],
                           last_issue=row['through_issue']+1 if row['through_issue'] else None,
                           start_date=row['start_date'],end_date=row['end_date']))
    return result


def _latest(c, kind, predictor, first, last, revision=None):
    revision = archive_revision(c) if revision is None else revision
    rows = c.execute('''SELECT v.* FROM lab_input_versions v WHERE source_key=? AND kind=? AND predictor_id=?
        AND issue_key BETWEEN ? AND ? AND revision=(SELECT MAX(q.revision) FROM lab_input_versions q
            WHERE q.source_key=v.source_key AND q.kind=v.kind AND q.predictor_id=v.predictor_id
            AND q.issue_key=v.issue_key AND q.revision<=?)''',
        (SOURCE_KEY,kind,predictor,first,last,revision)).fetchall()
    return {row['issue_key']:row for row in rows}


def _coverage(c, stream_id, first, last, revision=None):
    if stream_id is None:
        return {}
    revision = archive_revision(c) if revision is None else revision
    rows = c.execute('''SELECT v.* FROM lab_input_coverage v WHERE stream_id=? AND issue_key BETWEEN ? AND ?
        AND revision=(SELECT MAX(q.revision) FROM lab_input_coverage q WHERE q.stream_id=v.stream_id
            AND q.issue_key=v.issue_key AND q.revision<=?)''',(stream_id,first,last,revision)).fetchall()
    return {row['issue_key']:dict(row,details=_load(row['details_json'])) for row in rows}


def _validated(value, kind, predictor, issue):
    """Whitelist and recompute the same immutable-input hash as the source adapter."""
    value = dict(value)
    try:
        if str(value['issue_no']) != str(issue) or value.get('conflict') or value.get('timing_conflict') or value.get('timing_invalid'):
            raise ValueError()
        if kind == 'draw':
            balls=value.get('triplet')
            if balls is None:
                balls=json.loads(value['triplet_json'])
            if not isinstance(balls,list) or len(balls)!=3 or any(type(v) is not int or not 0<=v<=9 for v in balls):
                raise ValueError()
            opened,created=value['open_at'],value['source_created_at']
            _time(opened);_time(created)
            expected=_hash([str(issue),balls,opened,created])
            clean=dict(issue_no=str(issue),source_id=value.get('source_id'),open_at=opened,source_created_at=created,
                       observed_at=value['observed_at'],triplet=balls,input_hash=value['input_hash'])
        else:
            if value['predictor_id']!=predictor or value['status'] not in ('pending','settled'):
                raise ValueError()
            values={key:value.get(key) or None for key in _VALUES}
            if any(v is not None and v not in _VALUES[k] for k,v in values.items()):
                raise ValueError()
            _time(value['created_at'])
            if value.get('settled_at'):
                if _time(value['settled_at']) < _time(value['created_at']):
                    raise ValueError()
            if value.get('external_fetched_at'):
                _time(value['external_fetched_at'])
            expected=_hash([predictor,str(issue),value['created_at'],values])
            clean=dict(predictor_id=predictor,issue_no=str(issue),source_id=value.get('source_id'),created_at=value['created_at'],
                       settled_at=value.get('settled_at'),observed_at=value['observed_at'],status=value['status'],
                       **values,input_hash=value['input_hash'])
            if value.get('external_fetched_at'):
                clean['external_fetched_at']=value['external_fetched_at']
        _time(clean['observed_at'])
        if expected!=value['input_hash']:
            raise ValueError()
    except (ValueError,KeyError,TypeError,json.JSONDecodeError):
        raise RuleLabError('archive_conflict', f'{issue}期已保存的'+('开奖' if kind=='draw' else '预测')+'字段、哈希或冲突标记未通过核对',409) from None
    return clean


def _merge(values, kind, predictor, issue):
    checked=[_validated(v,kind,predictor,issue) for v in values if v is not None]
    if not checked:
        return None
    if len({v['input_hash'] for v in checked})>1:
        raise RuleLabError('archive_conflict',f'{issue}期本地记录与来源输入冲突，不能混合重放',409)
    if kind=='prediction':
        timings={v.get('external_fetched_at') for v in checked if v.get('external_fetched_at')}
        if len(timings)>1:
            raise RuleLabError('archive_conflict',f'{issue}期预测发布时间证据冲突',409)
        # Settlement visibility is mutable metadata; use the most recent observed
        # valid settlement without changing direction or publication time.
        checked.sort(key=lambda v:(bool(v.get('settled_at')),v.get('settled_at') or '',v['observed_at']))
    return checked[-1]


def resolve_input_page(store, source, predictor_id, *, first_issue, last_issue, now, expected_source_identity=None, deadline=None):
    first,last=int(first_issue),int(last_issue)
    if first<1 or last<first or last-first>=200:
        raise ValueError('输入准备每页须为1至200个连续期号')
    # A real successful source read is necessary for authorization and for any
    # claim of no prediction. Local input absence by itself proves nothing.
    _check_budget(deadline)
    page=source.capture_page(predictor_id,after_issue=str(first-1),limit=last-first+1,observed_at=now)
    _check_budget(deadline)
    identity=page['source_identity']
    if expected_source_identity and identity!=expected_source_identity:
        raise RuleLabError('source_changed','预测来源身份发生变化，不能合并历史输入',409)
    source_draws={int(v['issue_no']):v for v in page['draws'] if first<=int(v['issue_no'])<=last}
    source_predictions={int(v['issue_no']):v for v in page['predictions'] if first<=int(v['issue_no'])<=last}
    source_coverage={int(v['issue_no']):v for v in page['coverage'] if first<=int(v['issue_no'])<=last}
    draws=[];predictions=[];coverage=[]
    with store._connect() as c:
        c.execute('BEGIN')
        stream=c.execute('SELECT * FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',(SOURCE_KEY,predictor_id)).fetchone()
        if stream and stream['source_identity'] and stream['source_identity']!=identity:
            raise RuleLabError('source_changed','历史档案与当前预测来源身份不一致',409)
        archived_draws=_latest(c,'draw',0,first,last)
        archived_predictions=_latest(c,'prediction',predictor_id,first,last)
        archived_coverage=_coverage(c,stream['id'] if stream else None,first,last)
        cached_draws={r['issue_key']:r for r in c.execute('SELECT * FROM lab_draws WHERE issue_key BETWEEN ? AND ?',(first,last))}
        cached_predictions={r['issue_key']:r for r in c.execute('SELECT * FROM lab_predictions WHERE predictor_id=? AND issue_key BETWEEN ? AND ?',(predictor_id,first,last))}
        for issue in range(first,last+1):
            _check_budget(deadline)
            ad,ap,ac=archived_draws.get(issue),archived_predictions.get(issue),archived_coverage.get(issue)
            if (ad is not None and ad['deleted']) or (ap is not None and ap['deleted']) or (ac and ac['class']=='source_retracted'):
                raise RuleLabError('archive_conflict',f'{issue}期输入已撤回，不能由旧缓存重新恢复',409)
            draw=_merge([_payload(ad),cached_draws.get(issue),source_draws.get(issue)],'draw',predictor_id,issue)
            prediction=_merge([_payload(ap),cached_predictions.get(issue),source_predictions.get(issue)],'prediction',predictor_id,issue)
            current=source_coverage.get(issue)
            # Retention may remove a source row; a source row that still exists
            # but is invalid is different evidence and cannot be hidden by an
            # older valid snapshot.
            if current and ((current.get('details') or {}).get('reason')=='invalid_draw' or
                            (prediction and current['class']=='invalid_prediction')):
                raise RuleLabError('archive_conflict',f'{issue}期当前来源内容无效或与已保存输入冲突',409)
            category='archive_gap';details=dict(reason='missing_draw' if draw is None else 'prediction_not_proven')
            if draw:
                draws.append(draw)
                if max(_time(draw['open_at']),_time(draw['source_created_at']))>_time(now):
                    category='waiting';details=dict(reason='draw_not_available')
                elif prediction:
                    category='present';details=dict(origin='verified_existing_and_current_inputs')
                    predictions.append(prediction)
                elif ac and ac['class'] in ('no_prediction','invalid_prediction'):
                    category=ac['class'];details=dict(ac['details'])
                elif current and current['class'] in ('no_prediction','invalid_prediction'):
                    category=current['class'];details=dict(current.get('details') or {})
                elif current:
                    details=dict(current.get('details') or details)
            coverage.append(dict(issue_no=str(issue),**{'class':category},details=details))
    return dict(draws=draws,predictions=predictions,coverage=coverage,source_identity=identity,next_issue=str(last))


def _boundary_candidates(store, source, predictor, boundary_date, now, deadline=None):
    """Seek candidate date boundaries; adjacent issue checks establish completeness."""
    boundary=datetime.combine(date.fromisoformat(boundary_date),datetime.min.time(),tzinfo=SHANGHAI).astimezone(timezone.utc).isoformat().replace('+00:00','Z')
    _check_budget(deadline)
    candidate=source.find_start_issue(boundary_date,observed_at=now)
    _check_budget(deadline)
    values=[int(candidate)] if candidate else []
    with store._connect() as c:
        cached=c.execute('SELECT issue_key FROM lab_draws WHERE open_at>=? ORDER BY open_at,issue_key LIMIT 1',(boundary,)).fetchone()
        if cached:values.append(cached[0])
        archived=c.execute('''SELECT v.issue_key FROM lab_input_versions v WHERE source_key=? AND kind='draw' AND predictor_id=0
            AND open_at>=? AND deleted=0 AND revision=(SELECT MAX(q.revision) FROM lab_input_versions q
                WHERE q.source_key=v.source_key AND q.kind=v.kind AND q.predictor_id=v.predictor_id AND q.issue_key=v.issue_key)
            ORDER BY open_at,issue_key LIMIT 1''',(SOURCE_KEY,boundary)).fetchone()
        if archived:values.append(archived[0])
    return min(values) if values else None


def _ensure_stream(c,predictor,identity,now):
    from pc28touzhu.services.rule_lab_management import allocate_id
    row=c.execute('SELECT * FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',(SOURCE_KEY,predictor)).fetchone()
    if row:
        if row['source_identity'] and row['source_identity']!=identity:
            raise RuleLabError('source_changed','历史采集来源身份已改变',409)
        if not row['source_identity']:
            c.execute('UPDATE lab_capture_streams SET source_identity=? WHERE id=?',(identity,row['id']))
    else:
        c.execute('''INSERT INTO lab_capture_streams(id,source_key,predictor_id,source_identity,created_at,updated_at)
            VALUES(?,?,?,?,?,?)''',(allocate_id(c,'lab_capture_streams'),SOURCE_KEY,predictor,identity,now,now))
    return c.execute('SELECT * FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',(SOURCE_KEY,predictor)).fetchone()


def _active(c,job):
    row=c.execute('''SELECT h.*,s.status AS study_status,q.state AS queue_state FROM lab_history_jobs h
        JOIN lab_studies s ON s.id=h.study_id JOIN lab_queue_items q ON q.owner_kind='study' AND q.owner_id=h.study_id
        WHERE h.id=?''',(job['id'],)).fetchone()
    if row is None or row['revision']!=job['revision'] or row['study_status'] in ('deleting','paused','completed') or row['queue_state'] not in ('queued','running'):
        return None
    return row


def _problem(issue,description):
    return RuleLabError('replay_input_unavailable',f'{issue}期{description}，不能完整重放所选区间',409)


def _initialize_job(store,source,job,now,deadline=None):
    _check_budget(deadline)
    identity=source.history_identity(job['predictor_id'])
    first=_boundary_candidates(store,source,job['predictor_id'],job['start_date'],now,deadline)
    following_day=(date.fromisoformat(job['end_date'])+timedelta(days=1)).isoformat()
    following=_boundary_candidates(store,source,job['predictor_id'],following_day,now,deadline)
    if not first or not following or first<101 or following<=first:
        raise RuleLabError('replay_input_unavailable','开始日、结束日后的可见开奖或前100期暖机边界缺失，不能缩短区间重放',409)
    boundary_pages=[]
    for low,high in ((first-1,first),(following-1,following)):
        page=resolve_input_page(store,source,job['predictor_id'],first_issue=low,last_issue=high,now=now,expected_source_identity=identity,deadline=deadline)
        by_issue={int(d['issue_no']):d for d in page['draws']}
        if any(issue not in by_issue for issue in range(low,high+1)):
            raise _problem(low,'日期边界开奖缺失')
        if any(max(_time(d['open_at']),_time(d['source_created_at']))>_time(now) for d in page['draws']):
            raise _problem(low,'日期边界开奖尚未发布')
        boundary_pages.append((page,by_issue))
    start_before,start_first=boundary_pages[0][1][first-1],boundary_pages[0][1][first]
    end_last,end_after=boundary_pages[1][1][following-1],boundary_pages[1][1][following]
    day=lambda d:_time(d['open_at']).astimezone(SHANGHAI).date().isoformat()
    if day(start_before)>=job['start_date'] or day(start_first)!=job['start_date']:
        raise _problem(first,'开始日的完整起点无法证明')
    if day(end_last)!=job['end_date'] or day(end_after)<=job['end_date']:
        raise _problem(following-1,'结束日的完整终点无法证明')
    store._require_space(reserve=True)
    _check_budget(deadline)
    with store._connect(write=True,reserve=True) as c:
        if not _active(c,job):return 0
        stream=_ensure_stream(c,job['predictor_id'],identity,now)
        for page,_ in boundary_pages:
            _save_page(c,stream,page['draws'],page['predictions'],page['coverage'],now)
        evidence=dict(start_before=start_before,start_first=start_first,end_last=end_last,end_after=end_after)
        c.execute('''UPDATE lab_history_jobs SET state='collecting',source_identity=?,stream_id=?,first_issue=?,through_issue=?,
            warm_first_issue=?,collect_after_issue=?,verify_after_issue=?,total_periods=?,boundary_json=?,revision=revision+1,
            error='',updated_at=? WHERE id=?''',(identity,stream['id'],first,following-1,first-100,first-101,first-101,
                following-first+100,_dump(evidence),now,job['id']))
    return 4


def _collect_job(store,source,job,now,limit,deadline=None):
    first=job['collect_after_issue']+1;last=min(job['through_issue'],first+limit-1)
    page=resolve_input_page(store,source,job['predictor_id'],first_issue=first,last_issue=last,
                            now=now,expected_source_identity=job['source_identity'],deadline=deadline)
    bad=next((v for v in page['coverage'] if v['class'] not in COMPLETE_CLASSES),None)
    if bad:
        raise _problem(bad['issue_no'],'预测/开奖输入缺档或无法证明覆盖（'+str(bad['details'].get('reason','unknown'))+'）')
    store._require_space(reserve=True)
    _check_budget(deadline)
    with store._connect(write=True,reserve=True) as c:
        if not _active(c,job):return 0
        stream=_ensure_stream(c,job['predictor_id'],page['source_identity'],now)
        _save_page(c,stream,page['draws'],page['predictions'],page['coverage'],now)
        if last==job['through_issue']:
            frozen=archive_revision(c)
            c.execute('''UPDATE lab_history_jobs SET state='verifying',collect_after_issue=?,prepared_periods=prepared_periods+?,
                archive_revision=?,cutoff_at=?,manifest_hash=?,revision=revision+1,error='',updated_at=? WHERE id=?''',
                (last,last-first+1,frozen,now,_hash([job['start_date'],job['end_date'],job['source_identity'],frozen]),now,job['id']))
        else:
            c.execute('''UPDATE lab_history_jobs SET state='collecting',collect_after_issue=?,prepared_periods=prepared_periods+?,
                revision=revision+1,error='',updated_at=? WHERE id=?''',(last,last-first+1,now,job['id']))
    return last-first+1


def _verify_boundaries(c,job):
    recorded=_load(job['boundary_json']);values={}
    for key,issue in (('start_before',job['first_issue']-1),('start_first',job['first_issue']),
                      ('end_last',job['through_issue']),('end_after',job['through_issue']+1)):
        row=_latest(c,'draw',0,issue,issue,job['archive_revision']).get(issue)
        if row is None or row['deleted']:
            raise _problem(issue,'冻结日期边界缺失')
        draw=_validated(_payload(row),'draw',job['predictor_id'],issue)
        if draw['input_hash']!=(recorded.get(key) or {}).get('input_hash'):
            raise _problem(issue,'日期边界在准备期间发生变化')
        if max(_time(draw['open_at']),_time(draw['source_created_at']))>_time(job['cutoff_at']):
            raise _problem(issue,'冻结日期边界尚未可见')
        values[key]=_time(draw['open_at']).astimezone(SHANGHAI).date().isoformat()
    if not (values['start_before']<job['start_date']==values['start_first'] and
            values['end_last']==job['end_date']<values['end_after']):
        raise _problem(job['first_issue'],'所选日期边界不完整')


def _verify_job(store,source,job,now,limit,deadline=None):
    _check_budget(deadline)
    if source.history_identity(job['predictor_id'])!=job['source_identity']:
        raise RuleLabError('source_changed','预测来源身份发生变化，不能继续核对',409)
    first=job['verify_after_issue']+1;last=min(job['through_issue'],first+limit-1)
    _check_budget(deadline)
    # Validation and its durable progress/ready publication share one bounded
    # transaction, so cleanup cannot remove a checked row before publication.
    with store._connect(write=True,reserve=True) as c:
        if not _active(c,job):return 0
        if first==job['warm_first_issue'] or last==job['through_issue']:
            _verify_boundaries(c,job)
        draws=_latest(c,'draw',0,first,last,job['archive_revision'])
        predictions=_latest(c,'prediction',job['predictor_id'],first,last,job['archive_revision'])
        coverage=_coverage(c,job['stream_id'],first,last,job['archive_revision'])
        previous=_latest(c,'draw',0,first-1,first-1,job['archive_revision']).get(first-1) if first>job['warm_first_issue'] else None
        previous_open=_payload(previous)['open_at'] if previous else None
        digest=job['manifest_hash']
        for issue in range(first,last+1):
            _check_budget(deadline)
            drow=draws.get(issue);prow=predictions.get(issue);cov=coverage.get(issue)
            if drow is None or drow['deleted'] or not cov or cov['class'] not in COMPLETE_CLASSES:
                raise _problem(issue,'冻结输入存在缺档或撤回')
            draw=_validated(_payload(drow),'draw',job['predictor_id'],issue)
            if max(_time(draw['open_at']),_time(draw['source_created_at']))>_time(job['cutoff_at']):
                raise _problem(issue,'开奖在共同截止后才可见')
            if previous_open and _time(draw['open_at'])<=_time(previous_open):
                raise _problem(issue,'开奖时间次序不连续')
            previous_open=draw['open_at'];prediction=None
            if cov['class']=='present':
                if prow is None or prow['deleted']:
                    raise _problem(issue,'已保存预测覆盖缺少内容')
                prediction=_validated(_payload(prow),'prediction',job['predictor_id'],issue)
            elif prow is not None and not prow['deleted']:
                raise _problem(issue,'预测内容与无预测覆盖冲突')
            digest=hashlib.sha256((digest+'\n'+_dump(dict(issue=issue,draw=draw['input_hash'],
                prediction=prediction['input_hash'] if prediction else None,coverage=cov['class'],
                created=prediction.get('created_at') if prediction else None,settled=prediction.get('settled_at') if prediction else None,
                external_fetched_at=prediction.get('external_fetched_at') if prediction else None))).encode()).hexdigest()
        state='ready' if last==job['through_issue'] else 'verifying'
        c.execute('''UPDATE lab_history_jobs SET state=?,verify_after_issue=?,verified_periods=verified_periods+?,
            manifest_hash=?,revision=revision+1,error='',updated_at=? WHERE id=?''',
            (state,last,last-first+1,digest,now,job['id']))
        if state=='ready':
            c.execute('UPDATE lab_studies SET cutoff_issue=?,cutoff_at=?,error=\'\',updated_at=? WHERE id=?',
                      (str(job['through_issue']),job['cutoff_at'],now,job['study_id']))
    return last-first+1


def _mark_error(store,job,exc,now):
    state='resource_paused' if exc.code=='storage_limit' else 'error'
    # This small status write must still work when input allocation reached the
    # ordinary budget, so an administrator sees why preparation paused.
    with store._connect(write=True,reserve=True,control=True) as c:
        if not _active(c,job):return
        if exc.code=='source_unavailable' and exc.status==503:
            # A bounded source read can time out while the upstream writer is
            # busy. Keep the page cursor and queue intent for the next tick.
            c.execute('UPDATE lab_history_jobs SET error=?,revision=revision+1,updated_at=? WHERE id=?',
                      (exc.message,now,job['id']))
            return
        c.execute('UPDATE lab_history_jobs SET state=?,error=?,revision=revision+1,updated_at=? WHERE id=?',
                  (state,exc.message,now,job['id']))
        c.execute('UPDATE lab_studies SET status=?,error=?,updated_at=? WHERE id=?',(state,exc.message,now,job['study_id']))
        c.execute('''UPDATE lab_queue_items SET state=?,revision=revision+1,updated_at=? WHERE owner_kind='study' AND owner_id=?''',
                  (state,now,job['study_id']))


def process_jobs(store, source, *, now, limit=200, deadline=None):
    if type(limit) is not int or not 1<=limit<=200:
        raise ValueError('输入准备每页最多200期')
    if deadline is not None and time.monotonic()>=deadline:
        return dict(processed_periods=0,pending=True)
    with store._connect() as c:
        if not _exists(c):return dict(processed_periods=0,pending=False)
        row=c.execute('''SELECT h.* FROM lab_history_jobs h JOIN lab_studies s ON s.id=h.study_id
            JOIN lab_queue_items q ON q.owner_kind='study' AND q.owner_id=h.study_id
            WHERE h.state!='ready' AND s.status NOT IN ('completed','paused','deleting') AND q.state IN ('queued','running')
            ORDER BY h.updated_at,h.id LIMIT 1''').fetchone()
    if row is None:return dict(processed_periods=0,pending=False)
    job=dict(row)
    try:
        if hasattr(source, 'for_predictor'):
            source = source.for_predictor(job['predictor_id'])
        if not job['first_issue']:
            processed=_initialize_job(store,source,job,now,deadline)
        elif job['archive_revision'] is None:
            processed=_collect_job(store,source,job,now,limit,deadline)
        else:
            processed=_verify_job(store,source,job,now,limit,deadline)
        return dict(processed_periods=processed,pending=True,study_id=job['study_id'])
    except _BudgetExhausted:
        return dict(processed_periods=0,pending=True,study_id=job['study_id'])
    except RuleLabError as exc:
        _mark_error(store,job,exc,now)
        return dict(processed_periods=0,pending=True,study_id=job['study_id'],error=exc.message,code=exc.code)
