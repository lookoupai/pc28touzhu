"""Explicit global input retention; collection remains bounded and independent of experiments."""
from __future__ import annotations

import json
import shutil
import time
from datetime import datetime, timedelta, timezone

from pc28touzhu.services.rule_lab_store import RuleLabError, _dump, _load
from pc28touzhu.services.rule_lab_templates import validate_request, receipt, save_receipt

MIB = 1024 * 1024
SYSTEM_RESERVE_BYTES = 256 * MIB
POLICY_KEY = 'storage_policy'
SOURCE_KEY = 'pc28-upstream'
COMPLETE_CLASSES = frozenset(('present', 'no_prediction', 'invalid_prediction'))


def init_schema(c, *, default_budget_bytes):
    # Do not persist defaults: small constructor budgets and existing deployments
    # retain their exact limits until an administrator explicitly saves a policy.
    c.execute('''CREATE TABLE IF NOT EXISTS lab_history_sources (
        predictor_id INTEGER PRIMARY KEY, stream_id INTEGER,
        requested_start_date TEXT, first_issue INTEGER NOT NULL DEFAULT 0,
        cache_after_issue INTEGER NOT NULL DEFAULT 0, source_after_issue INTEGER NOT NULL DEFAULT 0,
        backfill_through_issue INTEGER NOT NULL DEFAULT 0, highest_seen_issue INTEGER NOT NULL DEFAULT 0,
        recheck_after_issue INTEGER NOT NULL DEFAULT 0,
        last_lane INTEGER NOT NULL DEFAULT 0, stored_periods INTEGER NOT NULL DEFAULT 0,
        gap_periods INTEGER NOT NULL DEFAULT 0, first_date TEXT, last_date TEXT,
        counted_ranges_json TEXT NOT NULL DEFAULT '[]',
        permanent_error TEXT NOT NULL DEFAULT '',
        retention_epoch INTEGER NOT NULL DEFAULT 0,
        enabled_at TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', error TEXT NOT NULL DEFAULT '',
        revision INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL)''')
    columns={r[1] for r in c.execute('PRAGMA table_info(lab_history_sources)')}
    if 'recheck_after_issue' not in columns:
        c.execute('ALTER TABLE lab_history_sources ADD COLUMN recheck_after_issue INTEGER NOT NULL DEFAULT 0')
    if 'counted_ranges_json' not in columns:
        c.execute("ALTER TABLE lab_history_sources ADD COLUMN counted_ranges_json TEXT NOT NULL DEFAULT '[]'")
    if 'permanent_error' not in columns:
        c.execute("ALTER TABLE lab_history_sources ADD COLUMN permanent_error TEXT NOT NULL DEFAULT ''")
    if 'retention_epoch' not in columns:
        c.execute('ALTER TABLE lab_history_sources ADD COLUMN retention_epoch INTEGER NOT NULL DEFAULT 0')


def policy(c, *, default_budget_bytes):
    result = dict(version=1, revision=0, retain_history=False, retention_epoch=0,
                  budget_bytes=int(default_budget_bytes), updated_at=None, updated_by=None)
    if c is None:
        return result
    exists = c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='lab_runtime'").fetchone()
    row = c.execute('SELECT value_json FROM lab_runtime WHERE key=?', (POLICY_KEY,)).fetchone() if exists else None
    if row:
        value = _load(row[0])
        if (not isinstance(value, dict) or type(value.get('retain_history')) is not bool
                or type(value.get('budget_bytes')) is not int or value['budget_bytes'] < 1024
                or type(value.get('revision')) is not int or value['revision'] < 1):
            raise RuleLabError('storage_policy_invalid', '实验存储设置无效，请检查已保存配置', 503)
        result.update(value)
    return result


def _public(value):
    return dict(revision='storage-policy:%s' % value['revision'], retain_history=value['retain_history'],
                budget_mib=value['budget_bytes'] / MIB, updated_at=value['updated_at'])


def public_policy(c, *, default_budget_bytes):
    return _public(policy(c, default_budget_bytes=default_budget_bytes))


def _default_budget(store):
    return getattr(store, '_default_budget_bytes', store.budget_bytes)


def set_policy(store, user_id, payload, *, now):
    validate_request(payload, ('request_id', 'expected_revision', 'retain_history', 'budget_mib', 'confirm_release'))
    if (not isinstance(payload['expected_revision'], str)
            or type(payload['retain_history']) is not bool or type(payload['confirm_release']) is not bool
            or type(payload['budget_mib']) is not int or not 64 <= payload['budget_mib'] <= 1048576):
        raise RuleLabError('invalid_input', '保留开关须为布尔值，目录预算须为64至1048576 MiB的整数')
    from pc28touzhu.services.rule_lab_storage import directory_bytes, storage_status
    budget = payload['budget_mib'] * MIB
    with store._connect(write=True, control=True) as c:
        previous = receipt(c, user_id, 'storage.policy', payload)
        if previous:
            return previous
        old = policy(c, default_budget_bytes=_default_budget(store))
        if payload['expected_revision'] != _public(old)['revision']:
            raise RuleLabError('stale_revision', '存储设置已变化，请刷新后重新保存', 409)
        if old['retain_history'] and not payload['retain_history'] and not payload['confirm_release']:
            raise RuleLabError('confirmation_required', '关闭后将恢复按依赖清理历史输入，请明确确认', 409)
        used = directory_bytes(store.db_path.parent)
        free = shutil.disk_usage(store.db_path.parent).free
        # A policy-only release remains possible at a saturated old budget. It
        # writes no input and does not claim additional disk capacity.
        releasing = old['retain_history'] and not payload['retain_history'] and budget == old['budget_bytes']
        if not releasing and used * 5 >= budget * 4:
            raise RuleLabError('storage_limit', '当前目录占用已达到所选预算的80%，请提高预算或先释放空间', 503)
        if not releasing and budget > used + max(0, free - SYSTEM_RESERVE_BYTES):
            raise RuleLabError('storage_limit', '实际可用磁盘不足以设置该预算，需保留至少256 MiB系统余量', 503)
        value = dict(version=1, revision=old['revision'] + 1, retain_history=payload['retain_history'],
                     budget_bytes=budget, updated_at=now, updated_by=user_id,
                     retention_epoch=old.get('retention_epoch',0)+int(payload['retain_history'] and not old['retain_history']))
        c.execute('''INSERT INTO lab_runtime(key,value_json) VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json''', (POLICY_KEY, _dump(value)))
        if value['retain_history']:
            _register_sources(c, now, limit=100)
        result = dict(created=True, storage=storage_status(store, user_id=user_id, connection=c))
        save_receipt(c, user_id, 'storage.policy', payload, result, now)
    store.budget_bytes = budget
    return result


def _registered(c):
    return bool(c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='lab_history_sources'").fetchone())


def _register_sources(c, now, *, limit=100):
    # Register bounded distinct sources, including a newly referenced source on
    # later ticks. Existing saved sources remain protected after the last user
    # removes an experiment, but the collector only selects current references.
    rows = c.execute('''SELECT predictor_id,MIN(start_date) AS start_date FROM lab_batches
        WHERE status!='deleting' AND predictor_id NOT IN (SELECT predictor_id FROM lab_history_sources)
        GROUP BY predictor_id ORDER BY predictor_id LIMIT ?''', (limit,)).fetchall()
    for row in rows:
        c.execute('''INSERT INTO lab_history_sources(predictor_id,requested_start_date,enabled_at,updated_at)
            VALUES(?,?,?,?)''', (row['predictor_id'], row['start_date'], now, now))


def retained_source_ids(c):
    if not policy(c, default_budget_bytes=1024 * MIB)['retain_history']:
        return set()
    saved = {r[0] for r in c.execute('SELECT predictor_id FROM lab_history_sources')} if _registered(c) else set()
    # Cover newly-created experiments before the next collector tick; otherwise
    # the first cleanup sweep could erase inputs before registration catches up.
    saved.update(r[0] for r in c.execute("SELECT DISTINCT predictor_id FROM lab_batches WHERE status!='deleting'"))
    return saved


def history_status(store, c=None, *, user_id=None):
    if c is None:
        with store._connect() as connection:
            return history_status(store, connection, user_id=user_id)
    result = dict(scope='全服务；仅采集实验室引用来源的精简预测、开奖和覆盖证据',
                  source_count=0, sources=[], truncated=False,
                  message='记录范围与已保存期数不代表整个区间已完整核验；新比较会单独检查全部输入。')
    if not _registered(c):
        return result
    result['source_count'] = c.execute('SELECT COUNT(*) FROM lab_history_sources').fetchone()[0]
    if user_id is None:
        return result
    rows = c.execute('''SELECT h.*,b.predictor_name FROM lab_history_sources h JOIN (
        SELECT predictor_id,MIN(predictor_name) AS predictor_name FROM lab_batches
        WHERE user_id=? AND status!='deleting' GROUP BY predictor_id) b USING(predictor_id)
        ORDER BY h.predictor_id LIMIT 101''', (user_id,)).fetchall()
    result['truncated'] = len(rows) > 100
    setting=policy(c,default_budget_bytes=_default_budget(store))
    for row in rows[:100]:
        fresh=not setting['retain_history'] or row['retention_epoch']==setting['retention_epoch']
        result['sources'].append(dict(predictor_id=row['predictor_id'], name=row['predictor_name'],
            first_date=row['first_date'] if fresh else None,last_date=row['last_date'] if fresh else None,
            stored_periods=row['stored_periods'] if fresh else 0,
            coverage_state='partial' if fresh and (row['gap_periods'] or row['error']) else 'unverified',
            state=row['state'] if fresh else 'pending',error=row['error'] if fresh else '重新开启后等待后台核对并补存当前仍可取得的输入'))
    return result


def account_coverage_removal(c, row):
    """Keep inexpensive status counters truthful after dependency cleanup."""
    if not _registered(c):return
    source=c.execute('SELECT * FROM lab_history_sources WHERE stream_id=?',(row['stream_id'],)).fetchone()
    if source is None:return
    latest=c.execute('SELECT MAX(revision) FROM lab_input_coverage WHERE stream_id=? AND issue_key=?',
                     (row['stream_id'],row['issue_key'])).fetchone()[0]
    if latest!=row['revision']:return
    ranges=json.loads(source['counted_ranges_json'])
    if not any(low<=row['issue_key']<=high for low,high in ranges):return
    good=row['class'] in COMPLETE_CLASSES
    c.execute('''UPDATE lab_history_sources SET stored_periods=MAX(0,stored_periods-?),
        gap_periods=MAX(0,gap_periods-?),first_date=NULL,last_date=NULL,state='partial',
        error='已恢复按依赖清理；保存范围需在重新开启后核对',revision=revision+1 WHERE predictor_id=?''',
        (int(good),int(not good),source['predictor_id']))


def _local_boundary(c, start):
    candidates = []
    for query, args in (
        ('''SELECT d.issue_key,d.open_at FROM lab_draws d WHERE d.open_at>=? AND NOT EXISTS(
            SELECT 1 FROM lab_input_versions v WHERE v.source_key=? AND v.kind='draw' AND v.predictor_id=0
            AND v.issue_key=d.issue_key AND v.deleted=1 AND v.revision=(SELECT MAX(q.revision)
                FROM lab_input_versions q WHERE q.source_key=v.source_key AND q.kind=v.kind
                AND q.predictor_id=v.predictor_id AND q.issue_key=v.issue_key))
            ORDER BY d.open_at,d.issue_key LIMIT 1''', (start,SOURCE_KEY)),
        ('''SELECT v.issue_key,v.open_at FROM lab_input_versions v WHERE source_key=? AND kind='draw'
            AND predictor_id=0 AND deleted=0 AND open_at>=? AND revision=(SELECT MAX(q.revision)
                FROM lab_input_versions q WHERE q.source_key=v.source_key AND q.kind=v.kind
                AND q.predictor_id=v.predictor_id AND q.issue_key=v.issue_key)
            ORDER BY open_at,issue_key LIMIT 1''', (SOURCE_KEY, start))):
        row = c.execute(query, args).fetchone()
        if row:
            candidates.append(int(row['issue_key']))
    return min(candidates) if candidates else None


def _merge_ranges(ranges, first, last):
    result=[]
    for low,high in sorted([*ranges,[first,last]]):
        if result and low<=result[-1][1]+1:result[-1][1]=max(result[-1][1],high)
        else:result.append([low,high])
    return result


def _initialize_source(store, source, row, latest, now):
    start = row['requested_start_date']
    if start:
        first = source.find_start_issue(start, observed_at=now)
        boundary = datetime.fromisoformat(start).replace(tzinfo=timezone(timedelta(hours=8))).astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')
        with store._connect() as c:
            cached = _local_boundary(c, boundary)
        choices = [int(v) for v in (first, cached) if v is not None]
        first = max(1, min(choices) - 100) if choices else max(1, int(latest['issue_no']) - 99)
    else:
        first = max(1, int(latest['issue_no']) - 99)
    highest = int(latest['issue_no'])
    # The two lanes have disjoint ranges. New periods are preserved even while
    # an old archive hole is being recorded in the backfill lane.
    extending = bool(row['first_issue'])
    through = max(row['backfill_through_issue'], row['first_issue']-1) if extending else max(first - 1, highest - 100)
    forward = row['source_after_issue'] if extending else through
    with store._connect(write=True, reserve=True) as c:
        current = policy(c, default_budget_bytes=_default_budget(store))
        if not current['retain_history']:
            return None
        saved = c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=?', (row['predictor_id'],)).fetchone()
        if saved['revision'] != row['revision']:
            return None
        from pc28touzhu.services.rule_lab_archive import ensure_stream
        stream = ensure_stream(c, row['predictor_id'], 0, now)
        c.execute('''UPDATE lab_history_sources SET stream_id=?,requested_start_date=?,first_issue=?,cache_after_issue=?,
            source_after_issue=?,backfill_through_issue=?,highest_seen_issue=?,state='collecting',
            revision=revision+1,updated_at=? WHERE predictor_id=?''',
            (stream['id'],start,min(first,row['first_issue']) if extending else first, first - 1,
             forward, through, highest, now, row['predictor_id']))
        return dict(c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=?', (row['predictor_id'],)).fetchone())


def _set_capture_error(store, row, error, now, *, lane=None, through=None):
    state = 'storage_paused' if error.code == 'storage_limit' else 'source_unavailable' if error.code == 'source_unavailable' else 'partial'
    with store._connect(write=True, control=True) as c:
        fresh = c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=?', (row['predictor_id'],)).fetchone()
        if not fresh or fresh['revision'] != row['revision']:
            return
        # A bad old page must not repeatedly starve current input. The gap is
        # explicit; unavailable current input remains retryable without skipping.
        advance = lane == 'backfill' and through is not None and error.code not in ('source_unavailable', 'storage_limit')
        permanent = error.message if error.code in ('archive_conflict','archive_corrupt','source_changed') else row['permanent_error']
        c.execute('''UPDATE lab_history_sources SET state=?,error=?,updated_at=?,revision=revision+1,
            cache_after_issue=?,last_lane=?,recheck_after_issue=?,permanent_error=? WHERE predictor_id=?''',
            (state, error.message, now, through if advance else row['cache_after_issue'],
             1 if lane == 'backfill' else 2 if lane == 'recheck' else 0,
             through if lane=='recheck' and through else row['recheck_after_issue'],permanent,row['predictor_id']))


def process_retained_sources(store, source, *, now, limit=200, deadline=None):
    if type(limit) is not int or not 1 <= limit <= 200:
        raise ValueError('长期采集每页须为1至200期')
    result = dict(processed_periods=0, pending=False)
    from pc28touzhu.services.rule_lab_history import resolve_input_page, _BudgetExhausted
    if deadline is not None and time.monotonic() >= deadline:
        return result
    with store._connect() as c:
        if not policy(c, default_budget_bytes=_default_budget(store))['retain_history']:
            return result
    with store._connect(write=True, reserve=True) as c:
        setting=policy(c, default_budget_bytes=_default_budget(store))
        if not setting['retain_history']:
            return result
        _register_sources(c, now, limit=20)
        previous = c.execute("SELECT value_json FROM lab_runtime WHERE key='history_last_source'").fetchone()
        previous = int(json.loads(previous[0])) if previous else 0
        row = c.execute('''SELECT h.* FROM lab_history_sources h WHERE EXISTS(
            SELECT 1 FROM lab_batches b WHERE b.predictor_id=h.predictor_id AND b.status!='deleting')
            ORDER BY CASE WHEN h.predictor_id>? THEN 0 ELSE 1 END,h.predictor_id LIMIT 1''', (previous,)).fetchone()
        if row is None:
            return result
        row = dict(row)
        if row['retention_epoch']!=setting['retention_epoch']:
            # Re-enabling must revisit the source range: dependency cleanup may
            # have removed every old page while the prior cursors stayed intact.
            c.execute('''UPDATE lab_history_sources SET first_issue=0,cache_after_issue=0,source_after_issue=0,
                backfill_through_issue=0,highest_seen_issue=0,recheck_after_issue=0,last_lane=0,
                stored_periods=0,gap_periods=0,first_date=NULL,last_date=NULL,counted_ranges_json='[]',
                permanent_error='',error='',state='pending',retention_epoch=?,revision=revision+1,
                enabled_at=?,updated_at=? WHERE predictor_id=?''',
                (setting['retention_epoch'],now,now,row['predictor_id']))
            row=dict(c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=?',(row['predictor_id'],)).fetchone())
        earliest=c.execute("SELECT MIN(start_date) FROM lab_batches WHERE predictor_id=? AND status!='deleting'",
                           (row['predictor_id'],)).fetchone()[0]
        earlier=bool(earliest and (not row['requested_start_date'] or earliest<row['requested_start_date']))
        if earlier:
            # Commit the earlier range only with its initialized cursors. A
            # temporary source outage must leave this request detectable later.
            row['requested_start_date']=earliest
        c.execute('''INSERT INTO lab_runtime(key,value_json) VALUES('history_last_source',?)
            ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json''', (_dump(row['predictor_id']),))
        caught_up=bool(row['first_issue'] and row['cache_after_issue']>=row['backfill_through_issue']
                       and row['source_after_issue']>=row['highest_seen_issue'])
        elapsed=(datetime.fromisoformat(now.replace('Z','+00:00'))-
                 datetime.fromisoformat(row['updated_at'].replace('Z','+00:00'))).total_seconds()
        if not earlier and caught_up and elapsed<15:
            return result
    lane = None
    through = None
    try:
        if hasattr(source, 'for_predictor'):
            source = source.for_predictor(row['predictor_id'])
        store._require_space(reserve=True)
        if shutil.disk_usage(store.db_path.parent).free < SYSTEM_RESERVE_BYTES:
            raise RuleLabError('storage_limit', '可用磁盘不足256 MiB，已暂停长期采集并保护已保存输入', 503)
        if source.get_predictor(row['predictor_id']) is None:
            raise RuleLabError('source_unavailable', '预测来源已停用或撤销共享，长期采集暂停', 403)
        latest = source.latest_draw(observed_at=now)
        if not latest:
            return result
        if not row['first_issue'] or earlier:
            row = _initialize_source(store, source, row, latest, now)
            if row is None:
                return result
        highest = int(latest['issue_no'])
        backfill = row['cache_after_issue'] < row['backfill_through_issue']
        forward = row['source_after_issue'] < highest
        with store._connect() as c:
            stream = c.execute('SELECT * FROM lab_capture_streams WHERE id=?', (row['stream_id'],)).fetchone()
            identity = stream['source_identity'] or None
            pending=c.execute('''SELECT issue_key FROM lab_input_rechecks WHERE stream_id=?
                AND issue_key<=? ORDER BY CASE WHEN issue_key>? THEN 0 ELSE 1 END,issue_key LIMIT 1''',
                (row['stream_id'],highest,row['recheck_after_issue'])).fetchone()
        if pending and (not backfill and not forward or row['revision']%3==0):
            lane='recheck';after=pending[0]-1;through=pending[0]
        elif backfill or forward:
            lane = 'backfill' if backfill and (not forward or row['last_lane'] != 1) else 'forward'
            after = row['cache_after_issue'] if lane == 'backfill' else row['source_after_issue']
            through = min(after + limit, row['backfill_through_issue'] if lane == 'backfill' else highest)
        else:
            # Late predictions and a temporarily unpublished draw may become
            # available after the forward watermark. Revisit the latest window
            # independently of series.capture_enabled without duplicating counts.
            lane='recheck'
            floor=max(row['first_issue'],highest-99)
            after=max(floor-1,row['recheck_after_issue'])
            if after>=highest:after=floor-1
            through=min(after+limit,highest)
        if deadline is not None and time.monotonic() >= deadline:
            return dict(result, pending=True)
        page = resolve_input_page(store, source, row['predictor_id'], first_issue=after+1,
                                  last_issue=through, now=now, expected_source_identity=identity,deadline=deadline)
        if deadline is not None and time.monotonic()>=deadline:
            return dict(result,pending=True)
        with store._connect(write=True, reserve=True) as c:
            if not policy(c, default_budget_bytes=_default_budget(store))['retain_history']:
                return result
            fresh = c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=?', (row['predictor_id'],)).fetchone()
            if fresh['revision'] != row['revision']:
                return dict(result, pending=True)
            if not c.execute("SELECT 1 FROM lab_batches WHERE predictor_id=? AND status!='deleting' LIMIT 1", (row['predictor_id'],)).fetchone():
                return result
            stream = c.execute('SELECT * FROM lab_capture_streams WHERE id=?', (row['stream_id'],)).fetchone()
            if stream['source_identity'] and stream['source_identity'] != page['source_identity']:
                raise RuleLabError('source_changed', '预测来源身份变化，不能合并长期档案', 409)
            from pc28touzhu.services.rule_lab_archive import _save_page
            old_coverage={r['issue_key']:r['class'] for r in c.execute('''SELECT v.issue_key,v.class
                FROM lab_input_coverage v WHERE stream_id=? AND issue_key>? AND issue_key<=?
                AND revision=(SELECT MAX(p.revision) FROM lab_input_coverage p
                    WHERE p.stream_id=v.stream_id AND p.issue_key=v.issue_key)''',(stream['id'],after,through))}
            _save_page(c, stream, page['draws'], page['predictions'], page['coverage'], now)
            c.execute('UPDATE lab_capture_streams SET source_identity=? WHERE id=?', (page['source_identity'], stream['id']))
            bad = [item for item in page['coverage'] if item['class'] not in COMPLETE_CLASSES]
            dates = [datetime.fromisoformat(d['open_at'].replace('Z','+00:00')).astimezone(timezone(timedelta(hours=8))).date().isoformat() for d in page['draws']]
            first_date = min([row['first_date']] + dates) if row['first_date'] and dates else min(dates) if dates else row['first_date']
            last_date = max([row['last_date']] + dates) if row['last_date'] and dates else max(dates) if dates else row['last_date']
            ranges=json.loads(row['counted_ranges_json'])
            stored_delta=gap_delta=0
            for item in page['coverage']:
                issue=int(item['issue_no']);good=item['class'] in COMPLETE_CLASSES
                counted=any(low<=issue<=high for low,high in ranges)
                old_good=counted and old_coverage.get(issue) in COMPLETE_CLASSES
                old_bad=counted and not old_good
                stored_delta+=int(good)-int(old_good)
                gap_delta+=int(not good)-int(old_bad)
            gaps=max(0,row['gap_periods']+gap_delta)
            error=('历史输入仍有 %s 期未确认，完整比较前需重新核对'%gaps) if gaps else row['permanent_error']
            cache_after = through if lane == 'backfill' else row['cache_after_issue']
            source_after = through if lane == 'forward' else row['source_after_issue']
            pending = cache_after < row['backfill_through_issue'] or source_after < highest
            state = 'partial' if gaps or error else 'collecting' if pending else 'idle'
            c.execute('''UPDATE lab_history_sources SET cache_after_issue=?,source_after_issue=?,
                highest_seen_issue=?,last_lane=?,stored_periods=stored_periods+?,gap_periods=gap_periods+?,
                first_date=?,last_date=?,state=?,error=?,recheck_after_issue=?,counted_ranges_json=?,revision=revision+1,
                updated_at=? WHERE predictor_id=?''',
                (cache_after, source_after, highest, 1 if lane=='backfill' else 2 if lane=='recheck' else 0,
                 stored_delta,gap_delta,
                 first_date,last_date,state,error,through if lane=='recheck' else row['recheck_after_issue'],
                 _dump(_merge_ranges(ranges,after+1,through)),now,row['predictor_id']))
        return dict(processed_periods=through-after, pending=pending)
    except _BudgetExhausted:
        return dict(result,pending=True)
    except RuleLabError as exc:
        _set_capture_error(store, row, exc, now, lane=lane, through=through)
        return dict(result, pending=True, error=exc.message, state='storage_paused' if exc.code=='storage_limit' else 'error')
