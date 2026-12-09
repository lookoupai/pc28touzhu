"""Versioned, bounded PC28 inputs owned by the independent simulation ledger."""
from __future__ import annotations

import hashlib
import json
import zlib
from datetime import datetime, timedelta, timezone

from pc28touzhu.services.rule_lab_store import RuleLabError

UTC = timezone.utc
SHANGHAI = timezone(timedelta(hours=8))
COMPLETE_CLASSES = frozenset(('present', 'no_prediction', 'invalid_prediction'))
COVERAGE_CLASSES = COMPLETE_CLASSES | frozenset(('waiting', 'archive_gap', 'source_retracted'))


def _dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _time(value):
    parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('档案时间必须包含时区')
    return parsed.astimezone(UTC)


def _issue(value, *, zero=False):
    text = str(value)
    if not text.isascii() or not text.isdigit() or str(int(text)) != text or not (0 if zero else 1) <= int(text) < 2**63:
        raise ValueError('档案期号无效')
    return int(text)


def _limit(value, maximum=200):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError('档案读取批量无效')
    return value


def init_schema(c):
    c.execute('''CREATE TABLE IF NOT EXISTS lab_capture_streams (
        id INTEGER PRIMARY KEY,source_key TEXT NOT NULL,predictor_id INTEGER NOT NULL,
        source_identity TEXT NOT NULL DEFAULT '',revision INTEGER NOT NULL DEFAULT 0,
        after_issue INTEGER NOT NULL DEFAULT 0,highest_seen_issue INTEGER NOT NULL DEFAULT 0,
        covered_through_issue INTEGER NOT NULL DEFAULT 0,last_success_at TEXT,
        state TEXT NOT NULL DEFAULT 'idle',error TEXT NOT NULL DEFAULT '',
        seed_after_issue INTEGER NOT NULL DEFAULT 0,seed_until_issue INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(source_key,predictor_id))''')
    c.execute('''CREATE TABLE IF NOT EXISTS lab_archive_revisions (
        id INTEGER PRIMARY KEY,observed_at TEXT NOT NULL)''')
    c.execute('''CREATE TABLE IF NOT EXISTS lab_input_versions (
        id INTEGER PRIMARY KEY,source_key TEXT NOT NULL,kind TEXT NOT NULL,predictor_id INTEGER NOT NULL,
        issue_key INTEGER NOT NULL,revision INTEGER NOT NULL REFERENCES lab_archive_revisions(id),
        content_hash TEXT NOT NULL,payload_hash TEXT NOT NULL,payload_json TEXT,payload_blob BLOB,
        observed_at TEXT NOT NULL,open_at TEXT,source_created_at TEXT,deleted INTEGER NOT NULL DEFAULT 0,
        UNIQUE(source_key,kind,predictor_id,issue_key,revision))''')
    c.execute('''CREATE INDEX IF NOT EXISTS lab_input_versions_lookup
        ON lab_input_versions(source_key,kind,predictor_id,issue_key,revision DESC)''')
    c.execute('''CREATE INDEX IF NOT EXISTS lab_input_versions_age ON lab_input_versions(observed_at,issue_key)''')
    c.execute('''CREATE TABLE IF NOT EXISTS lab_input_coverage (
        stream_id INTEGER NOT NULL REFERENCES lab_capture_streams(id),issue_key INTEGER NOT NULL,
        revision INTEGER NOT NULL REFERENCES lab_archive_revisions(id),class TEXT NOT NULL,
        checked_at TEXT NOT NULL,details_json TEXT NOT NULL,
        PRIMARY KEY(stream_id,issue_key,revision))''')
    columns={r[1] for r in c.execute('PRAGMA table_info(lab_capture_streams)')}
    if 'recheck_after_issue' not in columns:
        c.execute('ALTER TABLE lab_capture_streams ADD COLUMN recheck_after_issue INTEGER NOT NULL DEFAULT 0')
    if 'pending_recheck_after_issue' not in columns:
        c.execute('ALTER TABLE lab_capture_streams ADD COLUMN pending_recheck_after_issue INTEGER NOT NULL DEFAULT 0')
    for name, definition in (('next_poll_at', 'TEXT'), ('poll_failures', 'INTEGER NOT NULL DEFAULT 0'),
                             ('poll_state', "TEXT NOT NULL DEFAULT 'due'")):
        if name not in columns:
            c.execute('ALTER TABLE lab_capture_streams ADD COLUMN ' + name + ' ' + definition)
    input_columns={r[1] for r in c.execute('PRAGMA table_info(lab_input_versions)')}
    if 'deleted' not in input_columns:
        c.execute('ALTER TABLE lab_input_versions ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0')
    c.execute('''CREATE TABLE IF NOT EXISTS lab_input_rechecks (
        stream_id INTEGER NOT NULL REFERENCES lab_capture_streams(id),issue_key INTEGER NOT NULL,
        PRIMARY KEY(stream_id,issue_key))''')


def archive_revision(c):
    return int(c.execute('SELECT COALESCE(MAX(id),0) FROM lab_archive_revisions').fetchone()[0])


def _new_revision(c, now):
    from pc28touzhu.services.rule_lab_management import allocate_id
    _time(now)
    value=allocate_id(c,'lab_archive_revisions')
    c.execute('INSERT INTO lab_archive_revisions(id,observed_at) VALUES(?,?)',(value,now))
    return value


def _payload(row):
    if row is None:
        return None
    try:
        raw = row['payload_json'].encode() if row['payload_json'] is not None else zlib.decompress(row['payload_blob'])
        if len(raw) > 32768 or hashlib.sha256(raw).hexdigest() != row['payload_hash']:
            raise ValueError('corrupt_payload')
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError('invalid_payload')
        if 'deleted' in row.keys() and row['deleted']:
            if value.get('deleted') is not True:
                raise ValueError('invalid_tombstone')
            return None
        return value
    except (ValueError, TypeError, zlib.error, UnicodeError) as exc:
        raise RuleLabError('archive_corrupt', '实验输入档案校验失败，已保留成绩并停止续算', 409) from exc


def read_input(c, source_key, kind, predictor_id, issue_key, revision=None):
    revision = archive_revision(c) if revision is None else int(revision)
    row = c.execute('''SELECT * FROM lab_input_versions WHERE source_key=? AND kind=? AND predictor_id=?
        AND issue_key=? AND revision<=? ORDER BY revision DESC LIMIT 1''',
        (source_key,kind,int(predictor_id),int(issue_key),revision)).fetchone()
    return _payload(row)


def coverage_rows(c, stream_id, after_issue, through_issue, revision=None, *, limit=10000):
    """Bounded current coverage rows; callers verify the requested interval."""
    if type(limit) is not int or not 1 <= limit <= 40000:
        raise ValueError('覆盖读取范围无效')
    revision = archive_revision(c) if revision is None else int(revision)
    rows = c.execute('''SELECT v.* FROM lab_input_coverage v WHERE stream_id=? AND issue_key>? AND issue_key<=?
        AND revision=(SELECT MAX(p.revision) FROM lab_input_coverage p WHERE p.stream_id=v.stream_id
            AND p.issue_key=v.issue_key AND p.revision<=?) ORDER BY issue_key LIMIT ?''',
        (stream_id,int(after_issue),int(through_issue),revision,limit)).fetchall()
    return [dict(r, issue_no=str(r['issue_key']), details=json.loads(r['details_json'])) for r in rows]


def _input_content(value):
    """Ignore observation time and equivalent absent/disabled cache metadata."""
    content = {k:v for k,v in value.items() if k != 'observed_at'}
    for key in ('conflict','timing_conflict','timing_invalid'):
        if content.get(key) in (None,False,0):
            content.pop(key,None)
    if content.get('external_fetched_at') is None:
        content.pop('external_fetched_at',None)
    return content


def _coverage_content(category, details):
    # For a present prediction, these reader labels do not change coverage.
    # Missing-data reasons, archive boundaries and correction evidence remain
    # exact, and the original stored provenance is never rewritten.
    content = dict(details)
    if category == 'present':
        origin = content.get('origin')
        if origin in ('legacy_cache','verified_existing_and_current_inputs'):
            content.pop('origin')
        if origin == 'legacy_cache' and content.get('reason') == 'cached_input':
            content.pop('reason')
    return content


def _put_input(c, stream, kind, value, revision, now):
    value = dict(value)
    issue = _issue(value['issue_no'])
    predictor = 0 if kind == 'draw' else int(value['predictor_id'])
    if kind == 'prediction' and predictor != stream['predictor_id']:
        raise ValueError('档案预测来源不匹配')
    value['issue_no'] = str(issue)
    value.setdefault('observed_at', now)
    raw = _dump(value).encode()
    if len(raw) > 32768:
        raise ValueError('档案单条输入过大')
    content = _input_content(value)
    content_hash = hashlib.sha256(_dump(content).encode()).hexdigest()
    previous = c.execute('''SELECT * FROM lab_input_versions WHERE source_key=? AND kind=?
        AND predictor_id=? AND issue_key=? ORDER BY revision DESC LIMIT 1''',
        (stream['source_key'],kind,predictor,issue)).fetchone()
    if previous and not previous['deleted']:
        if previous['content_hash'] == content_hash:
            return revision
        # Existing rows used exact cache fields in their content hashes. Compare
        # their verified payload without replacing any immutable historical row.
        if _input_content(_payload(previous)) == content:
            return revision
    if revision is None:
        revision = _new_revision(c,now)
    c.execute('''INSERT INTO lab_input_versions(source_key,kind,predictor_id,issue_key,revision,content_hash,
        payload_hash,payload_json,observed_at,open_at,source_created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
        (stream['source_key'],kind,predictor,issue,revision,content_hash,hashlib.sha256(raw).hexdigest(),raw.decode(),
         value['observed_at'],value.get('open_at'),value.get('source_created_at',value.get('created_at'))))
    return revision


def _put_deleted_input(c, source_key, kind, predictor_id, issue, revision, now, correction_id, previous_hash):
    issue = _issue(issue)
    marker = dict(deleted=True, reason='source_correction', correction_id=correction_id,
        previous_input_hash=previous_hash, issue_no=str(issue))
    raw = _dump(marker).encode()
    content_hash = hashlib.sha256(raw).hexdigest()
    c.execute('''INSERT INTO lab_input_versions(source_key,kind,predictor_id,issue_key,revision,
        content_hash,payload_hash,payload_json,observed_at,open_at,source_created_at,deleted)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,1)''',
        (source_key,kind,int(predictor_id),issue,revision,content_hash,
         hashlib.sha256(raw).hexdigest(),raw.decode(),now,None,None))


def _put_coverage(c, stream_id, entry, revision, now):
    issue = _issue(entry.get('issue_no', entry.get('issue_key')))
    category = entry.get('class')
    if category not in COVERAGE_CLASSES:
        raise ValueError('档案覆盖分类无效')
    details = _dump(entry.get('details') or {})
    if len(details.encode()) > 4096:
        raise ValueError('覆盖证据过大')
    old = c.execute('''SELECT class,details_json FROM lab_input_coverage WHERE stream_id=? AND issue_key=?
        ORDER BY revision DESC LIMIT 1''',(stream_id,issue)).fetchone()
    if old and old['class'] == category and (
            old['details_json'] == details or
            _coverage_content(category,json.loads(old['details_json'])) ==
            _coverage_content(category,json.loads(details))):
        return revision
    if revision is None:
        revision = _new_revision(c,now)
    c.execute('''INSERT INTO lab_input_coverage(stream_id,issue_key,revision,class,checked_at,details_json)
        VALUES(?,?,?,?,?,?)''',(stream_id,issue,revision,category,now,details))
    return revision


def _save_page(c, stream, draws, predictions, coverage, now):
    # Allocate one page revision only when an input or coverage fact changes.
    # Stream liveness/cursors and pending rechecks still advance on no-op polls.
    revision = None
    for row in draws:
        revision = _put_input(c,stream,'draw',row,revision,now)
    for row in predictions:
        revision = _put_input(c,stream,'prediction',row,revision,now)
        if row.get('status')=='pending' or not row.get('settled_at'):
            c.execute('INSERT OR IGNORE INTO lab_input_rechecks(stream_id,issue_key) VALUES(?,?)',(stream['id'],int(row['issue_no'])))
        else:c.execute('DELETE FROM lab_input_rechecks WHERE stream_id=? AND issue_key=?',(stream['id'],int(row['issue_no'])))
    for row in coverage:
        revision = _put_coverage(c,stream['id'],row,revision,now)
    return revision if revision is not None else archive_revision(c)


def _cached_page(c, stream, first, last, *, limit):
    rows = c.execute('''SELECT * FROM lab_draws WHERE issue_key>=? AND issue_key<=?
        ORDER BY issue_key LIMIT ?''',(first,last,limit)).fetchall()
    draws, predictions, coverage = [], [], []
    for row in rows:
        draw = dict(row)
        draw['triplet'] = json.loads(draw.pop('triplet_json'))
        draw.pop('issue_key',None)
        draws.append(draw)
        prediction = c.execute('SELECT * FROM lab_predictions WHERE predictor_id=? AND issue_key=?',
            (stream['predictor_id'],row['issue_key'])).fetchone()
        if prediction:
            value = dict(prediction);value.pop('issue_key',None);predictions.append(value)
        category = 'archive_gap' if row['conflict'] or (prediction and prediction['conflict']) else 'present' if prediction else 'waiting'
        coverage.append(dict(issue_no=row['issue_no'], **{'class':category}, details={'origin':'legacy_cache',
            'reason':'cached_input' if prediction else 'missing_cache_needs_source_check'}))
    return draws,predictions,coverage


def ensure_stream(c, predictor_id, last_issue, now, history_start_issue=None, source_key='pc28-upstream'):
    if type(predictor_id) is not int or predictor_id <= 0:
        raise ValueError('预测来源无效')
    last = _issue(last_issue,zero=True)
    # A completed history is a result, not a seed for another history archive.
    first=max(1,last-99)
    from pc28touzhu.services.rule_lab_management import allocate_id
    if not c.execute('SELECT 1 FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',(source_key,predictor_id)).fetchone():
        c.execute('''INSERT INTO lab_capture_streams(id,source_key,predictor_id,after_issue,highest_seen_issue,
            covered_through_issue,seed_after_issue,seed_until_issue,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)''',
            (allocate_id(c,'lab_capture_streams'),source_key,predictor_id,last,last,last,last,last,now,now))
    stream = dict(c.execute('SELECT * FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',
        (source_key,predictor_id)).fetchone())
    # Only the boundary feature window is copied. New input is captured forward.
    draws,predictions,coverage = _cached_page(c,stream,max(1,last-99),last,limit=100)
    if draws:
        _save_page(c,stream,draws,predictions,coverage,now)
    c.execute('''UPDATE lab_capture_streams SET seed_after_issue=MAX(seed_until_issue,?),
        seed_until_issue=MAX(seed_until_issue,?),highest_seen_issue=MAX(highest_seen_issue,?),updated_at=? WHERE id=?''',
        (last,last,last,now,stream['id']))
    stream = dict(c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(stream['id'],)).fetchone())
    stream['archive_revision'] = archive_revision(c)
    return stream


def seed_cache_page(c, stream_id, *, limit=200, now):
    limit = _limit(limit)
    stream = c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(stream_id,)).fetchone()
    if stream is None:
        raise RuleLabError('not_found','输入采集来源不存在',404)
    if stream['seed_after_issue']<stream['seed_until_issue']:
        c.execute('UPDATE lab_capture_streams SET seed_after_issue=seed_until_issue,updated_at=? WHERE id=?',(now,stream_id))
    return dict(seeded=0,done=True,archive_revision=archive_revision(c))


def _advance_coverage(c, stream_id, current, through):
    # Each page is bounded. A repaired early gap can uncover previously saved pages.
    rows = coverage_rows(c,stream_id,current,through,limit=40000)
    result = current
    for row in rows:
        if row['issue_key'] != result+1 or row['class'] not in COMPLETE_CLASSES:
            break
        result = row['issue_key']
    return result


def _capture_state(c, stream_id, covered):
    gap = c.execute('''SELECT x.class FROM lab_input_coverage x WHERE stream_id=? AND issue_key>?
        AND revision=(SELECT MAX(p.revision) FROM lab_input_coverage p WHERE p.stream_id=x.stream_id AND p.issue_key=x.issue_key)
        AND class NOT IN ('present','no_prediction','invalid_prediction','source_retracted') ORDER BY issue_key LIMIT 1''',
        (stream_id,covered)).fetchone()
    if gap and gap[0]=='archive_gap':
        return 'archive_gap','部分所需输入缺失，无法声明连续覆盖'
    if gap:
        return 'waiting_inputs','部分输入尚未发布，等待重试'
    return 'idle',''


def commit_capture(store, stream_id, expected_revision, *, draws, predictions, coverage, next_issue, now,
                   highest_seen_issue=None, source_identity=None, poll_kind=None, has_more=False):
    if len(draws)>200 or len(predictions)>200 or len(coverage)>400:
        raise ValueError('单次档案采集超过批量限制')
    store._require_space(reserve=True)
    with store._connect(write=True,reserve=True) as c:
        stream = c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(stream_id,)).fetchone()
        if stream is None:
            raise RuleLabError('not_found','输入采集来源不存在',404)
        c.execute("INSERT INTO lab_runtime(key,value_json) VALUES('capture_last_stream',?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",(json.dumps(stream_id),))
        if stream['revision'] != expected_revision:
            return dict(committed=False,reason='stale_revision',revision=stream['revision'],archive_revision=archive_revision(c),covered_through_issue=stream['covered_through_issue'])
        identity = source_identity or stream['source_identity']
        if stream['source_identity'] and identity != stream['source_identity']:
            raise RuleLabError('source_changed','预测来源身份发生变化，不能合并到原输入档案',409)
        if c.execute('SELECT 1 FROM lab_series WHERE stream_id=? LIMIT 1',(stream_id,)).fetchone():
            from pc28touzhu.services.rule_lab_retention import input_dependencies,input_required
            protection=input_dependencies(c)
            opened={int(value['issue_no']):value.get('open_at') for value in draws}
            def needed(value,kind):
                issue=int(value['issue_no'])
                return issue>stream['after_issue'] or input_required(protection,kind,stream['predictor_id'],issue,opened.get(issue))
            draws=[value for value in draws if needed(value,'draw')]
            predictions=[value for value in predictions if needed(value,'prediction')]
            coverage=[value for value in coverage if needed(value,'prediction')]
        previous_revision = archive_revision(c)
        revision = _save_page(c,stream,draws,predictions,coverage,now)
        scanned_issues={int(row['issue_no']) for row in draws}
        attempted_pending=c.execute('''SELECT issue_key FROM lab_input_rechecks WHERE stream_id=?
            ORDER BY CASE WHEN issue_key>? THEN 0 ELSE 1 END,issue_key LIMIT 1''',
            (stream_id,stream['pending_recheck_after_issue'])).fetchone()
        if attempted_pending and attempted_pending[0] in scanned_issues:
            c.execute('UPDATE lab_capture_streams SET pending_recheck_after_issue=? WHERE id=?',(attempted_pending[0],stream_id))
        after = max(stream['after_issue'],_issue(next_issue,zero=True) if next_issue not in (None,'') else stream['after_issue'])
        highest = max(stream['highest_seen_issue'],_issue(highest_seen_issue,zero=True) if highest_seen_issue is not None else after)
        covered = _advance_coverage(c,stream_id,stream['covered_through_issue'],after)
        scanned=_issue(next_issue,zero=True) if next_issue not in (None,'') else stream['after_issue']
        recheck=stream['recheck_after_issue']
        if scanned<=stream['after_issue']:
            recheck=scanned if scanned<stream['after_issue'] else max(0,after-20)
        state,error=_capture_state(c,stream_id,covered)
        c.execute('''UPDATE lab_capture_streams SET revision=revision+1,after_issue=?,highest_seen_issue=?,
            covered_through_issue=?,source_identity=?,last_success_at=?,updated_at=?,state=?,error=?,recheck_after_issue=? WHERE id=?''',
            (after,highest,covered,identity,now,now,state,error,recheck,stream_id))
        if state=='idle':
            # A recovered source must clear the propagated failure even when
            # no new calculation segment is due yet. Keep schedules unchanged.
            c.execute('''UPDATE lab_series SET state=COALESCE(
                (SELECT status FROM lab_segments g WHERE g.series_id=lab_series.id
                    AND status IN ('queued','running','paused') LIMIT 1),
                CASE WHEN capture_enabled=0 THEN 'disabled'
                    WHEN EXISTS(SELECT 1 FROM lab_continuation_requests r WHERE r.series_id=lab_series.id
                        AND kind='append' AND status='waiting_inputs') THEN 'waiting_inputs' ELSE 'idle' END),
                error='',revision=revision+1,updated_at=?
                WHERE stream_id=? AND state='source_unavailable' ''',(now,stream_id))
        if poll_kind is not None:
            progressed = (after > stream['after_issue'] or covered > stream['covered_through_issue']
                          or revision > previous_revision)
            # A full overlap page is not evidence of forward backlog. Repairs
            # may continue quickly only when this transaction changed inputs.
            backlog = after < highest or (has_more and scanned < highest)
            seed_pending = stream['seed_after_issue'] < stream['seed_until_issue']
            if seed_pending or (backlog and progressed):
                delay, failures, poll_state = .25, 0, 'catching_up'
            elif not progressed and (backlog or poll_kind == 'repair'):
                failures = min(stream['poll_failures'] + 1, 3)
                delay, poll_state = 15 * 2 ** (failures - 1), 'retry'
            else:
                delay, failures, poll_state = 15, 0, 'waiting'
            next_poll = (_time(now) + timedelta(seconds=delay)).isoformat().replace('+00:00', 'Z')
            c.execute('UPDATE lab_capture_streams SET next_poll_at=?,poll_failures=?,poll_state=? WHERE id=?',
                      (next_poll, failures, poll_state, stream_id))
        return dict(committed=True,revision=expected_revision+1,archive_revision=revision,covered_through_issue=covered)


def _capture_verified_range(source, predictor_id, after_issue, now):
    cursor = _issue(after_issue,zero=True)
    draws=[];predictions=[];coverage=[];source_identity=None
    highest_seen=cursor
    for _ in range(256):
        page=source.capture_page(predictor_id,after_issue=str(cursor),limit=200,observed_at=now)
        identity=page.get('source_identity')
        if not identity or (source_identity and identity!=source_identity):
            raise RuleLabError('source_changed','分页采集期间预测来源身份发生变化',409)
        source_identity=identity
        page_draws=page['draws'];page_coverage=page['coverage']
        if any(row['class']=='archive_gap' for row in page_coverage):
            raise RuleLabError('archive_gap','更正后的源数据仍存在期号或预测缺档',409)
        page_issues=[_issue(row['issue_no']) for row in page_draws]
        coverage_issues=[_issue(row['issue_no']) for row in page_coverage]
        if page_issues!=coverage_issues:
            raise RuleLabError('archive_gap','采集页没有为每期开奖提供一条覆盖证明',409)
        expected=list(range(cursor+1,cursor+1+len(page_issues)))
        if page_issues!=expected:
            raise RuleLabError('archive_gap','更正后的源数据从已覆盖水位起仍不连续',409)
        if page_draws and _issue(page['next_issue'])!=page_issues[-1]:
            raise RuleLabError('source_changed','采集页游标与实际开奖期号不一致',409)
        if page_draws:
            cursor=page_issues[-1]
        highest_seen=_issue(page['highest_seen_issue'],zero=True)
        if highest_seen<cursor:
            raise RuleLabError('source_changed','源期号水位低于本次采集游标',409)
        draws.extend(page_draws)
        predictions.extend(page['predictions'])
        coverage.extend(page_coverage)
        if not page['has_more']:
            if cursor!=highest_seen:
                raise RuleLabError('archive_gap','源库最高期号尚未完整采集',409)
            break
    else:
        raise RuleLabError('resource_limit','源校正范围超过单次重基线读取预算',409)

    waiting_seen=False
    for item in coverage:
        if item['class']=='waiting':
            waiting_seen=True
        elif waiting_seen:
            raise RuleLabError('source_changed','未发布开奖之后又出现了已发布期号',409)
        elif item['class'] not in COMPLETE_CLASSES:
            raise RuleLabError('archive_gap','源校正范围包含未确认的覆盖状态',409)
    return dict(draws=draws,predictions=predictions,coverage=coverage,
        next_issue=str(cursor),highest_seen_issue=str(highest_seen),source_identity=source_identity)


def reconcile_corrected_streams(store, source, stream_ids, *, correction_id,
                                retracted_coverage, withdrawn_inputs, now):
    """Rebase shared capture watermarks after an audited upstream source correction."""
    if not isinstance(correction_id,str) or not correction_id.strip() or len(correction_id)>120:
        raise ValueError('来源更正标识无效')
    if not isinstance(stream_ids,(list,tuple)) or not stream_ids or len(set(stream_ids))!=len(stream_ids):
        raise ValueError('来源流列表无效')
    if not isinstance(retracted_coverage,(list,tuple)) or not retracted_coverage:
        raise ValueError('缺少要撤回的覆盖证据')
    if not isinstance(withdrawn_inputs,(list,tuple)) or not withdrawn_inputs:
        raise ValueError('缺少要撤回的输入版本证据')
    _time(now)
    snapshots=[]
    with store._connect() as c:
        for stream_id in stream_ids:
            stream=c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(stream_id,)).fetchone()
            if stream is None:
                raise RuleLabError('not_found','输入采集来源不存在',404)
            if int(stream['after_issue'])<int(stream['covered_through_issue']):
                raise RuleLabError('invalid_transition','采集流游标落后于已验证覆盖水位',409)
            active=c.execute('''SELECT 1 FROM lab_segments g JOIN lab_series s ON s.id=g.series_id
                WHERE s.stream_id=? AND g.status IN ('queued','running','paused') LIMIT 1''',(stream_id,)).fetchone()
            if active:
                raise RuleLabError('segment_active','该输入流仍有追加段运行，暂不能重基线',409)
            snapshots.append(dict(stream))
    source_keys={item['source_key'] for item in snapshots}
    if len(source_keys)!=1:
        raise RuleLabError('invalid_input','重基线的采集流必须属于同一来源',409)

    captures=[]
    for stream in snapshots:
        page=_capture_verified_range(source,stream['predictor_id'],stream['covered_through_issue'],now)
        if page['source_identity']!=stream['source_identity']:
            raise RuleLabError('source_changed','源更正后的来源身份与原归档不同',409)
        retracted_keys={_issue(item['issue_no']) for item in retracted_coverage}
        captured_keys={_issue(item['issue_no']) for item in page['coverage']}
        if retracted_keys & captured_keys:
            raise RuleLabError('invalid_input','撤回的期号仍出现在更正后的源数据中',409)
        captures.append(dict(stream=stream,page=page))

    draw_manifests=[[(row['issue_no'],row['input_hash']) for row in item['page']['draws']] for item in captures]
    if any(manifest!=draw_manifests[0] for manifest in draw_manifests[1:]):
        raise RuleLabError('source_changed','共享来源的开奖输入在重基线期间发生变化',409)

    store._require_space(reserve=True)
    with store._connect(write=True,reserve=True) as c:
        current=[]
        for snapshot in snapshots:
            row=c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(snapshot['id'],)).fetchone()
            if row is None or row['revision']!=snapshot['revision']:
                raise RuleLabError('stale_revision','采集流在重基线前已变化，请重新预览',409)
            if row['source_identity']!=snapshot['source_identity'] or row['covered_through_issue']!=snapshot['covered_through_issue']:
                raise RuleLabError('source_changed','采集流边界或来源身份已变化，请重新核对',409)
            active=c.execute('''SELECT 1 FROM lab_segments g JOIN lab_series s ON s.id=g.series_id
                WHERE s.stream_id=? AND g.status IN ('queued','running','paused') LIMIT 1''',(row['id'],)).fetchone()
            if active:
                raise RuleLabError('segment_active','该输入流已有追加段开始，重基线已取消',409)
            current.append(dict(row))

        for marker in retracted_coverage:
            issue=_issue(marker['issue_no'])
            expected_class=marker['expected_class']
            expected_details=marker['expected_details']
            if expected_class not in ('archive_gap','waiting','no_prediction','invalid_prediction','present'):
                raise ValueError('旧覆盖类型无效')
            for stream in current:
                old=c.execute('''SELECT class,details_json FROM lab_input_coverage WHERE stream_id=? AND issue_key=?
                    ORDER BY revision DESC LIMIT 1''',(stream['id'],issue)).fetchone()
                if old is None:
                    continue
                if old['class']=='source_retracted':
                    details=json.loads(old['details_json'])
                    if details.get('correction_id')==correction_id:
                        continue
                if old['class']!=expected_class or json.loads(old['details_json'])!=expected_details:
                    raise RuleLabError('source_changed','待撤回的覆盖记录与预期更正不一致',409)

        for item in withdrawn_inputs:
            kind=item['kind'];predictor_id=int(item['predictor_id']);issue=_issue(item['issue_no'])
            if kind not in ('draw','prediction') or (kind=='draw' and predictor_id!=0):
                raise ValueError('待撤回的输入类型无效')
            prior=read_input(c,current[0]['source_key'],kind,predictor_id,issue)
            if prior is not None and prior.get('input_hash')!=item['expected_input_hash']:
                raise RuleLabError('source_changed','待撤回的输入版本与预期更正不一致',409)
            if prior is None:
                latest=c.execute('''SELECT deleted,payload_json FROM lab_input_versions WHERE source_key=? AND kind=?
                    AND predictor_id=? AND issue_key=? ORDER BY revision DESC LIMIT 1''',
                    (current[0]['source_key'],kind,predictor_id,issue)).fetchone()
                if latest and latest['deleted']:
                    marker=json.loads(latest['payload_json'] or '{}')
                    if marker.get('correction_id')!=correction_id:
                        raise RuleLabError('source_changed','该输入期号已有另一条撤回记录',409)
            if any(issue==_issue(row['issue_no']) for capture in captures for row in capture['page']['draws']):
                raise RuleLabError('source_changed','撤回期号仍存在于更正后的开奖数据中',409)

        correction_revision=_new_revision(c,now)
        for item in withdrawn_inputs:
            kind=item['kind'];predictor_id=int(item['predictor_id']);issue=_issue(item['issue_no'])
            latest=c.execute('''SELECT deleted,payload_json FROM lab_input_versions WHERE source_key=? AND kind=?
                AND predictor_id=? AND issue_key=? ORDER BY revision DESC LIMIT 1''',
                (current[0]['source_key'],kind,predictor_id,issue)).fetchone()
            if not latest or not latest['deleted']:
                _put_deleted_input(c,current[0]['source_key'],kind,predictor_id,issue,
                    correction_revision,now,correction_id,item['expected_input_hash'])

        for stream in current:
            for marker in retracted_coverage:
                details=dict(reason='superseded_by_source_correction',correction_id=correction_id,
                    previous_class=marker['expected_class'],previous_details=marker['expected_details'])
                _put_coverage(c,stream['id'],dict(issue_no=marker['issue_no'],
                    **{'class':'source_retracted'},details=details),correction_revision,now)
                c.execute('DELETE FROM lab_input_rechecks WHERE stream_id=? AND issue_key=?',
                    (stream['id'],_issue(marker['issue_no'])))

        results=[]
        for capture in captures:
            old=next(row for row in current if row['id']==capture['stream']['id'])
            page=capture['page']
            _save_page(c,old,page['draws'],page['predictions'],page['coverage'],now)
            after=_issue(page['next_issue'],zero=True)
            highest=_issue(page['highest_seen_issue'],zero=True)
            covered=_advance_coverage(c,old['id'],old['covered_through_issue'],after)
            state,error=_capture_state(c,old['id'],covered)
            if state=='archive_gap':
                raise RuleLabError('archive_gap','更正后的采集范围仍未形成连续覆盖',409)
            recheck=max(0,after-20)
            c.execute('''UPDATE lab_capture_streams SET revision=revision+1,after_issue=?,highest_seen_issue=?,
                covered_through_issue=?,source_identity=?,last_success_at=?,updated_at=?,state=?,error=?,recheck_after_issue=?
                WHERE id=?''',(after,highest,covered,old['source_identity'],now,now,state,error,recheck,old['id']))
            c.execute('''UPDATE lab_series SET state='idle',error='',revision=revision+1,updated_at=? WHERE stream_id=?''',
                (now,old['id']))
            c.execute('''UPDATE lab_studies SET error='',updated_at=? WHERE id IN
                (SELECT owner_id FROM lab_series WHERE stream_id=? AND owner_kind='study')''',(now,old['id']))
            results.append(dict(stream_id=old['id'],predictor_id=old['predictor_id'],after_issue=after,
                highest_seen_issue=highest,covered_through_issue=covered,state=state))
        return dict(correction_id=correction_id,correction_revision=correction_revision,streams=results)


def _unrecorded_consumer_gap(c, stream):
    """Find absent coverage still needed by a consumer of an advanced stream.

    Retention can remove already consumed input before an older batch/study
    joins the same source. Stream high watermarks prove forward capture only;
    they do not prove that every new consumer's earlier interval is retained.
    Discover holes from current consumers, without rewinding shared watermarks
    or fetching completed history that no consumer needs anymore.
    """
    consumers = c.execute('''SELECT b.cursor_json FROM lab_series s
        JOIN lab_batches b ON s.owner_kind='batch' AND b.id=s.owner_id
        WHERE s.stream_id=? AND s.capture_enabled=1 AND s.state!='deleting' AND b.status!='deleting'
        UNION ALL
        SELECT b.cursor_json FROM lab_series s
        JOIN lab_study_batches sb ON s.owner_kind='study' AND sb.study_id=s.owner_id
        JOIN lab_batches b ON b.id=sb.batch_id
        WHERE s.stream_id=? AND s.capture_enabled=1 AND s.state!='deleting' AND b.status!='deleting' ''',
        (stream['id'], stream['id'])).fetchall()
    frontiers = []
    for row in consumers:
        last = str(json.loads(row['cursor_json']).get('last_issue_no') or '')
        if last.isascii() and last.isdigit() and 0 < int(last) < stream['after_issue']:
            frontiers.append(int(last))
    if not frontiers:
        return None
    first = min(frontiers) + 1
    if not c.execute('SELECT 1 FROM lab_input_coverage WHERE stream_id=? AND issue_key=? LIMIT 1',
                     (stream['id'], first)).fetchone():
        return first
    missing = c.execute('''SELECT v.issue_key+1 FROM lab_input_coverage v
        WHERE v.stream_id=? AND v.issue_key>=? AND v.issue_key<?
        AND NOT EXISTS (SELECT 1 FROM lab_input_coverage n
            WHERE n.stream_id=v.stream_id AND n.issue_key=v.issue_key+1)
        ORDER BY v.issue_key LIMIT 1''', (stream['id'], first, stream['after_issue'])).fetchone()
    return missing[0] if missing else None


def capture_work_items(store, *, now, limit=10):
    limit = _limit(limit,50)
    with store._connect() as c:
        saved=c.execute("SELECT value_json FROM lab_runtime WHERE key='capture_last_stream'").fetchone()
        previous=int(json.loads(saved[0])) if saved else 0
        rows = c.execute('''SELECT s.* FROM lab_capture_streams s
            WHERE (s.next_poll_at IS NULL OR julianday(s.next_poll_at)<=julianday(?)) AND EXISTS (
            SELECT 1 FROM lab_series r WHERE r.stream_id=s.id AND r.capture_enabled=1)
            ORDER BY CASE WHEN s.id>? THEN 0 ELSE 1 END,s.id LIMIT ?''',(now,previous,limit)).fetchall()
        result=[]
        for row in rows:
            item=dict(row)
            pending=c.execute('''SELECT issue_key FROM lab_input_rechecks WHERE stream_id=?
                ORDER BY CASE WHEN issue_key>? THEN 0 ELSE 1 END,issue_key LIMIT 1''',
                (row['id'],row['pending_recheck_after_issue'])).fetchone()
            missing=c.execute('''SELECT x.issue_key FROM lab_input_coverage x WHERE stream_id=?
                AND revision=(SELECT MAX(p.revision) FROM lab_input_coverage p WHERE p.stream_id=x.stream_id AND p.issue_key=x.issue_key)
                AND class IN ('waiting','archive_gap') ORDER BY issue_key LIMIT 1''',(row['id'],)).fetchone()
            repair = missing[0] if missing else None
            if row['revision'] % 2 == 0:
                absent = _unrecorded_consumer_gap(c, row)
                if absent is not None:
                    repair = min(repair, absent) if repair is not None else absent
            # Recheck a small overlap even after catching up, to observe status/revisions.
            # Forward capture must progress even at the supported page_size=1.
            # Recheck an overlap only after catching the current source horizon.
            forward=row['after_issue']<row['highest_seen_issue']
            # Alternate repair and forward capture so an unrecoverable old gap
            # does not prevent preserving newly available source inputs.
            if pending and row['revision']%3==1:
                item['capture_after_issue']=max(0,pending[0]-1)
                item['capture_kind']='recheck'
            elif repair is not None and row['revision']%2==0:
                item['capture_after_issue']=max(0,repair-1)
                item['capture_kind']='repair'
            elif forward:
                item['capture_after_issue']=row['after_issue']
                item['capture_kind']='forward'
            else:
                item['capture_after_issue']=max(0,row['after_issue']-20,min(row['recheck_after_issue'],row['after_issue']))
                item['capture_kind']='overlap'
            result.append(item)
        return result


def capture_status(store, *, now):
    """Only stream metadata: do not discover gaps or rebuild input dependencies."""
    with store._connect() as c:
        row = c.execute('''SELECT COUNT(*) AS enabled_streams,
            COALESCE(SUM(s.next_poll_at IS NULL OR julianday(s.next_poll_at)<=julianday(?)),0) AS due_streams,
            MIN(s.next_poll_at) AS next_poll_at,
            COALESCE(SUM(s.poll_state='retry'),0) AS retrying_streams,
            COALESCE(SUM(s.after_issue<s.highest_seen_issue OR s.seed_after_issue<s.seed_until_issue
                         OR s.poll_state='catching_up'),0) AS backlog_streams
            FROM lab_capture_streams s WHERE EXISTS (
                SELECT 1 FROM lab_series r WHERE r.stream_id=s.id AND r.capture_enabled=1)''', (now,)).fetchone()
        return dict(row)


class ArchiveSource:
    """A frozen local input view. Live source authorization belongs to the caller."""
    def __init__(self, store, predictor_id, archive_revision, cutoff_issue, cutoff_at, *,
                 source_key='pc28-upstream',baseline_revision=None,baseline_through_issue=None,warm_inputs=None):
        self.store,self.predictor_id=store,int(predictor_id)
        self.revision=int(archive_revision);self.cutoff_issue=_issue(cutoff_issue,zero=True)
        self.cutoff_at=cutoff_at;_time(cutoff_at)
        self.source_key=source_key
        self.baseline_revision=int(baseline_revision) if baseline_revision is not None else self.revision
        self.baseline_through_issue=int(baseline_through_issue) if baseline_through_issue is not None else 0
        self.warm_inputs=dict(warm_inputs or {})
        self._input_cache={}
        self._coverage_cache={}
        self._stream_id_loaded=False
        self._stream_id=None

    @staticmethod
    def _remember(cache,key,value):
        cache[key]=value
        if len(cache)>500:
            cache.pop(next(iter(cache)))

    def _cached_input(self,c,kind,predictor_id,issue,revision):
        key=(kind,int(predictor_id),int(issue),int(revision))
        if key not in self._input_cache:
            self._remember(self._input_cache,key,
                read_input(c,self.source_key,kind,predictor_id,issue,revision))
        value=self._input_cache[key]
        return dict(value) if value is not None else None

    def _revision_for(self, issue):
        return self.baseline_revision if int(issue)<=self.baseline_through_issue else self.revision

    def _warm_prediction(self,c,issue,warm):
        value=warm.get('prediction')
        if value is None:return None
        value=dict(value)
        observed=self._cached_input(c,'prediction',self.predictor_id,issue,self.revision)
        # Settlement publication is allowed to advance for unchanged prediction
        # content. Direction or creation-time revisions never alter old warm data.
        if observed and observed.get('input_hash')==value.get('input_hash') and observed.get('settled_at'):
            value['settled_at']=observed['settled_at'];value['status']=observed.get('status',value['status'])
        return value

    def _rows(self,kind,predictor,where,params,limit,reverse=False):
        with self.store._connect() as c:
            rows=c.execute('''SELECT v.* FROM lab_input_versions v WHERE source_key=? AND kind=? AND predictor_id=?
                AND issue_key<=? AND '''+where+''' AND revision=(SELECT MAX(p.revision) FROM lab_input_versions p
                    WHERE p.source_key=v.source_key AND p.kind=v.kind AND p.predictor_id=v.predictor_id AND p.issue_key=v.issue_key
                    AND p.revision<=CASE WHEN v.issue_key<=? THEN ? ELSE ? END)
                ORDER BY issue_key '''+('DESC' if reverse else 'ASC')+' LIMIT ?',
                [self.source_key,kind,predictor,self.cutoff_issue]+list(params)+
                [self.baseline_through_issue,self.baseline_revision,self.revision,limit]).fetchall()
        values=[]
        for row in rows:
            key=str(row['issue_key']);override=self.warm_inputs.get(key)
            if override is not None:
                value=override.get(kind)
            else:
                issue=int(row['issue_key'])
                revision=self._revision_for(issue)
                key=(kind,int(predictor),issue,revision)
                if key not in self._input_cache:
                    self._remember(self._input_cache,key,_payload(row))
                value=self._input_cache[key]
            if value is not None:values.append(dict(value))
        # Checkpoints retain a boundary even if the original hot rows were pruned.
        if kind=='draw':
            by_issue={int(v['issue_no']):v for v in values}
            for key,entry in self.warm_inputs.items():
                issue=int(key);value=entry.get('draw')
                if value is None or issue>self.cutoff_issue:continue
                included=(where=='1=1' or (where=='issue_key<?' and issue<int(params[0]))
                    or (where=='issue_key>? AND issue_key<?' and int(params[0])<issue<int(params[1]))
                    or (where=='open_at>=?' and value['open_at']>=params[0]))
                if included:by_issue[issue]=dict(value)
            values=[by_issue[k] for k in sorted(by_issue,reverse=reverse)[:limit]]
        return values

    def _visible_draw(self,row):
        return row is not None and _time(row['open_at'])<=_time(self.cutoff_at) and _time(row['source_created_at'])<=_time(self.cutoff_at)

    def get_predictor(self,predictor_id):
        return dict(id=self.predictor_id,name='已保存的实验输入') if predictor_id==self.predictor_id else None

    def get_draw_by_issue(self,issue_no,*,observed_at):
        issue=_issue(issue_no)
        if issue>self.cutoff_issue:return None
        if str(issue) in self.warm_inputs:row=self.warm_inputs[str(issue)].get('draw')
        else:
            with self.store._connect() as c:
                row=self._cached_input(c,'draw',0,issue,self._revision_for(issue))
        return row if self._visible_draw(row) else None

    def latest_draw(self,*,observed_at):
        rows=self._rows('draw',0,'1=1',[],1,reverse=True)
        return rows[0] if rows and self._visible_draw(rows[0]) else None

    def draws_page(self,*,after_issue='',before_issue=None,limit=200,observed_at):
        limit=_limit(limit);after=_issue(after_issue,zero=True) if after_issue else 0
        before=_issue(before_issue) if before_issue is not None else self.cutoff_issue+1
        rows=self._rows('draw',0,'issue_key>? AND issue_key<?',[after,before],limit)
        items=[r for r in rows if self._visible_draw(r)]
        return dict(items=items,next_issue=rows[-1]['issue_no'] if rows else None,scanned_count=len(rows),has_more=len(rows)==limit,skip_counts={})

    def history_draws(self,*,before_issue,limit=100,observed_at):
        limit=_limit(limit,100);before=_issue(before_issue)
        rows=self._rows('draw',0,'issue_key<?',[before],limit,reverse=True)
        items=[r for r in reversed(rows) if self._visible_draw(r)]
        return dict(items=items,next_issue=rows[-1]['issue_no'] if rows else None,scanned_count=len(rows),has_more=len(rows)==limit,skip_counts={})

    def get_predictions(self,predictor_id,issue_nos,*,observed_at):
        if predictor_id!=self.predictor_id or len(issue_nos)>200:
            raise ValueError('档案预测读取范围无效')
        issues=list(dict.fromkeys(_issue(i) for i in issue_nos));items=[];skips={}
        with self.store._connect() as c:
            if not self._stream_id_loaded:
                stream=c.execute('SELECT id FROM lab_capture_streams WHERE source_key=? AND predictor_id=?',
                    (self.source_key,self.predictor_id)).fetchone()
                self._stream_id=stream['id'] if stream else None
                self._stream_id_loaded=True
            for issue in issues:
                if issue>self.cutoff_issue:continue
                revision=self._revision_for(issue)
                warm=self.warm_inputs.get(str(issue))
                coverage_class=warm['coverage'] if warm is not None else None
                coverage_key=(self._stream_id,issue,revision)
                if warm is None:
                    if coverage_key not in self._coverage_cache:
                        row=c.execute('''SELECT class FROM lab_input_coverage WHERE stream_id=? AND issue_key=?
                            AND revision<=? ORDER BY revision DESC LIMIT 1''',
                            (self._stream_id if self._stream_id is not None else -1,issue,revision)).fetchone()
                        self._remember(self._coverage_cache,coverage_key,row['class'] if row else None)
                    coverage_class=self._coverage_cache[coverage_key]
                if coverage_class not in COMPLETE_CLASSES:
                    raise RuleLabError('archive_gap','所需预测输入尚未完整保存，已保留当前模拟进度',409)
                if coverage_class!='present':
                    if coverage_class=='invalid_prediction':skips['invalid_prediction']=skips.get('invalid_prediction',0)+1
                    continue
                row=self._warm_prediction(c,issue,warm) if warm is not None else self._cached_input(
                    c,'prediction',self.predictor_id,issue,revision)
                if row is None:
                    raise RuleLabError('archive_gap','已保存的预测覆盖缺少对应内容，不能继续模拟',409)
                if _time(row['created_at'])>_time(self.cutoff_at):continue
                if row.get('settled_at') and _time(row['settled_at'])>_time(self.cutoff_at):
                    row={**row,'status':'pending','settled_at':None}
                items.append(row)
        return dict(items=items,skip_counts=skips)

    def find_start_issue(self,start_date,*,observed_at):
        boundary=datetime.fromisoformat(start_date).replace(tzinfo=SHANGHAI).astimezone(UTC).isoformat().replace('+00:00','Z')
        rows=self._rows('draw',0,'open_at>=?',[boundary],1)
        return rows[0]['issue_no'] if rows and self._visible_draw(rows[0]) else None

    def get_history(self,predictor_id,*,before_issue,limit=100,include_timing=False):
        draws=self.history_draws(before_issue=before_issue,limit=limit,observed_at=self.cutoff_at)['items']
        predictions={p['issue_no']:p for p in self.get_predictions(predictor_id,[d['issue_no'] for d in draws],observed_at=self.cutoff_at)['items']}
        result=[]
        for d in draws:
            p=predictions.get(d['issue_no']) or {}
            result.append(dict(issue_no=d['issue_no'],open_at=d['open_at'],draw_available_at=d['source_created_at'],triplet=d['triplet'],
                prediction_created_at=p.get('created_at'),prediction_settled_at=p.get('settled_at'),
                prediction_values={k:p.get(k) for k in ('big_small','odd_even','combo')},draw_conflict=bool(d.get('conflict')),
                prediction_conflict=bool(p.get('conflict')),conflict=bool(d.get('conflict') or p.get('conflict')),
                **(dict(prediction_external_fetched_at=p.get('external_fetched_at'),prediction_timing_conflict=bool(p.get('timing_invalid') or p.get('timing_conflict'))) if include_timing else {})))
        return result

    def input_evidence(self,predictor_id,issue_no,*,include_timing=False):
        draw=self.get_draw_by_issue(issue_no,observed_at=self.cutoff_at)
        predictions=self.get_predictions(predictor_id,[issue_no],observed_at=self.cutoff_at)['items']
        prediction=predictions[0] if predictions else None
        if draw:
            draw={k:draw.get(k) for k in ('issue_no','open_at','source_created_at','input_hash','conflict')} | {'triplet_json':_dump(draw['triplet'])}
        if prediction:
            fields=('predictor_id','issue_no','created_at','settled_at','status','big_small','odd_even','combo','input_hash','conflict')
            timing=dict(external_fetched_at=prediction.get('external_fetched_at'),timing_conflict=int(bool(prediction.get('timing_invalid') or prediction.get('timing_conflict')))) if include_timing else {}
            prediction={**{k:prediction.get(k) for k in fields},**timing}
        return dict(draw=draw,prediction=prediction)


def maintenance(store, *, now, protected_floors=None, limit=200):
    """Compatibility entry; all cleanup uses current consumer dependencies."""
    from pc28touzhu.services.rule_lab_retention import maintain
    return maintain(store,now=now,limit=limit)
