"""Publish recorded consensus inputs into a private lab mirror.

Runs in the existing source-sync process. The simulation worker continues to
read only lab inputs and never opens the production execution database.
The original import is immutable; its identity and rows survive promotion.
"""
from __future__ import annotations

import fcntl
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from pc28touzhu.services.rule_lab_imports import entries
from pc28touzhu.services.rule_lab_source import RuleLabSource, _utc
from pc28touzhu.services.rule_lab_store import RuleLabError, RuleLabStore


@contextmanager
def _lock(directory):
    with (directory / '.consensus-feed.lock').open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _configured(c, deadline, row):
    snapshot=row['source_snapshot']
    values=RuleLabSource._query(c,deadline,
        'SELECT owner_user_id,status,config_json FROM signal_sources WHERE id=?',
        (snapshot['platform_source_id'],))
    if not values or values[0]['owner_user_id']!=row['owner_user_id'] or values[0]['status']!='active':
        raise RuleLabError('source_unavailable','共识来源已停用或归属已变化，已停止实验输入同步',503)
    try:
        url=urlsplit(json.loads(values[0]['config_json'])['fetch']['url']);q=parse_qs(url.query)
        members=sorted(int(v) for v in q['predictor_ids'][0].split(','))
        matches=(url.path=='/api/export/consensus/pc28/signals'
            and members==sorted(snapshot['predictor_ids']) and len(set(members))==3
            and q.get('field',['odd_even'])[0]==snapshot['field']=='odd_even'
            and int(q.get('min_agreement',['2'])[0])==snapshot['min_agreement']==2
            and int(q.get('window',['7'])[0])==snapshot['window_days']
            and q.get('min_historical_rate',[''])[0] in ('','0')
            and int(q.get('min_historical_sample',['0'])[0])==0)
    except (ValueError,TypeError,KeyError,IndexError):
        matches=False
    if not matches:
        raise RuleLabError('source_changed','共识成员或筛选配置已变化，不能混入原实验，请恢复原配置或新建版本',409)


def promote(source, platform_path, predictor_id, *, now):
    """Explicitly create a continuous mirror, without changing any experiment."""
    directory=source.imports_dir
    if directory is None:raise ValueError('缺少实验来源目录')
    with _lock(directory):
        row=entries(source)[predictor_id]
        if row.get('continuation'):return row['continuation']
        frozen=source.for_predictor(predictor_id)  # Verifies the frozen checksum.
        store=RuleLabStore(directory.parent/'rule_lab.db')
        store._require_space(reserve=True)
        storage=store.storage_status()
        if storage['used_bytes']+frozen.db_path.stat().st_size+1048576>=storage['budget_bytes']*.9:
            raise RuleLabError('storage_limit','实验存储预算不足以接入持续共识来源',503)
        with RuleLabSource(platform_path,timeout_seconds=2)._read() as (c,deadline):_configured(c,deadline,row)
        identity=frozen.history_identity(predictor_id)
        path=directory / ('consensus_%s_continuous.db' % predictor_id)
        if path.exists():raise ValueError('持续来源文件已存在，请先核对未完成的接入')
        temporary=path.with_suffix('.db.tmp')
        if temporary.exists():raise ValueError('存在未完成的持续来源接入文件')
        try:
            with frozen._read() as (c,deadline), sqlite3.connect(temporary) as target:
                last=int(c.execute('SELECT MAX(issue_no) FROM lottery_draws').fetchone()[0])
                c.backup(target)
                target.execute('''CREATE TABLE consensus_feed_state (
                    id INTEGER PRIMARY KEY CHECK(id=1),baseline_sha256 TEXT NOT NULL,
                    frozen_through_issue INTEGER NOT NULL,last_issue INTEGER NOT NULL,
                    source_identity TEXT NOT NULL,last_success_at TEXT NOT NULL,error TEXT NOT NULL)''')
                target.execute('INSERT INTO consensus_feed_state VALUES(1,?,?,?,?,?,?)',
                    (row['sha256'],last,last,identity,now,''))
            os.chmod(temporary,0o640);temporary.replace(path)
            with sqlite3.connect(path) as c:c.execute('PRAGMA journal_mode=WAL')
            continuation=dict(version=1,file=path.name,frozen_through_issue=last,enabled_at=now)
            manifest_path=directory/'manifest.json'
            manifest=json.loads(manifest_path.read_text())
            for value in manifest['sources']:
                if value['id']==predictor_id:value['continuation']=continuation
            pending=directory/'manifest.json.tmp'
            pending.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
            os.chmod(pending,0o640);pending.replace(manifest_path)
            return continuation
        finally:
            if temporary.exists():temporary.unlink()


def _instant(value):return datetime.fromisoformat(_utc(value).replace('Z','+00:00'))


def _signal_rows(c, deadline, row, issues, draws, now):
    if not issues:return []
    snapshot=row['source_snapshot'];members=sorted(snapshot['predictor_ids'])
    signals=RuleLabSource._query(c,deadline,'''SELECT id,issue_no,bet_value,published_at,created_at,
        substr(normalized_payload,1,16385) AS normalized_payload FROM normalized_signals
        WHERE source_id=? AND lottery_type='pc28' AND bet_type='odd_even' AND issue_no IN ('''+
        ','.join('?' for _ in issues)+') ORDER BY created_at,id LIMIT 4001',
        [snapshot['platform_source_id']]+issues)
    if len(signals)>4000:raise RuleLabError('source_unavailable','共识重复信号超过单次读取上限',503)
    predictions={}
    for signal in signals:
        try:
            if len(signal['normalized_payload'] or '')>16384:raise ValueError()
            payload=json.loads(signal['normalized_payload'])
            if not isinstance(payload,dict):raise ValueError()
            if (payload.get('consensus_config')!=snapshot['consensus_config']
                    or sorted(payload.get('predictor_ids',[]))!=members):continue
            supporters=payload.get('supporter_predictor_ids',[])
            if (signal['bet_value'] not in ('单','双') or not isinstance(supporters,list)
                    or len(set(supporters))<snapshot['min_agreement'] or not set(supporters).issubset(members)):
                raise ValueError()
            created=max(_instant(signal['published_at']),_instant(signal['created_at']))
            if created>_instant(now):continue
            issue=signal['issue_no'];draw=draws[issue]
            available=created.isoformat().replace('+00:00','Z')
            prior=predictions.get(issue)
            if prior and (prior['created_at'],prior['id'])<=(available,signal['id']):continue
            settled=max(_instant(draw['open_at']),_instant(draw['source_created_at'])).isoformat().replace('+00:00','Z')
            predictions[issue]=dict(id=signal['id'],predictor_id=row['id'],lottery_type='pc28',issue_no=issue,
                prediction_big_small=None,prediction_odd_even=signal['bet_value'],prediction_combo=None,
                status='settled',created_at=available,settled_at=settled,external_fetched_at=_utc(signal['created_at']))
        except (ValueError,TypeError,KeyError):
            raise RuleLabError('source_unavailable','已记录共识信号的成员或时间证据缺失，已停止同步，不能当作无预测跳过',503) from None
    return list(predictions.values())


def _sync_one(source, platform, row, *, now, limit):
    binding=row['continuation'];path=source.imports_dir/binding['file']
    with RuleLabSource(path)._read() as (c,deadline):
        state=c.execute('SELECT * FROM consensus_feed_state WHERE id=1').fetchone()
    if (not state or state['baseline_sha256']!=row['sha256']
            or state['frozen_through_issue']!=binding['frozen_through_issue']):
        raise RuleLabError('source_changed','持续来源的历史基线不匹配',409)
    # Recheck recent arrivals while moving forward in bounded pages. Old frozen
    # rows, including the original lookahead issue, are never rewritten.
    after=max(state['frozen_through_issue'],state['last_issue']-20)
    with source._read() as (c,deadline):
        raw=source._query(c,deadline,'''SELECT id,lottery_type,issue_no,open_time,result_number,
            substr(source_payload,1,16385) AS source_payload,created_at FROM lottery_draws
            WHERE lottery_type='pc28' AND issue_no>? ORDER BY issue_no LIMIT ?''',(str(after),limit))
    selected=[];draws={};previous=after
    for item in raw:
        draw=source._draw(item,now)
        if int(draw['issue_no'])!=previous+1:
            raise RuleLabError('archive_gap','新增开奖存在缺期，已停止共识输入同步',409)
        if max(_instant(draw['open_at']),_instant(draw['source_created_at']))>_instant(now):break
        selected.append(item);draws[draw['issue_no']]=draw;previous=int(draw['issue_no'])
    with platform._read() as (c,deadline):
        c.execute('BEGIN');_configured(c,deadline,row)
        predictions=_signal_rows(c,deadline,row,list(draws),draws,now)
    with sqlite3.connect(path,timeout=.25) as c:
        c.row_factory=sqlite3.Row;c.execute('BEGIN IMMEDIATE')
        for item in selected:
            draw=draws[item['issue_no']]
            prior=c.execute('SELECT * FROM lottery_draws WHERE issue_no=?',(item['issue_no'],)).fetchone()
            if prior and source._draw(prior,now)['input_hash']!=draw['input_hash']:
                raise RuleLabError('archive_conflict','新增开奖与已保存输入冲突，已停止同步',409)
            c.execute('INSERT OR IGNORE INTO lottery_draws VALUES(?,?,?,?,?,?,?)',
                (item['id'],'pc28',item['issue_no'],item['open_time'],item['result_number'],
                 json.dumps({'triplet':draw['triplet']}),item['created_at']))
        for prediction in predictions:
            prior=c.execute('SELECT * FROM predictions WHERE issue_no=?',(prediction['issue_no'],)).fetchone()
            if prior:
                # Later duplicates cannot replace the earliest recorded signal.
                if (prior['created_at'],prior['id'])<(prediction['created_at'],prediction['id']):continue
                if any(prior[key]!=prediction[key] for key in ('id','created_at','prediction_odd_even','external_fetched_at')):
                    raise RuleLabError('archive_conflict','共识信号与已保存输入冲突，已停止同步',409)
            c.execute('''INSERT OR IGNORE INTO predictions VALUES(:id,:predictor_id,:lottery_type,:issue_no,
                :prediction_big_small,:prediction_odd_even,:prediction_combo,:status,:created_at,:settled_at,:external_fetched_at)''',prediction)
        c.execute("UPDATE consensus_feed_state SET last_issue=MAX(last_issue,?),last_success_at=?,error='' WHERE id=1",(previous,now))
        c.execute('UPDATE predictors SET enabled=1 WHERE id=?',(row['id'],))
    return dict(predictor_id=row['id'],through_issue=max(previous,state['last_issue']),scanned=len(selected))


def sync(source, store, platform_path, *, now=None, limit=200):
    """Publish one page per registered consensus source; never dispatch signals."""
    now=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00','Z')
    if type(limit) is not int or not 21<=limit<=200:raise ValueError('同步页大小须为21至200')
    result=dict(processed=0,failed=0,sources=[])
    if source.imports_dir is None or not source.imports_dir.exists():return result
    try:
        with _lock(source.imports_dir):
            rows=[row for row in entries(source).values() if row.get('continuation')]
            for row in rows:
                try:
                    store._require_space(reserve=True)
                    item=_sync_one(source,RuleLabSource(platform_path),row,now=now,limit=limit)
                    result['processed']+=1
                except (RuleLabError,sqlite3.Error,OSError,ValueError,TypeError,KeyError) as exc:
                    message=exc.message if isinstance(exc,RuleLabError) else '共识实验输入暂不可同步，等待重试'
                    item=dict(predictor_id=row['id'],error=message);result['failed']+=1
                    try:
                        with sqlite3.connect(source.imports_dir/row['continuation']['file'],timeout=.25) as c:
                            c.execute('UPDATE consensus_feed_state SET error=? WHERE id=1',(message,))
                            c.execute('UPDATE predictors SET enabled=0 WHERE id=?',(row['id'],))
                    except (sqlite3.Error,OSError):pass
                result['sources'].append(item)
    except BlockingIOError:
        result['busy']=True
    return result
