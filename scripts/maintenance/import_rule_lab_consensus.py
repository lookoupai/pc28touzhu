#!/usr/bin/env python3
"""Freeze recorded consensus signals for finite, owner-scoped lab replays.

No upstream predictions are generated, and neither input database is written.
Missing signals mean no retained platform signal, not an inferred losing bet.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import os
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from pc28touzhu.services.rule_lab_source import RuleLabSource, _utc, _hash, SHANGHAI
from pc28touzhu.services.rule_lab_imports import MIN_IMPORT_ID


def readonly(path):
    c = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=2)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA query_only=ON')
    c.execute('BEGIN')
    return c


def instant(value, default=timezone.utc):
    return datetime.fromisoformat(_utc(value, default).replace('Z', '+00:00'))


def freeze(platform_path, draw_path, directory, *, source_id, predictor_id, owner_id, start_date, end_date, apply=False):
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if (not MIN_IMPORT_ID <= predictor_id < 2**53 or not 0 <= (end-start).days < 90
            or end >= datetime.now(SHANGHAI).date()):
        raise ValueError('需要新的导入编号与不超过90天的完整历史日期')
    now = datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')
    platform, upstream = readonly(platform_path), readonly(draw_path)
    try:
        source = platform.execute('SELECT id,owner_user_id,name,status,config_json FROM signal_sources WHERE id=?', (source_id,)).fetchone()
        if not source or source['owner_user_id'] != owner_id or source['status'] != 'active':
            raise ValueError('来源不存在、未启用或归属不匹配')
        url = urlsplit(json.loads(source['config_json'])['fetch']['url'])
        q = parse_qs(url.query)
        members = sorted(int(v) for v in q['predictor_ids'][0].split(','))
        metric = q.get('field', ['odd_even'])[0]
        agreement = int(q.get('min_agreement', ['2'])[0])
        if (url.path != '/api/export/consensus/pc28/signals' or metric != 'odd_even'
                or len(members) != len(set(members)) or len(members) != 3 or agreement != 2
                or q.get('min_historical_rate', [''])[0] not in ('', '0')
                or int(q.get('min_historical_sample', ['0'])[0]) != 0):
            raise ValueError('本导入器仅支持无历史命中门槛的三来源单双多数票')
        config_key = 'odd_even-2-' + '-'.join(map(str, members))
        bounds = [datetime.combine(d, datetime.min.time(), tzinfo=SHANGHAI) for d in (start, end+timedelta(days=1))]
        # The upstream stores local open_time without an offset. Compare parsed
        # times, never local string ordering with mixed timezone representations.
        all_draws = upstream.execute("SELECT id,lottery_type,issue_no,open_time,result_number,source_payload,created_at FROM lottery_draws WHERE lottery_type='pc28' ORDER BY issue_no").fetchall()
        selected = [r for r in all_draws if bounds[0] <= instant(r['open_time'], SHANGHAI) < bounds[1]]
        if not selected:
            raise ValueError('日期区间没有开奖')
        first, last = int(selected[0]['issue_no']), int(selected[-1]['issue_no'])
        draws = [r for r in all_draws if first-100 <= int(r['issue_no']) <= last+1]
        if [int(r['issue_no']) for r in draws] != list(range(first-100, last+2)):
            raise ValueError('开奖区间或前100期暖机、结束边界缺失')
        if any(instant(r['open_time'], SHANGHAI).astimezone(SHANGHAI).date().isoformat() != day
               for r, day in ((selected[0], start_date), (selected[-1], end_date))):
            raise ValueError('未覆盖开始和结束的完整日期')
        if (instant(draws[99]['open_time'], SHANGHAI) >= bounds[0]
                or instant(draws[-1]['open_time'], SHANGHAI) < bounds[1]):
            raise ValueError('日期边界不完整')
        by_issue = {r['issue_no']: r for r in draws}
        for r in draws:
            RuleLabSource._draw(r, now)  # Validate triplet, sum and timestamps.
        rows = platform.execute('''SELECT id,issue_no,bet_type,bet_value,published_at,created_at,normalized_payload
            FROM normalized_signals WHERE source_id=? AND lottery_type='pc28' AND bet_type='odd_even'
            AND issue_no>=? AND issue_no<=? ORDER BY created_at,id''',
            (source_id, str(first-100), str(last+1))).fetchall()
        predictions, evidence, skipped = {}, [], collections.Counter()
        for r in rows:
            if r['issue_no'] not in by_issue:
                continue
            p = json.loads(r['normalized_payload'])
            if p.get('consensus_config') != config_key or sorted(p.get('predictor_ids', [])) != members:
                skipped['different_configuration'] += 1
                continue
            supporters = p.get('supporter_predictor_ids', [])
            if (r['bet_value'] not in ('单', '双') or not isinstance(supporters, list)
                    or len(set(supporters)) < agreement or not set(supporters).issubset(members)):
                raise ValueError('已记录信号包含无效方向或共识成员')
            published, received = instant(r['published_at']), instant(r['created_at'])
            available = max(published, received).isoformat().replace('+00:00', 'Z')
            prior = predictions.get(r['issue_no'])
            if prior and (prior['created_at'], prior['id']) <= (available, r['id']):
                skipped['later_duplicate'] += 1
                continue
            draw = by_issue[r['issue_no']]
            settled = max(instant(draw['open_time'], SHANGHAI), instant(draw['created_at'])).isoformat().replace('+00:00', 'Z')
            predictions[r['issue_no']] = dict(id=r['id'], predictor_id=predictor_id, lottery_type='pc28',
                issue_no=r['issue_no'], prediction_big_small=None, prediction_odd_even=r['bet_value'],
                prediction_combo=None, status='settled', created_at=available, settled_at=settled,
                external_fetched_at=_utc(r['created_at']))
            evidence.append(dict(signal_id=r['id'], issue_no=r['issue_no'], published_at=_utc(r['published_at']),
                received_at=_utc(r['created_at']), direction=r['bet_value'], config=config_key))
        tested = [p for issue, p in predictions.items() if first <= int(issue) <= last]
        if not tested:
            raise ValueError('区间内没有匹配固定成员的信号')
        late = sum(instant(p['created_at']) > instant(by_issue[p['issue_no']]['open_time'], SHANGHAI)-timedelta(seconds=40) for p in tested)
        snapshot = dict(platform_source_id=source_id, predictor_ids=members, field=metric, min_agreement=agreement,
            window_days=int(q.get('window', ['7'])[0]), consensus_config=config_key,
            basis='recorded_platform_signals', timing='max(published_at, platform_received_at)',
            duplicate_policy='earliest_available', missing_policy='skip_unrecorded_signal',
            evidence_hash=_hash(evidence), input_draws=len(selected), recorded_signals=len(tested),
            on_time_signals=len(tested)-late, late_signals=late, missing_signals=len(selected)-len(tested),
            skipped=dict(skipped), created_at=now)
        descriptor = dict(id=predictor_id, owner_user_id=owner_id,
            name=source['name']+'〔'+','.join(map(str,members))+' · 信号快照〕',
            metric=metric, start_date=start_date, end_date=end_date, source_snapshot=snapshot,
            file=f'consensus_{predictor_id}.db')
    finally:
        platform.close(); upstream.close()
    if not apply:
        return dict(applied=False, source=descriptor)
    directory = Path(directory).resolve(); directory.mkdir(parents=True, exist_ok=True)
    manifest_path = directory/'manifest.json'
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else dict(version=1, sources=[])
    path = directory/descriptor['file']
    if path.exists() or any(v['id'] == predictor_id for v in manifest['sources']):
        raise ValueError('导入编号已存在，请勿覆盖冻结输入')
    temp = directory/(descriptor['file']+'.tmp')
    if temp.exists():
        raise ValueError('存在未完成的导入文件，请核对后重试')
    with sqlite3.connect(str(temp)) as c:
        c.executescript('''
            CREATE TABLE predictors(id INTEGER PRIMARY KEY,name TEXT,lottery_type TEXT,enabled INTEGER,
                share_predictions INTEGER,share_level TEXT,created_at TEXT);
            CREATE TABLE lottery_draws(id INTEGER PRIMARY KEY,lottery_type TEXT,issue_no TEXT,open_time TEXT,
                result_number INTEGER,source_payload TEXT,created_at TEXT,UNIQUE(lottery_type,issue_no));
            CREATE TABLE predictions(id INTEGER PRIMARY KEY,predictor_id INTEGER,lottery_type TEXT,issue_no TEXT,
                prediction_big_small TEXT,prediction_odd_even TEXT,prediction_combo TEXT,status TEXT,created_at TEXT,
                settled_at TEXT,external_fetched_at TEXT,UNIQUE(predictor_id,lottery_type,issue_no));
            CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT);
            CREATE TABLE import_metadata(payload TEXT NOT NULL);
        ''')
        c.execute("INSERT INTO predictors VALUES(?,?,'pc28',1,1,'records',?)", (predictor_id, descriptor['name'], now))
        c.executemany('INSERT INTO lottery_draws VALUES(?,?,?,?,?,?,?)',
            [(r['id'],r['lottery_type'],r['issue_no'],r['open_time'],r['result_number'],
              json.dumps({'triplet':RuleLabSource._draw(r,now)['triplet']}),r['created_at']) for r in draws])
        c.executemany('INSERT INTO predictions VALUES(:id,:predictor_id,:lottery_type,:issue_no,:prediction_big_small,:prediction_odd_even,:prediction_combo,:status,:created_at,:settled_at,:external_fetched_at)', list(predictions.values()))
        c.execute('INSERT INTO import_metadata VALUES(?)', (json.dumps(descriptor,ensure_ascii=False),))
    descriptor['sha256'] = hashlib.sha256(temp.read_bytes()).hexdigest()
    os.chmod(temp, 0o440); temp.rename(path)
    manifest['sources'].append(descriptor)
    temporary_manifest = directory/'manifest.json.tmp'
    temporary_manifest.write_text(json.dumps(manifest, ensure_ascii=False, indent=2)+'\n')
    os.chmod(temporary_manifest, 0o640); temporary_manifest.replace(manifest_path)
    return dict(applied=True, source=descriptor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('platform-db','draw-db','imports-dir','start-date','end-date'):
        parser.add_argument('--'+arg, required=True)
    for arg in ('source-id','predictor-id','owner-id'):
        parser.add_argument('--'+arg, required=True, type=int)
    parser.add_argument('--apply', action='store_true')
    args = vars(parser.parse_args())
    result = freeze(args.pop('platform_db'), args.pop('draw_db'), args.pop('imports_dir'), **args)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
