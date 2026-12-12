"""Read execution receipts into independent, user-owned simulation books."""
import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from pc28touzhu.domain.settlement_rules import resolve_pc28_settled_hit_detail

LOCAL = timezone(timedelta(hours=8))
STATES = {'running': '直播中', 'paused': '已暂停', 'closing': '等待结算', 'ended': '已结束'}
RESULTS = {'pending': '待开奖', 'unknown': '待核实', 'rejected': '拒单', 'void': '作废', 'settled': '已结算'}


def initialize(db):
    for statement in (
        '''CREATE TABLE IF NOT EXISTS live_books(
            id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
            name TEXT NOT NULL, initial INTEGER NOT NULL, shared INTEGER NOT NULL)''',
        '''CREATE TABLE IF NOT EXISTS live_sessions(
            id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
            book_id INTEGER NOT NULL REFERENCES live_books(id), name TEXT NOT NULL,
            source TEXT NOT NULL, source_id INTEGER NOT NULL, status TEXT NOT NULL,
            started INTEGER NOT NULL, ended INTEGER, delay INTEGER NOT NULL,
            board INTEGER NOT NULL, daily INTEGER NOT NULL, audit_id INTEGER DEFAULT 0)''',
        '''CREATE UNIQUE INDEX IF NOT EXISTS live_active_source ON live_sessions(user_id,source,source_id)
            WHERE status IN ('running','paused','closing')''',
        '''CREATE TABLE IF NOT EXISTS live_windows(
            id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL REFERENCES live_sessions(id),
            cursor INTEGER NOT NULL, last_id INTEGER)''',
        '''CREATE TABLE IF NOT EXISTS live_entries(
            id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL REFERENCES live_sessions(id),
            book_id INTEGER NOT NULL REFERENCES live_books(id), job_id INTEGER NOT NULL,
            issue TEXT NOT NULL, sent TEXT NOT NULL, stake INTEGER NOT NULL,
            status TEXT NOT NULL, net INTEGER NOT NULL, day TEXT, settled TEXT,
            details TEXT NOT NULL, revision INTEGER NOT NULL, UNIQUE(book_id,job_id))''',
        'CREATE INDEX IF NOT EXISTS live_entries_session ON live_entries(session_id,status,id)',
        'CREATE INDEX IF NOT EXISTS live_entries_curve ON live_entries(book_id,settled,id)',
        '''CREATE TABLE IF NOT EXISTS live_targets(
            id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
            owner INTEGER NOT NULL, chat TEXT NOT NULL, thread INTEGER NOT NULL,
            name TEXT NOT NULL, kind TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
            error TEXT DEFAULT '', UNIQUE(user_id,chat,thread))''',
        '''CREATE TABLE IF NOT EXISTS live_binding_codes(
            user_id INTEGER PRIMARY KEY REFERENCES users(id), digest TEXT UNIQUE, expires INTEGER NOT NULL)''',
        '''CREATE TABLE IF NOT EXISTS live_links(
            session_id INTEGER NOT NULL REFERENCES live_sessions(id), target_id INTEGER NOT NULL REFERENCES live_targets(id),
            role TEXT NOT NULL, PRIMARY KEY(session_id,target_id,role))''',
        '''CREATE TABLE IF NOT EXISTS live_queue(
            id INTEGER PRIMARY KEY, target_id INTEGER NOT NULL REFERENCES live_targets(id),
            session_id INTEGER NOT NULL, kind TEXT NOT NULL, key TEXT NOT NULL, body TEXT NOT NULL,
            due INTEGER NOT NULL, parent INTEGER REFERENCES live_queue(id), status TEXT DEFAULT 'ready',
            message_id INTEGER, attempts INTEGER DEFAULT 0, touched INTEGER DEFAULT 0,
            error TEXT DEFAULT '', UNIQUE(target_id,key))''',
        'CREATE INDEX IF NOT EXISTS live_queue_due ON live_queue(status,due)',
        'CREATE INDEX IF NOT EXISTS live_queue_chat ON live_queue(target_id,touched)',
        '''CREATE TABLE IF NOT EXISTS live_chat_limits(chat TEXT PRIMARY KEY, available INTEGER NOT NULL)''',
        'CREATE INDEX IF NOT EXISTS live_entries_history ON live_entries(session_id,id)',
        '''CREATE TABLE IF NOT EXISTS live_clock(id INTEGER PRIMARY KEY, heartbeat INTEGER, bot INTEGER)''',
    ):
        db.execute(statement)


def number(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('编号无效')
    return value


def text(value, limit=48):
    if not isinstance(value, str) or not 0 < len(value.strip()) <= limit or not value.isprintable():
        raise ValueError(f'名称须为 1 至 {limit} 个可见字符')
    return value.strip()


def cents(value):
    return int(round(Decimal(str(value)) * 100))


def initial(value):
    try:
        amount = Decimal(str(value))
        if amount.is_finite() and 0 < amount <= 100000000 and amount.as_tuple().exponent >= -2:
            return cents(amount)
    except InvalidOperation:
        pass
    raise ValueError('模拟本金须大于 0，不超过 1 亿，最多两位小数')


def money(value):
    return f'{value / 100:.2f}U'


def day_of(now):
    return datetime.fromtimestamp(now, LOCAL).date().isoformat()


def rows(db, query, args=()):
    return [dict(r) for r in db.execute(query, args)]


def owned(db, table, uid, key):
    row = db.execute(f'SELECT * FROM {table} WHERE user_id=? AND id=?', (uid, number(key))).fetchone()
    if not row:
        raise ValueError('记录不存在或无权访问')
    return dict(row)


def boundary(db):
    return db.execute('SELECT COALESCE(MAX(id),0) FROM execution_attempts').fetchone()[0]


def create(db, uid, data, now):
    source, key = data.get('source'), number(data.get('source_id'))
    name = text(data.get('name'))
    if source not in ('manual', 'auto'):
        raise ValueError('请选择跟单方案或自动规则')
    origin = owned(db, 'user_subscriptions' if source == 'manual' else 'auto_trigger_rules', uid, key)
    if origin['status'] == 'archived':
        raise ValueError('来源已归档')
    if db.execute("SELECT 1 FROM live_sessions WHERE user_id=? AND source=? AND source_id=? AND status!='ended'",
                  (uid, source, key)).fetchone():
        raise ValueError('该来源已有未结束场次')
    delay = data.get('delay', 0)
    if type(delay) is not int or delay not in (0, 30, 60, -1):
        raise ValueError('延迟选项无效')
    if data.get('book_id') is not None:
        book = owned(db, 'live_books', uid, data['book_id'])
        if not book['shared']:
            raise ValueError('该账本为独立本金')
        book_id = book['id']
    else:
        shared = data.get('shared') is True
        book_id = db.execute('INSERT INTO live_books(user_id,name,initial,shared) VALUES(?,?,?,?)',
                             (uid, text(data.get('book_name') or name) if shared else name,
                              initial(data.get('initial', 100)), shared)).lastrowid
    sid = db.execute('''INSERT INTO live_sessions(user_id,book_id,name,source,source_id,status,started,delay,board,daily)
        VALUES(?,?,?,?,?,'running',?,?,?,?)''', (uid, book_id, name, source, key, now, delay,
        data.get('board', True) is True, data.get('daily', True) is True)).lastrowid
    db.execute('INSERT INTO live_windows(session_id,cursor) VALUES(?,?)', (sid, boundary(db)))
    for role in ('stream', 'hall', 'report'):
        targets = data.get(role, [])
        if not isinstance(targets, list) or len(targets) > 12:
            raise ValueError('每类最多选择 12 个目标')
        for tid in {number(t) for t in targets}:
            if not owned(db, 'live_targets', uid, tid)['enabled']:
                raise ValueError('分享目标已停用')
            db.execute('INSERT INTO live_links VALUES(?,?,?)', (sid, tid, role))
    return sid


def transition(db, uid, sid, action):
    session = owned(db, 'live_sessions', uid, sid)
    state = session['status']
    new = {('running','pause'):'paused', ('paused','resume'):'running',
           ('running','stop'):'closing', ('paused','stop'):'closing'}.get((state, action))
    if not new:
        raise ValueError('场次状态已变化，请刷新')
    if state == 'running':
        db.execute('UPDATE live_windows SET last_id=? WHERE session_id=? AND last_id IS NULL', (boundary(db), sid))
    if new == 'running':
        db.execute('INSERT INTO live_windows(session_id,cursor) VALUES(?,?)', (sid, boundary(db)))
    db.execute('UPDATE live_sessions SET status=? WHERE id=?', (new, sid))


def collect(db, session):
    # Windows are bounded by committed receipts, so a worker restart cannot replay pre-live sends.
    sid = session['id']
    for window in rows(db, 'SELECT * FROM live_windows WHERE session_id=? ORDER BY id LIMIT 8', (sid,)):
        end = window['last_id'] if window['last_id'] is not None else boundary(db)
        batch = rows(db, '''SELECT a.id,a.executed_at,j.id job,j.subscription_id,e.issue_no,
                   COALESCE(e.auto_trigger_rule_id,r.rule_id) rule_id,e.auto_trigger_route_id
            FROM execution_attempts a JOIN execution_jobs j ON j.id=a.job_id
            JOIN subscription_progression_events e ON e.id=j.progression_event_id AND e.user_id=j.user_id
            LEFT JOIN auto_trigger_rule_routes r ON r.id=e.auto_trigger_route_id AND r.user_id=j.user_id
            WHERE a.id>? AND a.id<=? AND j.user_id=? AND j.send_with_job_id IS NULL
              AND a.delivery_status IN ('delivered','rejected','unconfirmed')
              AND NOT EXISTS(SELECT 1 FROM execution_attempts p WHERE p.job_id=a.job_id
                  AND p.id<a.id AND p.delivery_status IN ('delivered','unconfirmed','rejected'))
            ORDER BY a.id LIMIT 100''', (window['cursor'], end, session['user_id']))
        for receipt in batch:
            auto = receipt['rule_id'] is not None or receipt['auto_trigger_route_id'] is not None
            key = receipt['rule_id'] if auto else receipt['subscription_id']
            if ('auto' if auto else 'manual') != session['source'] or key != session['source_id']:
                continue
            db.execute('''INSERT INTO live_entries(session_id,book_id,job_id,issue,sent,stake,status,net,details,revision)
                VALUES(?,?,?,?,?,0,'unknown',0,'{}',0) ON CONFLICT(book_id,job_id) DO NOTHING''',
                (sid, session['book_id'], receipt['job'], receipt['issue_no'], receipt['executed_at']))
        if len(batch) == 100:
            db.execute('UPDATE live_windows SET cursor=? WHERE id=?', (batch[-1]['id'], window['id']))
            break
        if window['last_id'] is not None:
            db.execute('DELETE FROM live_windows WHERE id=?', (window['id'],))
        elif end != window['cursor']:
            db.execute('UPDATE live_windows SET cursor=? WHERE id=?', (end, window['id']))


def project(db, uid, job):
    facts = rows(db, '''SELECT j.status delivery,e.*,s.bet_value,s.bet_type,
        CASE WHEN e.execution_contract_version=2 THEN date(e.accounting_stat_date)
             ELSE date(e.settled_at,'+8 hours') END stat_day
        FROM execution_jobs j JOIN subscription_progression_events e ON e.id=j.progression_event_id
        JOIN normalized_signals s ON s.id=j.signal_id
        WHERE (j.id=? OR j.send_with_job_id=?) AND j.user_id=? AND e.user_id=? ORDER BY j.id''', (job, job, uid, uid))
    if not facts:
        return None
    if any(f['delivery'] == 'rejected' for f in facts):
        status = 'rejected'
    elif any(f['delivery'] != 'delivered' for f in facts):
        status = 'unknown'
    elif any(f['status'] in ('pending','placed') for f in facts):
        status = 'pending'
    elif any(f['status'] == 'settled' for f in facts):
        status = 'settled'
    else:
        status = 'void'
    details = {'legs': [], 'draw': '', 'rule': ''}
    net, settled, day = 0, '', ''
    for f in facts:
        snap = json.loads(f['settlement_snapshot_json'] or '{}')
        ctx = json.loads(f['result_context_json'] or '{}')
        details['rule'] = (snap.get('rule') or {}).get('name') or f['settlement_rule_id']
        done = status == 'settled' and f['status'] == 'settled'
        if done:
            net += cents(f['net_delta'])
            if (f['settled_at'] or '') >= settled:
                settled, day = f['settled_at'] or '', f['stat_day'] or ''
            draw = ctx.get('draw_snapshot') or {}
            if draw.get('sum_value') is not None:
                triple = ' + '.join(map(str, draw.get('triplet') or []))
                details['draw'] = (triple + ' = ' if triple else '') + str(draw['sum_value']) + ' ' + (draw.get('combo') or '')
        group = (ctx.get('group_settlement') if done else None) or snap.get('group') or {}
        if done and 'prediction_hit' in group:
            details['hit'] = group['prediction_hit']
        for leg in group.get('legs') or [ctx.get('leg') or snap.get('signal') or f]:
            amount = leg.get('stake_amount', f['stake_amount'])
            odds = resolve_pc28_settled_hit_detail(stake_amount=amount, signal=leg,
                settlement_rule_id=f['settlement_rule_id'], snapshot=snap) if snap.get('rule') else None
            details['legs'].append(dict(value=str(leg.get('bet_value') or '')[:40], amount=cents(amount),
                odds=(odds or {}).get('base_odds'), result=leg.get('result_type', f['resolved_result_type']) if done else '',
                refund=leg.get('refund_reason', ctx.get('refund_reason')) if done else None,
                net=cents(leg.get('net_delta', f['net_delta'])) if done else 0))
    return (sum(cents(f['stake_amount']) for f in facts), status, net, day, settled,
            json.dumps(details, ensure_ascii=False, sort_keys=True))


def summary(db, session, today, *, curve=False):
    book = db.execute('SELECT * FROM live_books WHERE id=?', (session['book_id'],)).fetchone()
    data = dict(db.execute('''SELECT COUNT(*) count, COALESCE(SUM(net),0) net,
        COALESCE(SUM(CASE WHEN day=? THEN net ELSE 0 END),0) today,
        COUNT(CASE WHEN status='settled' THEN 1 END) settled_count,
        COUNT(CASE WHEN status IN ('pending','unknown') THEN 1 END) pending,
        COALESCE(SUM(CASE WHEN status='pending' THEN stake ELSE 0 END),0) reserved
        FROM live_entries WHERE session_id=?''', (today, session['id'])).fetchone())
    balance = peak = book['initial']
    drawdown = 0
    points = [balance]
    for row in db.execute('''SELECT net FROM live_entries WHERE book_id=? AND status='settled'
            ORDER BY settled,id''', (book['id'],)):
        balance += row[0]
        peak = max(peak, balance)
        drawdown = max(drawdown, (peak-balance)/peak)
        if curve:
            points.append(balance)
    if curve:
        data['curve'] = points
    return dict(data, balance=balance, peak=peak, initial=book['initial'], shared=bool(book['shared']),
                drawdown=round(100*drawdown, 2))


def enqueue(db, tid, sid, kind, key, body, due, parent=None, *, update=False):
    db.execute('''INSERT OR IGNORE INTO live_queue(target_id,session_id,kind,key,body,due,parent)
                  VALUES(?,?,?,?,?,?,?)''', (tid, sid, kind, key, body, due, parent))
    if update:
        db.execute('''UPDATE live_queue SET body=?,status='ready',due=MAX(due,?),attempts=0
                   WHERE target_id=? AND key=? AND body!=? AND status IN ('ready','sent')''',
                   (body, due, tid, key, body))
    return db.execute('SELECT id FROM live_queue WHERE target_id=? AND key=?', (tid, key)).fetchone()[0]


def publish_entry(db, session, entry, now):
    status, delay = entry['status'], session['delay']
    if delay == -1 and status in ('pending', 'unknown'):
        return
    detail = json.loads(entry['details'])
    sid, eid = session['id'], entry['id']
    title = f"{session['name']} · #{eid} · 第 {entry['issue']} 期"
    note = '开奖后发布' if delay == -1 else (f'延迟 {delay} 秒' if delay else '模拟记录')
    bets = [title, f"{note} ｜ {entry['sent']}"]
    result = [title, ('更正 · ' if entry.get('correction') else '') + RESULTS[status]]
    if detail['draw']:
        result.append('开奖 ' + detail['draw'])
    if 'hit' in detail:
        result.append('预测命中' if detail['hit'] else '预测未中')
    for leg in detail['legs']:
        odds = f" · 常规赔率 {leg['odds']}" if leg['odds'] else ''
        bets.append(f"{leg['value']}  {money(leg['amount'])}{odds}")
        if status == 'settled':
            label = {'hit':'命中', 'miss':'未中', 'refund':'退本'}.get(leg['result'], '作废')
            result.append(f"{leg['value']}  {label} {money(leg['net'])} {leg['refund'] or ''}")
    bets.append(f"合计 {money(entry['stake'])}  {detail['rule'] or ''}")
    if status in ('unknown','rejected','void'):
        bets.append(RESULTS[status] + ' · 暂不计入盈亏')
    if status == 'settled':
        net = db.execute('SELECT SUM(net) FROM live_entries WHERE session_id=?', (sid,)).fetchone()[0]
        result.append(f"本笔净盈亏 {money(entry['net'])} ｜ 本场累计 {money(net)}")
    due = now + max(0, delay)
    for target, in db.execute("SELECT target_id FROM live_links WHERE session_id=? AND role='stream'", (sid,)):
        parent = enqueue(db, target, sid, 'bet', f'bet:{eid}', '\n'.join(bets), due)
        if status == 'settled' or entry['revision'] > 1:
            enqueue(db, target, sid, 'result', f"result:{eid}:{entry['revision']}", '\n'.join(result), due, parent)


def sync_session(db, session, now):
    sid = session['id']
    collect(db, session)
    # Rotate through the history for settlement corrections, prioritising new receipts.
    pending = rows(db, '''SELECT * FROM live_entries WHERE session_id=? AND status IN ('unknown','pending')
                          ORDER BY revision=0 DESC,id LIMIT 100''', (sid,))
    audit = rows(db, 'SELECT * FROM live_entries WHERE session_id=? AND id>? ORDER BY id LIMIT 10',
                 (sid, session['audit_id']))
    cursor = audit[-1]['id'] if len(audit) == 10 else 0
    if cursor != session['audit_id']:
        db.execute('UPDATE live_sessions SET audit_id=? WHERE id=?', (cursor, sid))
    fields = ('stake','status','net','day','settled','details')
    for entry in {e['id']: e for e in pending + audit}.values():
        values = project(db, session['user_id'], entry['job_id'])
        if not values or values == tuple(entry[k] for k in fields):
            continue
        db.execute('''UPDATE live_entries SET stake=?,status=?,net=?,day=?,settled=?,details=?,revision=revision+1
                      WHERE id=?''', (*values, entry['id']))
        previous = entry['status']
        entry.update(zip(fields, values))
        entry['correction'] = previous == 'settled'
        entry['revision'] += 1
        publish_entry(db, session, entry, now)
    if session['status'] == 'closing' and not db.execute('''SELECT 1 FROM live_windows WHERE session_id=?
            UNION ALL SELECT 1 FROM live_entries WHERE session_id=? AND status IN ('unknown','pending') LIMIT 1''',
            (sid, sid)).fetchone():
        db.execute("UPDATE live_sessions SET status='ended',ended=? WHERE id=?", (now, sid))


def schedule(db, now):
    today = day_of(now)
    halls = {}
    for session in rows(db, "SELECT * FROM live_sessions WHERE status!='ended' OR ended>? ORDER BY id", (now-86400,)):
        sid = session['id']
        targets = rows(db, 'SELECT * FROM live_links WHERE session_id=?', (sid,))
        if not targets:
            continue
        stats = summary(db, session, day_of(session['ended']) if session['ended'] else today)
        title = f"{session['name']} · 第 {sid} 场 · {STATES[session['status']]}"
        label = '结束日' if session['ended'] else '今日'
        line = f"{label} {money(stats['today'])} ｜ 本场 {money(stats['net'])}"
        info = [title, line, f"已结算 {stats['settled_count']} 笔"]
        if session['delay'] != -1:
            info.append(f"待结算 / 核实 {stats['pending']} 笔")
        if not stats['shared']:
            info.extend([f"模拟本金 {money(stats['initial'])} ｜ 余额 {money(stats['balance'])}",
                         f"最高 {money(stats['peak'])} ｜ 最大回撤 {stats['drawdown']}%"])
        else:
            info.append('共享模拟本金 · 仅展示本场贡献')
        due = now + max(0, session['delay'])
        for link in targets:
            tid = link['target_id']
            if link['role'] == 'hall':
                halls.setdefault(tid, []).append((title + '\n' + line, due))
                continue
            if link['role'] == 'stream' and session['board']:
                enqueue(db, tid, sid, 'board', f'board:{sid}', '\n'.join(info), due, update=True)
            if session['status'] == 'ended':
                enqueue(db, tid, sid, 'final', f'final:{sid}', '最终战报\n' + '\n'.join(info), due, update=True)
            if session['daily'] or link['role'] == 'report':
                # A correction can remove the last entry from an already published day.
                for day, count, net in db.execute('''WITH dates(day) AS (
                        SELECT day FROM live_entries WHERE session_id=? AND day!='' AND day<?
                        UNION SELECT substr(key,-10) FROM live_queue WHERE target_id=? AND session_id=? AND kind='daily')
                        SELECT d.day,COUNT(e.id),COALESCE(SUM(e.net),0) FROM dates d LEFT JOIN live_entries e
                        ON e.session_id=? AND e.day=d.day GROUP BY d.day''', (sid, today, tid, sid, sid)):
                    body = f"{session['name']} ｜ {day} 战报\n已结算 {count} 笔 ｜ 净盈亏 {money(net)}"
                    enqueue(db, tid, sid, 'daily', f'daily:{sid}:{day}', body, due, update=True)
    for tid, lines in halls.items():
        for i in range(0, len(lines), 18):
            page = lines[i:i+18]
            body = 'PC28 策略直播大厅 · 模拟战绩\n\n' + '\n\n'.join(line for line, _ in page)
            enqueue(db, tid, 0, 'hall', f'hall:{i}', body, max(t for _, t in page), update=True)


def overview(db, uid, now, sid=None, before=None):
    if sid is not None:
        session = owned(db, 'live_sessions', uid, sid)
        entries = rows(db, '''SELECT id,issue,stake,net,sent,status,day,details FROM live_entries
            WHERE session_id=? AND id<? ORDER BY id DESC LIMIT 50''', (sid, number(before) if before else 2**63-1))
        for entry in entries:
            entry['details'] = json.loads(entry['details'])
        return dict(session=session, stats=summary(db, session, day_of(now), curve=True), entries=entries,
                    links=rows(db, '''SELECT t.name,l.role FROM live_links l JOIN live_targets t ON t.id=l.target_id
                              WHERE l.session_id=? AND t.user_id=?''', (sid, uid)))
    sessions = rows(db, 'SELECT * FROM live_sessions WHERE user_id=? ORDER BY id DESC', (uid,))
    for session in sessions:
        session.update(summary(db, session, day_of(now)))
    heartbeat = db.execute('SELECT heartbeat,bot FROM live_clock').fetchone()
    return dict(sessions=sessions, online=bool(heartbeat and heartbeat[0] >= now-60),
        publishing=bool(heartbeat and heartbeat[0] >= now-60 and heartbeat[1]),
        bound=bool(db.execute('SELECT telegram_user_id FROM users WHERE id=?', (uid,)).fetchone()[0]),
        sources=rows(db, '''SELECT 'manual' source,u.id,COALESCE(NULLIF(u.name,''),s.name) name
              FROM user_subscriptions u JOIN signal_sources s ON s.id=u.source_id WHERE u.user_id=? AND u.status!='archived'
              UNION ALL SELECT 'auto',id,name FROM auto_trigger_rules WHERE user_id=? AND status!='archived' ''',(uid,uid)),
        books=rows(db, 'SELECT * FROM live_books WHERE user_id=? AND shared=1', (uid,)),
        targets=rows(db, 'SELECT id,name,kind,thread,enabled,error FROM live_targets WHERE user_id=? ORDER BY id', (uid,)),
        queue=rows(db, '''SELECT q.id,t.name,q.kind,q.status,q.error,q.session_id FROM live_queue q
              JOIN live_targets t ON t.id=q.target_id WHERE t.user_id=? AND q.status!='sent'
              ORDER BY q.status IN ('unknown','failed') DESC,q.id LIMIT 100''', (uid,)))


def manage(repo, uid, data, *, now=None):
    now = int(time.time()) if now is None else now
    action = data.get('action')
    with repo.transaction() as unit:
        db = unit._transaction_connection
        if action == 'create':
            return {'id':create(db, uid, data, now)}
        if action in ('pause','resume','stop'):
            transition(db, uid, data.get('id'), action)
        elif action in ('enable','disable','test'):
            target = owned(db, 'live_targets', uid, data.get('id'))
            if action == 'test':
                if not target['enabled']:
                    raise ValueError('请先启用目标')
                enqueue(db, target['id'], 0, 'test', f'test:{now}', 'PC28 策略直播 · 连接测试', now)
            else:
                db.execute("UPDATE live_targets SET enabled=?,error='' WHERE id=?", (action == 'enable', target['id']))
        elif action in ('retry','confirm'):
            job = db.execute('''SELECT q.* FROM live_queue q JOIN live_targets t ON q.target_id=t.id
                  WHERE t.user_id=? AND q.id=? AND q.status IN ('failed','unknown')''', (uid, number(data.get('id')))).fetchone()
            if not job:
                raise ValueError('发布记录不可操作')
            if action == 'retry':
                db.execute("UPDATE live_queue SET status='ready',attempts=0,error='',due=? WHERE id=?", (now,job['id']))
            else:
                db.execute("UPDATE live_queue SET status='sent',message_id=?,error='' WHERE id=?",
                           (number(data.get('message_id')), job['id']))
        else:
            raise ValueError('未知操作')
    return {'ok':True}
