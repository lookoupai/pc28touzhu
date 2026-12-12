"""Live-only publication. No network operations inside a database transaction."""
import hashlib
import json
import logging
import re
import secrets
import time
from urllib.error import HTTPError

from pc28touzhu.services import strategy_live as live
from pc28touzhu.services.telegram_runtime_settings_service import get_effective_telegram_runtime_settings
from pc28touzhu.telegram_bot_sender import TelegramBotSender


def configured_bot(repo, config):
    settings = get_effective_telegram_runtime_settings(repo, runtime_config=config)['item']['bot']
    if settings['enabled'] and settings['bot_token']:
        return TelegramBotSender(bot_token=settings['bot_token'])
    return None


def owner(db, uid):
    row = db.execute('SELECT telegram_user_id,telegram_chat_id,status FROM users WHERE id=?', (uid,)).fetchone()
    if not row or row['status'] != 'active' or not row[0] or str(row[0]) != str(row[1]):
        raise ValueError('请先绑定收益 Bot 私聊账号')
    return row[0]


def save_target(db, uid, account, chat, thread, name, kind):
    if account != owner(db, uid):
        raise ValueError('绑定账号已变化')
    db.execute('''INSERT INTO live_targets(user_id,owner,chat,thread,name,kind) VALUES(?,?,?,?,?,?)
        ON CONFLICT(user_id,chat,thread) DO UPDATE SET name=excluded.name,enabled=1,error=''
        WHERE live_targets.owner=excluded.owner''', (uid, account, str(chat), thread, name[:96], kind))
    result = db.execute('SELECT id FROM live_targets WHERE user_id=? AND chat=? AND thread=? AND owner=?',
                        (uid, str(chat), thread, account)).fetchone()
    if not result:
        raise ValueError('目标由原账号绑定，不能复用')
    return {'id': result[0]}


def bind(repo, uid, data, bot):
    action = data.get('action')
    with repo._connect() as db:
        account = owner(db, uid)
        if action == 'private':
            return save_target(db, uid, account, account, 0, '我的私聊', 'private')
        if action == 'code':
            code = secrets.token_hex(12)
            digest = hashlib.sha256(code.encode()).hexdigest()
            db.execute('INSERT OR REPLACE INTO live_binding_codes VALUES(?,?,?)', (uid, digest, int(time.time())+600))
            return {'command': '/livebind ' + code}
        if action == 'topic':
            base = live.owned(db, 'live_targets', uid, data.get('id'))
            if not base['enabled'] or base['owner'] != account or base['kind'] != 'forum':
                raise ValueError('请选择已绑定的话题群')
            chat_id = base['chat']
            title = live.text(data.get('name'))
        else:
            chat_id = str(data.get('chat', '')).strip()
            if not re.fullmatch(r'@[a-zA-Z0-9_]{4,40}|-\d{1,18}', chat_id):
                raise ValueError('请输入频道或群组的 @用户名 或数字 ID')
    if bot is None:
        raise ValueError('平台 Bot 未启用')
    try:
        chat = bot.verify_chat(chat_id, account)
    except Exception:
        raise ValueError('验证失败，请检查目标以及本人和 Bot 的管理权限') from None
    thread = 0
    name = chat['title']
    if action == 'topic':
        if not chat.get('is_forum'):
            raise ValueError('该群组尚未启用话题')
        try:
            thread = live.number(bot.create_topic(chat['id'], title))
        except Exception:
            raise ValueError('创建结果未确认，请先在群里核实话题与 Bot 权限') from None
        name += ' / ' + title
    with repo._connect() as db:
        return save_target(db, uid, account, chat['id'], thread, name, 'forum' if chat.get('is_forum') else chat['type'])


def group_command(repo, bot, message):
    command = re.fullmatch(r'/livebind(?:@\w+)?\s+([a-f0-9]{24})', str(message.get('text','')).strip())
    chat = message.get('chat') or {}
    if not command or chat.get('type') not in ('group','supergroup') or message.get('sender_chat'):
        return False
    digest = hashlib.sha256(command[1].encode()).hexdigest()
    with repo._connect() as db:
        row = db.execute('SELECT user_id FROM live_binding_codes WHERE digest=? AND expires>?', (digest,time.time())).fetchone()
        if not row:
            return False
        uid = row[0]
        account = owner(db, uid)
        if (message.get('from') or {}).get('id') != account:
            return False
    verified = bot.verify_chat(chat['id'], account)
    thread = live.number(message.get('message_thread_id')) if message.get('is_topic_message') else 0
    if thread and not verified.get('is_forum'):
        return False
    name = verified['title'] + (f' / 话题 {thread}' if thread else '')
    with repo._connect() as db:
        if db.execute('DELETE FROM live_binding_codes WHERE user_id=? AND digest=? AND expires>?',
                      (uid,digest,time.time())).rowcount != 1:
            return False
        save_target(db, uid, account, verified['id'], thread, name, 'forum' if verified.get('is_forum') else verified['type'])
    return True


def claim(repo, now):
    with repo.transaction() as unit:
        db = unit._transaction_connection
        db.execute("""UPDATE live_queue SET status='unknown',error='发布进程中断，请核实送达状态'
                   WHERE status='sending' AND touched<?""", (now-120,))
        row = db.execute('''SELECT q.*,t.chat,t.thread,t.owner,t.user_id,t.kind target_kind,p.message_id reply_to
            FROM live_queue q JOIN live_targets t ON q.target_id=t.id
            LEFT JOIN live_queue p ON p.id=q.parent
            WHERE t.enabled=1 AND q.status='ready' AND q.due<=? AND (q.parent IS NULL OR p.status='sent')
              AND NOT EXISTS (SELECT 1 FROM live_chat_limits WHERE chat=t.chat AND available>?)
            ORDER BY CASE q.kind WHEN 'bet' THEN 0 WHEN 'result' THEN 0 ELSE 1 END,q.id LIMIT 1''', (now,now)).fetchone()
        if not row:
            return None
        db.execute('INSERT OR REPLACE INTO live_chat_limits VALUES(?,?)', (row['chat'], now+4))
        db.execute("UPDATE live_queue SET status='sending',touched=?,attempts=attempts+1 WHERE id=?", (now,row['id']))
        return dict(row)


def deliver(repo, bot, now):
    task = claim(repo, now)
    if not task:
        return False
    mid = task['message_id']
    status, error, disable, due = 'sent', '', False, now
    sending = False
    try:
        with repo._connect() as db:
            if owner(db, task['user_id']) != task['owner']:
                raise PermissionError()
        chat = task['chat']
        if task['target_kind'] != 'private':
            bot.verify_chat(chat, task['owner'])
        sending = True
        if mid:
            bot.edit_text(chat, mid, task['body'])
        else:
            result = bot.send_text(chat, task['body'], thread_id=task['thread'], reply_to=task['reply_to'])
            mid = live.number(result['message_id'])
            if task['kind'] in ('board','hall') and task['target_kind'] != 'private':
                try:
                    bot.pin(chat, mid)
                except Exception:
                    error = '看板已发送，置顶失败'
    except HTTPError as exc:
        try:
            response = json.loads(exc.read())
            wait = max(5, int(response.get('parameters',{}).get('retry_after', 30)))
        except Exception:
            response, wait = {}, 30
        if exc.code == 429:
            status, due, error = 'ready', now+wait, 'Telegram 限流，等待重试'
        elif mid and 'message is not modified' in str(response.get('description','')).lower():
            pass
        elif exc.code in (400,403):
            status, disable, error = 'failed', True, '请检查话题、原消息和管理权限'
        else:
            status, error = 'unknown', '请求异常，请核实送达状态'
    except (PermissionError, ValueError):
        status, disable, error = ('unknown', False, '未获消息编号') if sending else ('failed', True, '账号或目标权限已变化')
    except Exception:
        if sending and not mid:
            status, error = 'unknown', '未收到回执，请先核实是否已发送'
        else:
            status, error = ('ready' if task['attempts'] < 4 else 'failed'), '目标确认或消息更新失败'
            due = now + 15 * 2**min(task['attempts'], 4)
    with repo._connect() as db:
        db.execute('''UPDATE live_queue SET status=?,message_id=?,error=?,due=? WHERE id=? AND status='sending' ''',
                   (status,mid,error,due,task['id']))
        if disable or (status == 'sent' and error):
            db.execute('UPDATE live_targets SET enabled=?,error=? WHERE id=?',(not disable,error,task['target_id']))
        if status == 'ready' and error.startswith('Telegram'):
            db.execute('UPDATE live_chat_limits SET available=MAX(available,?) WHERE chat=?', (due,task['chat']))
    return True


def tick(repo, bot=None, *, now=None):
    now = int(time.time()) if now is None else now
    with repo._connect() as db:
        sessions = live.rows(db, "SELECT id FROM live_sessions WHERE status!='ended' OR ended>?", (now-86400,))
    for item in sessions:
        try:
            with repo.transaction() as unit:
                db = unit._transaction_connection
                session = db.execute('SELECT * FROM live_sessions WHERE id=?', (item['id'],)).fetchone()
                live.sync_session(db, session, now)
        except Exception as exc:
            logging.error('live sync session=%s error=%s', item['id'], type(exc).__name__)
    with repo.transaction() as unit:
        db = unit._transaction_connection
        live.schedule(db, now)
        db.execute('INSERT OR REPLACE INTO live_clock VALUES(1,?,?)', (now, int(bot is not None)))
    if bot:
        for _ in range(5):
            if not deliver(repo, bot, now):
                break


def main():
    from pc28touzhu.config import get_runtime_config
    from pc28touzhu.main import build_repository
    config, repo = get_runtime_config(), build_repository()
    while True:
        try:
            tick(repo, configured_bot(repo, config))
        except Exception as exc:
            logging.error('live worker error=%s', type(exc).__name__)
        time.sleep(2)


if __name__ == '__main__':
    main()
