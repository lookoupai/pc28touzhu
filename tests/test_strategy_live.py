import json
import time
import unittest
from io import BytesIO
from urllib.error import HTTPError
from unittest.mock import Mock

from pc28touzhu.api.app import PlatformApiApplication, build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value
from pc28touzhu.services import strategy_live as live, live_publisher as publisher
from tests import test_win_streak_roll_dispatch as roll, test_execution_acceptance as acceptance


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.fx = roll.WinStreakRollDispatchTests()
        self.fx.setUp()
        self.addCleanup(self.fx.doCleanups)
        self.uid = self.fx.user_id
        self.repo = self.fx.repo
        self.now = int(time.time())
        with self.repo._connect() as db:
            db.execute("UPDATE users SET status='active' WHERE id=?", (self.uid,))
        self.repo.update_user_telegram_binding(user_id=self.uid,telegram_user_id=888,telegram_chat_id='888',
                                              telegram_username='',telegram_bound_at=self.fx._iso_now())
        self.tid = publisher.bind(self.repo,self.uid,{'action':'private'},None)['id']
        self.bot = Mock()
        self.bot.send_text.return_value = {'message_id': 123}
        self.bot.verify_chat.return_value = {'id':-1001,'type':'supergroup','title':'测试群','is_forum':True}

    def start(self, **data):
        self.sid = live.manage(self.repo,self.uid,dict({'action':'create','name':'公开名称','source':'manual',
            'source_id':self.fx.subscription['id'],'stream':[self.tid],'board':False},**data),now=self.now)['id']
        return self.sid

    def view(self, sid=None):
        with self.repo._connect() as db:
            return live.overview(db,self.uid,self.now,sid)

    def action(self, action, **data):
        return live.manage(self.repo,self.uid,{'action':action,'id':self.sid,**data})

    def test_combined_settlement_and_multiple_destinations(self):
        base = publisher.bind(self.repo,self.uid,dict(action='chat',chat='-1001'),self.bot)['id']
        self.bot.create_topic.return_value = 15
        topic = publisher.bind(self.repo,self.uid,dict(action='topic',id=base,name='过关'),self.bot)['id']
        self.start(stream=[self.tid,topic],hall=[base],board=True)
        result = self.fx._dispatch()
        self.fx._deliver_and_settle(result,triplet=[1,3,5])
        publisher.tick(self.repo,self.bot,now=self.now)
        detail = self.view(self.sid)
        self.assertEqual(len(detail['entries']),1)
        entry = detail['entries'][0]
        self.assertEqual(entry['status'],'settled')
        self.assertEqual(entry['stake'],10000)
        self.assertEqual(len(entry['details']['legs']),2)
        self.assertEqual(entry['net'],sum(live.cents(self.repo.get_progression_event(j['progression_event_id'])['net_delta']) for j in result['jobs']))
        self.assertEqual(detail['stats']['balance'],10000+entry['net'])
        for delta in (5,10,15,20):
            publisher.tick(self.repo,self.bot,now=self.now+delta)
        self.assertEqual(self.bot.send_text.call_count,7)
        self.assertEqual(self.bot.pin.call_count,2)
        replies = [c for c in self.bot.send_text.call_args_list if c.kwargs['reply_to']]
        self.assertEqual({c.kwargs['thread_id'] for c in replies},{0,15})
        self.assertTrue(all(c.kwargs['reply_to']==123 for c in replies))
        self.assertNotIn('滚仓来源', str(self.bot.send_text.call_args_list))

    def test_paused_window_is_excluded_and_stop_drains(self):
        self.start()
        result = self.fx._dispatch()
        self.fx._report(result['jobs'][0],'delivered')
        self.action('pause')
        self.action('stop')
        publisher.tick(self.repo,now=self.now)
        self.assertEqual(self.view(self.sid)['stats']['pending'],1)
        self.assertEqual(self.view(self.sid)['session']['status'],'closing')
        self.fx._deliver_and_settle(result,triplet=[1,3,5])
        publisher.tick(self.repo,now=self.now)
        self.assertEqual(self.view(self.sid)['session']['status'],'ended')
        self.start()
        self.action('pause')
        self.fx._deliver_and_settle(self.fx._dispatch(),triplet=[1,3,5])
        self.action('resume')
        publisher.tick(self.repo,now=self.now)
        self.assertEqual(self.view(self.sid)['entries'],[])

    def test_failed_send_excluded(self):
        self.start()
        result = self.fx._dispatch()
        self.fx._report(result['jobs'][0],'failed')
        publisher.tick(self.repo,now=self.now)
        self.assertEqual(self.view(self.sid)['entries'],[])

    def test_chat_cooldown_survives_new_topic_and_restart(self):
        base = publisher.bind(self.repo,self.uid,dict(action='chat',chat='-1001'),self.bot)['id']
        self.bot.create_topic.return_value = 48
        topic = publisher.bind(self.repo,self.uid,dict(action='topic',id=base,name='话题'),self.bot)['id']
        self.start(stream=[base],board=True)
        self.bot.send_text.side_effect = HTTPError('offline',429,'wait',{},BytesIO(b'{"parameters":{"retry_after":50}}'))
        publisher.tick(self.repo,self.bot,now=self.now)
        self.repo.initialize_database()
        live.manage(self.repo,self.uid,dict(action='test',id=topic),now=self.now+1)
        self.bot.send_text.side_effect = None
        publisher.tick(self.repo,self.bot,now=self.now+30)
        self.assertEqual(self.bot.send_text.call_count,1)
        publisher.tick(self.repo,self.bot,now=self.now+51)
        self.assertEqual(self.bot.send_text.call_count,2)
        publisher.tick(self.repo,self.bot,now=self.now+56)
        self.assertEqual(self.bot.send_text.call_count,3)

    def test_interrupted_delivery_never_auto_replays(self):
        self.start(board=True)
        publisher.tick(self.repo,now=self.now)
        self.assertTrue(publisher.claim(self.repo,self.now))
        publisher.tick(self.repo,self.bot,now=self.now+125)
        self.assertEqual(self.view()['queue'][0]['status'],'unknown')
        self.bot.send_text.assert_not_called()

    def test_post_draw_only_and_corrected_daily(self):
        self.start(delay=-1)
        result = self.fx._dispatch()
        self.fx._report(result['jobs'][0],'delivered')
        publisher.tick(self.repo,self.bot,now=self.now)
        self.bot.send_text.assert_not_called()
        self.fx._deliver_and_settle(result,triplet=[1,3,5])
        with self.repo._connect() as db:
            db.execute("UPDATE subscription_progression_events SET settled_at='2024-02-01T16:01:00Z'")
        for delta in [0,5,10]:
            publisher.tick(self.repo,self.bot,now=self.now+delta)
        self.assertIn('2024-02-02',self.bot.send_text.call_args.args[1])
        self.action('stop')
        publisher.tick(self.repo,now=self.now+11)
        with self.repo._connect() as db:
            db.execute("UPDATE subscription_progression_events SET settled_at='2024-02-01T15:55:00Z'")
        publisher.tick(self.repo,now=self.now+12)
        with self.repo._connect() as db:
            daily = dict(db.execute("SELECT substr(key,-10),body FROM live_queue WHERE kind='daily'"))
        self.assertIn('已结算 0 笔',daily['2024-02-02'])
        self.assertIn('已结算 1 笔',daily['2024-02-01'])

    def test_group_hit_and_net_loss(self):
        from tests.test_group_dispatch import GroupDispatchTests
        fx = GroupDispatchTests()
        fx.setUp()
        self.addCleanup(fx.doCleanups)
        sid = live.manage(fx.repo,fx.user,dict(action='create',name='杀组',source='manual',source_id=fx.sub['id']))['id']
        _, job = fx.dispatch()
        fx.deliver(job)
        fx.resolve(job,13)
        publisher.tick(fx.repo)
        with fx.repo._connect() as db:
            entry = live.overview(db,fx.user,self.now,sid)['entries'][0]
        self.assertTrue(entry['details']['hit'])
        self.assertEqual(entry['net'],-2000)
        self.assertEqual(len(entry['details']['legs']),3)

    def test_timeout_requires_review_and_reply_waits(self):
        self.start(delay=30)
        self.fx._deliver_and_settle(self.fx._dispatch(),triplet=[1,3,5])
        self.bot.send_text.side_effect = TimeoutError()
        publisher.tick(self.repo,self.bot,now=self.now)
        self.assertFalse(self.bot.send_text.called)
        for delta in (31,60,120):
            publisher.tick(self.repo,self.bot,now=self.now+delta)
        self.assertEqual(self.bot.send_text.call_count,1)
        task = self.view()['queue'][0]
        self.assertEqual(task['status'],'unknown')
        self.action('confirm',id=task['id'],message_id=567)
        self.bot.send_text.side_effect = None
        publisher.tick(self.repo,self.bot,now=self.now+130)
        self.assertEqual(self.bot.send_text.call_args.kwargs['reply_to'],567)

    def test_target_binding_requires_owner_and_single_use(self):
        command = publisher.bind(self.repo,self.uid,dict(action='code'),None)['command']
        message = {'chat':{'id':-1001,'type':'supergroup'},'from':{'id':777},'is_topic_message':True,
                   'message_thread_id':12345,'text':command}
        self.assertFalse(publisher.group_command(self.repo,self.bot,message))
        message['from']['id'] = 888
        self.assertTrue(publisher.group_command(self.repo,self.bot,message))
        self.assertFalse(publisher.group_command(self.repo,self.bot,message))
        self.assertEqual(self.view()['targets'][-1]['thread'],12345)

    def test_unbind_disables_publication(self):
        self.start(board=True)
        self.repo.clear_user_telegram_binding(user_id=self.uid)
        publisher.tick(self.repo,self.bot,now=self.now)
        self.assertFalse(self.bot.send_text.called)
        self.assertEqual(self.view()['targets'][0]['enabled'],0)

    def test_invalid_target_rolls_back_and_other_user_cannot_access(self):
        other = self.repo.create_user('other-person')
        with self.assertRaises(ValueError):
            self.start(stream=[self.tid,999])
        self.assertFalse(self.view()['sessions'])
        self.start(shared=True)
        with self.assertRaises(ValueError):
            live.manage(self.repo,other,dict(action='pause',id=self.sid))
        with self.assertRaises(ValueError):
            live.manage(self.repo,other,dict(action='test',id=self.tid))
        with self.repo._connect() as db, self.assertRaises(ValueError):
            live.overview(db,other,self.now,self.sid)
        with self.assertRaises(ValueError):
            self.start()
        self.assertEqual(len(self.view()['books']),1)

    def test_auto_and_manual_same_plan_separate_shared_money(self):
        manual = self.start(shared=True)
        book = self.view()['books'][0]['id']
        with self.repo._connect() as db:
            rule = db.execute("INSERT INTO auto_trigger_rules(user_id,name) VALUES(?,'规则')", (self.uid,)).lastrowid
        auto = self.start(source='auto',source_id=rule,book_id=book)
        self.fx._deliver_and_settle(self.fx._dispatch(),triplet=[1,3,5])
        with self.repo._connect() as db:
            db.execute('UPDATE subscription_progression_events SET auto_trigger_rule_id=?',(rule,))
        publisher.tick(self.repo,now=self.now)
        self.assertEqual(self.view(manual)['entries'],[])
        self.assertEqual(len(self.view(auto)['entries']),1)
        self.assertEqual(self.view(auto)['stats']['balance'], self.view(manual)['stats']['balance'])

    def test_api_uses_logged_in_account(self):
        app = PlatformApiApplication(self.repo,'dummy','fixture')
        code = []
        def request(headers):
            env = build_testing_environ('/api/platform/live',headers=headers)
            return json.loads(b''.join(app(env,lambda status, h:code.append(status))))
        request({})
        self.assertTrue(code[-1].startswith('401'))
        value = build_session_cookie_value(self.uid,'fixture')
        self.assertTrue(request({'HTTP_COOKIE':f'{SESSION_COOKIE_NAME}={value}'})['bound'])


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.fx = acceptance.ExecutionAcceptanceTests()
        self.fx.setUp()
        self.addCleanup(self.fx.doCleanups)
        self.repo, self.uid = self.fx.repo, self.fx.user
        self.sid = live.manage(self.repo,self.uid,dict(action='create',name='场次',source='manual',source_id=self.fx.subscription))['id']

    def sync(self):
        publisher.tick(self.repo)
        with self.repo._connect() as db:
            return live.overview(db,self.uid,int(time.time()),self.sid)

    def test_shared_event_separate_deliveries(self):
        self.fx.test_shared_event_can_send_initial_message_to_each_enabled_target()
        with self.repo._connect() as db:
            second = db.execute('SELECT * FROM execution_jobs ORDER BY id DESC LIMIT 1').fetchone()
        self.fx.report(dict(second,job_id=second['id'], attempt_token=second['claim_token'],attempt_no=1),'delivered')
        self.assertEqual(self.sync()['stats']['pending'],2)
        with self.repo._connect() as db:
            db.execute("UPDATE subscription_progression_events SET status='settled',net_delta=-1,settled_at='2026-12-10T01:00:00Z'")
        self.assertEqual(self.sync()['stats']['balance'],9800)
        self.assertEqual(self.sync()['stats']['balance'],9800)

    def test_accepted_only_once(self):
        self.fx.test_verified_acceptance_and_duplicate_report_apply_once()
        self.assertEqual(len(self.sync()['entries']),1)

    def test_unconfirmed(self):
        self.fx.test_telegram_delivery_without_acceptance_never_settles()
        self.assertEqual(self.sync()['entries'][0]['status'],'unknown')

    def test_rejection(self):
        self.fx.test_explicit_rejection_voids_without_profit()
        self.assertEqual(self.sync()['entries'][0]['status'],'rejected')
        self.assertEqual(self.sync()['stats']['balance'],10000)
