"""Versioned risk accounting on disposable real SQLite ledgers."""
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.executor.db_repository import DatabaseRepository


V2 = {'execution_contract_version': 2, 'stat_date_basis': 'draw',
      'admission_date_basis': 'decision'}


class ExecutionLedgerFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'ledger.db'
        self.repo = DatabaseRepository(str(self.path))
        self.repo.initialize_database()
        self.now = '2026-12-02T15:55:00Z'
        timer = patch('pc28touzhu.executor.db_repository._utc_now_iso', side_effect=lambda: self.now)
        timer.start()
        self.addCleanup(timer.stop)
        self.uid = self.repo.create_user_record(username='owner', role='admin')['id']
        self.other = self.repo.create_user_record(username='other', role='admin')['id']
        self.source = self.repo.create_source_record(owner_user_id=self.uid, source_type='manual',
            name='local', status='active', config={})
        self.sub = self.repo.create_subscription_record(user_id=self.uid, source_id=self.source['id'],
            strategy={'staking_policy': {'mode': 'fixed', 'fixed_amount': 10}}, status='active')
        self.target = self.repo.create_delivery_target_record(user_id=self.uid,
            executor_type='telegram_group', target_key='test', target_name='local', status='active')
        self.control = dict(V2, enabled=True, profit_target=20, loss_limit=20,
                            hit_rate_gate={'enabled': False, 'threshold': 0, 'min_settled_count': 20})
        self.rule = self.repo.create_auto_trigger_rule_record(user_id=self.uid, name='version two',
            subscription_ids=[self.sub['id']], daily_risk_control=self.control,
            routes=[{'delivery_target_id': self.target['id'], 'route_risk_mode': 'inherit_rule'}])
        self.rid = self.rule['id']
        self.route_id = self.rule['routes'][0]['id']
        self.signals = {}
        self.run = self.repo.ensure_auto_trigger_rule_run(rule_id=self.rid, user_id=self.uid,
            subscription_id=self.sub['id'], stat_date='2026-12-01', started_issue_no='4000000')

    def event(self, issue='4000001', leg='', *, route=True, rule=None):
        rule = rule or self.rule
        if issue not in self.signals:
            self.signals[issue] = self.repo.create_signal_record(source_id=self.source['id'], lottery_type='pc28',
                issue_no=issue, bet_type='big_small', bet_value='大', published_at=self.now)
        signal = self.signals[issue]
        return self.repo.create_progression_event_record(subscription_id=self.sub['id'], user_id=self.uid,
            signal_id=signal['id'], issue_no=issue, progression_step=1, stake_amount=10,
            base_stake=10, multiplier=2, max_steps=1, refund_action='hold', cap_action='reset',
            auto_trigger_rule_id=rule['id'], auto_trigger_rule_run_id=self.run['id'] if rule['id']==self.rid else None,
            auto_trigger_route_id=rule['routes'][0]['id'] if route and rule['routes'] else None,
            auto_trigger_stat_date='2026-12-01', leg_key=leg)

    def method(self, unit, name):
        method = getattr(unit, name, None)
        self.assertTrue(callable(method), 'Missing required versioned ledger capability: ' + name)
        return method

    def seal(self, unit, events):
        return self.method(unit, 'seal_auto_trigger_risk_group')(
            user_id=self.uid, event_ids=[event['id'] for event in events])

    def prepare(self, unit, event, **changes):
        values = dict(user_id=self.uid, progression_event_id=event['id'],
            draw_open_at='2026-12-02T15:59:00Z', result_available_at='2026-12-02T16:01:00Z',
            processed_at='2026-12-02T16:01:00Z')
        values.update(changes)
        self.now = values['processed_at']
        return self.method(unit, 'prepare_auto_trigger_risk_settlement')(**values)

    def settled_fact(self, unit, event, net, *, result=None, prediction_hit=None):
        # Seed the persisted economic facts produced by the existing money calculator.
        # W3 integrates these APIs into that calculator's existing transaction.
        kind = result or ('hit' if net > 0 else 'miss' if net < 0 else 'refund')
        with unit._connect() as conn:
            conn.execute("""UPDATE subscription_progression_events SET status='settled',
                resolved_result_type=?,prediction_hit=?,profit_delta=?,loss_delta=?,net_delta=?,
                settled_at=? WHERE id=?""", (kind, prediction_hit, max(net,0)/100,
                max(-net,0)/100, net/100, '2026-12-02T16:01:00Z', event['id']))

    def record(self, unit, event):
        return self.method(unit, 'record_auto_trigger_risk_settlement')(
            user_id=self.uid, progression_event_id=event['id'])

    def day(self, route_id=0):
        return self.method(self.repo, 'get_auto_trigger_risk_day')(
            user_id=self.uid, rule_id=self.rid, route_id=route_id, stat_date='2026-12-02')


class ExecutionRiskLedgerTests(ExecutionLedgerFixture):
    def test_event_freezes_version_admission_date_and_controls(self):
        event = self.event()
        self.assertEqual(event.get('execution_contract_version'), 2)
        self.assertEqual(event.get('admission_stat_date'), '2026-12-02')
        self.assertEqual(event['auto_trigger_stat_date'], '2026-12-01')
        snapshot = event.get('execution_snapshot') or {}
        self.assertEqual(snapshot.get('decision_at'), self.now)
        self.assertEqual(snapshot.get('rule_daily_risk_control'), self.control)
        with self.repo._connect() as conn:
            conn.execute('UPDATE auto_trigger_rules SET daily_risk_control_json=? WHERE id=?',
                         (json.dumps({'enabled': False}), self.rid))
        reread = self.repo.get_progression_event(event['id'])
        self.assertEqual(reread.get('execution_snapshot'), snapshot)
        self.assertEqual(reread.get('execution_contract_version'), 2)

    def test_config_hash_is_stable_across_event_times_but_changes_with_risk(self):
        first=self.event()
        self.now='2026-12-02T15:56:00Z'
        second=self.event(issue='4000002')
        self.assertEqual(first['execution_snapshot']['config_hash'],second['execution_snapshot']['config_hash'])
        changed=dict(self.control,loss_limit=30)
        with self.repo._connect() as conn:
            conn.execute('UPDATE auto_trigger_rules SET daily_risk_control_json=? WHERE id=?',
                         (json.dumps(changed),self.rid))
        third=self.event(issue='4000003')
        self.assertNotEqual(first['execution_snapshot']['config_hash'],third['execution_snapshot']['config_hash'])

    def test_missing_time_waits_without_mutating_event_or_money(self):
        event = self.event()
        with self.repo.transaction() as unit:
            before = unit.get_progression_event(event['id'])
            result = self.prepare(unit, event, draw_open_at=None)
            self.assertFalse(result['ready'])
            self.assertEqual(result['reason'], 'waiting_draw_time')
            self.assertEqual(unit.get_progression_event(event['id']), before)
        self.assertEqual(self.day()['net_cents'], 0)

    def test_valid_date_freeze_rolls_back_with_outer_failure(self):
        event = self.event()
        before = self.repo.get_progression_event(event['id'])
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.repo.transaction() as unit:
                self.assertTrue(self.prepare(unit, event)['ready'])
                raise RuntimeError('rollback')
        self.assertEqual(self.repo.get_progression_event(event['id']), before)

    def test_draw_day_money_posts_once_to_rule_and_route_without_old_day_pollution(self):
        event = self.event()
        with self.repo.transaction() as unit:
            self.seal(unit, [event])
            self.assertTrue(self.prepare(unit, event)['ready'])
            self.settled_fact(unit, event, -1000)
            self.assertTrue(self.record(unit, event)['posted'])
            self.assertFalse(self.record(unit, event)['posted'])
        for route_id in (0, self.route_id):
            row = self.day(route_id)
            self.assertEqual((row['net_cents'], row['settled_event_count']), (-1000, 1))
            self.assertEqual((row['financial_hit_count'], row['financial_miss_count']), (0, 1))
        event = self.repo.get_progression_event(event['id'])
        self.assertEqual(event['accounting_stat_date'], '2026-12-02')
        self.assertEqual(event['settled_at'], '2026-12-02T16:01:00Z')
        self.assertEqual(self.repo.get_auto_trigger_rule_daily_stat(
            user_id=self.uid,rule_id=self.rid,stat_date='2026-12-02')['settled_event_count'], 0)

    def test_multi_leg_financial_count_waits_for_whole_group(self):
        first, second = self.event(leg='main'), self.event(leg='aux')
        with self.repo.transaction() as unit:
            self.seal(unit, [first, second])
            self.prepare(unit, first)
            self.settled_fact(unit, first, 700)
            partial = self.record(unit, first)
            self.assertFalse(partial['group_complete'])
            partial_day=unit.get_auto_trigger_risk_day(user_id=self.uid,rule_id=self.rid,stat_date='2026-12-02')
            self.assertEqual((partial_day['net_cents'],partial_day['financial_hit_count']), (700,0))
            self.prepare(unit, second)
            self.settled_fact(unit, second, -1000)
            complete = self.record(unit, second)
            self.assertTrue(complete['group_complete'])
        day = self.day()
        self.assertEqual((day['net_cents'], day['settled_event_count']), (-300, 2))
        self.assertEqual((day['financial_hit_count'], day['financial_miss_count']), (0, 1))
        self.assertEqual((day['hit_count'], day['miss_count']), (1, 1))

    def test_zero_net_group_is_one_financial_refund(self):
        first, second = self.event(leg='main'), self.event(leg='aux')
        with self.repo.transaction() as unit:
            self.seal(unit, [first, second])
            for event, net in ((first,1000),(second,-1000)):
                self.prepare(unit,event);self.settled_fact(unit,event,net);self.record(unit,event)
        self.assertEqual((self.day()['financial_refund_count'], self.day()['financial_miss_count']), (1,0))

    def test_terminal_void_member_finishes_only_the_accepted_economics(self):
        first,second=self.event(leg='main'),self.event(leg='aux')
        with self.repo.transaction() as unit:
            group=self.seal(unit,[first,second]);self.prepare(unit,first)
            self.settled_fact(unit,first,700);self.record(unit,first)
            unit.update_progression_event_status(progression_event_id=second['id'],status='void')
            result=self.method(unit,'finalize_auto_trigger_risk_group')(user_id=self.uid,group_id=group['id'])
            self.assertTrue(result['group_complete'])
        self.assertEqual((self.day()['net_cents'],self.day()['settled_event_count'],
            self.day()['financial_hit_count']), (700,1,1))

    def test_all_void_group_does_not_invent_a_refund_bet(self):
        first,second=self.event(leg='main'),self.event(leg='aux')
        with self.repo.transaction() as unit:
            group=self.seal(unit,[first,second])
            for event in (first,second):unit.update_progression_event_status(progression_event_id=event['id'],status='void')
            result=self.method(unit,'finalize_auto_trigger_risk_group')(user_id=self.uid,group_id=group['id'])
            self.assertTrue(result['group_complete'])
            self.assertEqual(result['financial_result'],'void')
        self.assertEqual((self.day()['settled_event_count'],self.day()['financial_refund_count']),(0,0))

    def test_unconfirmed_void_member_does_not_finish_the_group(self):
        first,second=self.event(leg='main'),self.event(leg='aux')
        self.repo.create_execution_job_record(user_id=self.uid,signal_id=second['signal_id'],
            subscription_id=self.sub['id'],progression_event_id=second['id'],auto_trigger_route_id=self.route_id,
            delivery_target_id=self.target['id'],executor_type='telegram_group',idempotency_key='uncertain',
            planned_message_text='local-only',stake_plan={},execute_after=self.now,
            expire_at='2026-12-02T15:58:00Z',status='unconfirmed')
        with self.repo.transaction() as unit:
            group=self.seal(unit,[first,second]);self.prepare(unit,first)
            self.settled_fact(unit,first,700);self.record(unit,first)
            unit.update_progression_event_status(progression_event_id=second['id'],status='void')
            result=self.method(unit,'finalize_auto_trigger_risk_group')(user_id=self.uid,group_id=group['id'])
            self.assertFalse(result['group_complete'])
        self.assertEqual(self.day()['financial_hit_count'],0)

    def test_settled_money_failure_rolls_back_marker_and_group(self):
        event=self.event()
        with self.assertRaisesRegex(RuntimeError,'rollback'):
            with self.repo.transaction() as unit:
                self.seal(unit,[event]);self.prepare(unit,event)
                self.settled_fact(unit,event,-1000);self.record(unit,event)
                raise RuntimeError('rollback')
        self.assertEqual(self.day()['net_cents'],0)
        self.assertEqual(self.repo.get_progression_event(event['id'])['status'],'pending')

    def test_no_route_rule_total_is_not_counted_twice(self):
        rule = self.repo.create_auto_trigger_rule_record(user_id=self.uid, name='no route',
            subscription_ids=[self.sub['id']], daily_risk_control=self.control)
        event = self.event(route=False, rule=rule)
        with self.repo.transaction() as unit:
            self.seal(unit,[event]);self.prepare(unit,event);self.settled_fact(unit,event,-1000);self.record(unit,event)
        day = self.method(self.repo,'get_auto_trigger_risk_day')(
            user_id=self.uid,rule_id=rule['id'],stat_date='2026-12-02')
        self.assertEqual((day['net_cents'],day['financial_miss_count']),(-1000,1))

    def test_foreign_owner_and_mixed_group_are_rejected(self):
        first, second = self.event(leg='main'), self.event(issue='4000002',leg='aux')
        with self.repo.transaction() as unit:
            with self.assertRaises(ValueError):self.seal(unit,[first,second])
            with self.assertRaises(ValueError):self.prepare(unit,first,user_id=self.other)
        reader = self.method(self.repo,'get_auto_trigger_risk_day')
        with self.assertRaises(ValueError):reader(user_id=self.other,rule_id=self.rid,stat_date='2026-12-02')
        another=self.repo.create_auto_trigger_rule_record(user_id=self.uid,name='other rule',
            routes=[{'delivery_target_id':self.target['id']}])
        with self.assertRaises(ValueError):reader(user_id=self.uid,rule_id=self.rid,
            route_id=another['routes'][0]['id'],stat_date='2026-12-02')

    def test_group_membership_and_frozen_draw_cannot_be_reinterpreted(self):
        first, second = self.event(leg='main'), self.event(leg='aux')
        with self.repo.transaction() as unit:
            self.seal(unit,[first,second])
            with self.assertRaises(ValueError):self.seal(unit,[first])
            self.prepare(unit,first)
            with self.assertRaises(ValueError):self.prepare(unit,second,draw_open_at='2026-12-02T16:00:00Z')
            with self.assertRaises(ValueError):self.prepare(unit,first,draw_open_at='2026-12-02T15:58:00Z')

    def test_group_cannot_omit_an_existing_leg_or_acquire_a_new_leg(self):
        first,second=self.event(leg='main'),self.event(leg='aux')
        with self.repo.transaction() as unit:
            with self.assertRaises(ValueError):self.seal(unit,[first])
            self.seal(unit,[first,second])
        with self.assertRaises(ValueError):self.event(leg='extra')

    def test_unsealed_multi_leg_and_unsettled_event_cannot_post(self):
        event=self.event(leg='main')
        with self.repo.transaction() as unit:
            self.prepare(unit,event)
            with self.assertRaises(ValueError):self.record(unit,event)
            self.settled_fact(unit,event,1000)
            with self.assertRaises(ValueError):self.record(unit,event)

    def test_writes_require_outer_transaction(self):
        event=self.event()
        with self.assertRaises(RuntimeError):self.prepare(self.repo,event)
        with self.assertRaises(RuntimeError):self.seal(self.repo,[event])
        with self.assertRaises(RuntimeError):self.record(self.repo,event)


if __name__ == '__main__':
    unittest.main()
