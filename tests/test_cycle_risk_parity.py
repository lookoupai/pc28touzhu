"""Automatic rollover risk lifecycle against isolated ledgers."""
import unittest
from datetime import timedelta
from tests.lab_promotion_fixture import PromotionRuntimeFixture
from pc28touzhu.services.auto_trigger_cycle_service import _stopped_run_session_status


class CycleStopReasonTests(unittest.TestCase):
    def test_unknown_cycle_prefixed_stop_remains_blocked(self):
        status = _stopped_run_session_status(None, {}, {}, {
            'stop_reason': 'cycle_manual_stop', 'stat_date': '',
        })
        self.assertEqual(status, ('blocked', 'cycle_manual_stop'))


class CycleRiskParityTests(PromotionRuntimeFixture):
    def test_roll_round_profit_stop_matches_lab_waiting_state(self):
        self.promote(risk=dict(version=1, mode='round', round=dict(enabled=True, profit_target=5, loss_limit=100)))
        self.start()
        self.settle()
        with self.repo._connect() as c:
            runs = [dict(r) for r in c.execute('SELECT status,end_reason,net_profit FROM auto_trigger_route_subscription_runtime_runs')]
        state = self.repo.get_auto_trigger_cycle_state(rule_id=self.rid, subscription_id=self.sid, user_id=self.uid, route_id=self.route_id)
        session_status = self.session()['status']
        self.advance(2)
        self.signal()
        restart = self.evaluate()
        self.assertEqual(session_status, 'waiting', dict(session_status=session_status, cycle_status=state['status'],
            runs=runs, restart=restart))

    def test_roll_day_profit_stop_reopens_on_next_day(self):
        self.promote(risk=dict(version=1, mode='round', day=dict(enabled=True, profit_target=5, loss_limit=100)))
        self.start()
        self.settle()
        stopped_session = self.session()
        self.now += timedelta(days=1)
        self.advance(2)
        self.signal()
        result = self.evaluate()
        self.assertEqual(result['summary']['triggered_count'], 1, dict(previous_status=stopped_session['status'],
            previous_reason=stopped_session['stop_reason'], result=result))

    def test_kill_roll_round_loss_stop_matches_lab_waiting_state(self):
        self.promote(metric='kill_group', risk=dict(version=1, mode='round',
            round=dict(enabled=True, profit_target=100, loss_limit=5)), settlement='pc28_fullpay_2_8_regular')
        self.start()
        self.settle((1,4,8))
        state = self.repo.get_auto_trigger_cycle_state(rule_id=self.rid, subscription_id=self.sid, user_id=self.uid, route_id=self.route_id)
        self.assertEqual(self.session()['status'], 'waiting', dict(session_status=self.session()['status'],
            cycle_status=state['status'], balance=state['balance']))

    def test_finite_limit_closes_only_the_empty_owned_route_runtime(self):
        self.promote(target_streak=3)
        self.start()
        self.settle()
        session=self.session()
        run_id=session['active_run_id']
        route_id=self.route_id
        before=self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,subscription_id=self.sid,user_id=self.uid)
        with self.repo.transaction() as unit:
            stopped=unit.stop_auto_trigger_route_round_runtime(user_id=self.uid,rule_id=self.rid,
                subscription_id=self.sid,route_id=route_id,rule_run_id=run_id,end_reason='stake_limit')
            open_state=unit.auto_trigger_route_has_open_run(route_id=route_id,
                subscription_id=self.sid,user_id=self.uid)
        after=self.repo.get_auto_trigger_route_subscription_financial_state(
            route_id=route_id,subscription_id=self.sid,user_id=self.uid)
        self.assertTrue(stopped['closed'])
        self.assertFalse(open_state['has_open_run'])
        self.assertEqual(after,before)

