"""Finite limits gate automatic route creation before events/jobs are persisted."""
import unittest
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule
from tests.lab_promotion_fixture import PromotionRuntimeFixture


class FundedDispatchTests(PromotionRuntimeFixture):
    def configured_route(self, *, metric='combo', mode='fixed', amount=1, max_stake=500):
        self.promote(metric=metric, mode=mode, amount=amount)
        subscription = self.repo.get_subscription(self.sid)
        strategy = dict(subscription['strategy_v2'])
        policy = dict(strategy['staking_policy'])
        policy['execution_limits'] = {'version': 1, 'initial_capital': 1000,
                                      'max_stake': max_stake,
                                      'day_transition': 'carry'}
        strategy['staking_policy'] = policy
        route = dict(self.rule['routes'][0], staking_mode='override', staking_policy=policy)
        self.rule = update_auto_trigger_rule(self.repo, rule_id=self.rid, user_id=self.uid,
                                             payload={'routes':[route]})['item']
        self.route_id = self.rule['routes'][0]['id']
        return self.rule

    def test_fixed_plan_above_per_bet_cap_never_creates_event_or_job(self):
        self.configured_route(metric='combo', mode='fixed', amount=3, max_stake=2)
        signal = self.signal()
        result = run_auto_trigger_cycle(self.repo, user_id=self.uid, rule_id=self.rid, now=self.now,
            draw_clock=self.clock(), fetcher=lambda _: {'latest_settled_issue':str(self.latest),
              'metrics':{'combo':{'streaks':{'current_miss_streak':2}}}})
        self.assertEqual(result['summary']['triggered_count'], 1, result)
        dispatch_result=result['rules'][0]['events'][0]['snapshot']['dispatch_result']
        self.assertEqual(dispatch_result['created_count'], 0, dispatch_result)
        self.assertEqual(dispatch_result['skipped_count'], 1, dispatch_result)
        self.assertEqual(self.counts()['execution_jobs'], 0)
        with self.repo._connect() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM subscription_progression_events WHERE auto_trigger_rule_id=?',
                                          (self.rid,)).fetchone()[0], 0)
        self.assertEqual(signal['bet_type'], 'combo')

    def test_roll_stake_above_per_unit_cap_waits_without_charging_budget(self):
        self.configured_route(metric='combo', mode='win_streak_roll', amount=10, max_stake=2)
        self.signal()
        result = self.evaluate()
        self.assertEqual(result['summary']['skipped_count'], 1, result)
        self.assertEqual(result['rules'][0]['events'][0]['reason'], 'stake_limit', result)
        self.assertEqual(self.counts()['execution_jobs'], 0)
        self.assertIsNone(self.repo.get_auto_trigger_cycle_session(
            rule_id=self.rid,subscription_id=self.sid,user_id=self.uid))


if __name__ == '__main__':
    unittest.main()
