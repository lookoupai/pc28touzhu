"""Promote and execute segmented experiments on disposable ledgers."""
import os
from datetime import timedelta
from unittest.mock import patch

from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.platform_service import resolve_pending_pc28_progressions_from_draws
from tests.lab_promotion_fixture import PromotionRuntimeFixture
from tests.test_rule_lab_source import SourceFixture


class ChasePromotionTests(PromotionRuntimeFixture):
    def setUp(self):
        super().setUp()
        self.chase_source = SourceFixture(self.root / 'chase_source.db')
        self._known_issues = set()
        self.chase_source.execute("INSERT INTO predictors VALUES(15,'chase','pc28',1,1,'records','offline')")
        environment = patch.dict(os.environ, {'RULE_LAB_SOURCE_DB': str(self.chase_source.path)})
        environment.start()
        self.addCleanup(environment.stop)

    def evaluate(self, matches=True):
        # A covered draw satisfies hit streak, an uncovered draw breaks it.
        opened = self.now - timedelta(seconds=20)
        for offset in (-1, 0):
            issue = self.latest + offset
            if issue not in self._known_issues:
                at = opened + timedelta(seconds=210 * offset)
                self.chase_source.draw(issue, at, (1, 2, 4) if matches else (1, 2, 3),
                                       available=at + timedelta(seconds=1))
                self.chase_source.prediction(issue,at,predictor_id=15,combo='小双')
                self._known_issues.add(issue)
        return super().evaluate(matches)
    def settle(self, triplet):
        for job in self.repo.list_execution_jobs(user_id=self.uid):
            if job['status'] == 'pending':
                self.repo.report_job_result(str(job['id']), 'local', 1, 'delivered', 'local',
                                            self.now.isoformat(), {}, None)
        decision_time = self.now
        opened = decision_time + timedelta(seconds=190)
        self.now = opened + timedelta(seconds=1)
        try:
            return resolve_pending_pc28_progressions_from_draws(self.repo, user_id=self.uid,
                draw_items=[dict(issue_no=str(self.latest+1), observed_at=self.now.isoformat(),
                                 draw_context=dict(triplet=list(triplet), open_time=opened.isoformat()))])
        finally:
            self.now = decision_time

    def promote_chase(self, multiplier=2, *, cooldown=0, capital=100, condition=None):
        return self.promote(
            metric='kill_group', mode='martingale', amount=1,
            settlement='pc28_high_regular', multiplier=multiplier, max_steps=3,
            refund_action='hold', cap_action='stop_round',
            initial_capital=capital, max_stake=50, chase={'max_losses': 3},
            condition=condition or {'type':'hit_streak','operator':'gte','threshold':2},
            risk=dict(version=1, mode='round', round=dict(enabled=False),
                      day=dict(enabled=False), cooldown_issues=cooldown,
                      execution_contract_version=2),
        )

    def test_experiment_creation_preserves_chase_and_budget(self):
        created = self.promote_chase(3)
        saved = self.repo.get_auto_trigger_rule(created['rule_id'])['routes'][0]
        self.assertEqual(saved['staking_policy']['chase'], {'max_losses': 3})
        self.assertEqual(saved['staking_policy']['multiplier'], 3)
        self.assertEqual(saved['staking_policy']['execution_limits']['initial_capital'], 100)
        self.assertEqual(created['status'], 'inactive')

    def test_partial_refund_advances_but_profit_closes_the_segment(self):
        self.promote_chase()
        job = self.start()
        self.assertEqual(job['stake_plan']['amount'], 3)
        self.settle((1, 4, 8))  # Covered, but only one of three selections refunds.
        self.assertEqual(self.repo.get_progression_event(job['progression_event_id'])['net_delta'], -2)
        self.repo = DatabaseRepository(self.repo.db_path)
        self.settle((1, 4, 8))
        self.advance()
        signal = self.signal()
        next_job = dispatch_signal(self.repo, signal['id'], draw_clock=self.clock())['jobs'][0]
        self.assertEqual(next_job['stake_plan']['amount'], 6)
        self.settle((1, 2, 4))  # Covered, standard payout.
        self.advance()
        signal = self.signal()
        self.assertEqual(dispatch_signal(self.repo, signal['id'], draw_clock=self.clock())['created_count'], 0)
        self.assertEqual(self.evaluate()['summary']['triggered_count'], 0)  # Evidence still at closing issue.
        self.advance()
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'], 1)
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.uid)[-1]['stake_plan']['amount'], 3)

    def test_final_loss_closes_until_new_evidence_and_cooldown(self):
        self.promote_chase(3, cooldown=10)
        job = self.start()
        for step, amount in enumerate((3, 9, 27), start=1):
            if step > 1:
                self.advance()
                signal = self.signal()
                job = dispatch_signal(self.repo, signal['id'], draw_clock=self.clock())['jobs'][0]
            self.assertEqual(job['stake_plan']['amount'], amount)
            self.settle((1, 2, 3))  # 小双 is the excluded selection.
        self.advance(7)
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'], 0)
        self.advance()
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'], 1)
        self.assertEqual(self.repo.list_execution_jobs(user_id=self.uid)[-1]['stake_plan']['amount'], 3)

    def test_exhaustion_ends_execution_without_reopening_at_a_cheaper_layer(self):
        self.promote_chase(3, capital=30)
        self.start()
        self.settle((1, 2, 3))
        self.advance()
        signal = self.signal()
        self.assertEqual(dispatch_signal(self.repo, signal['id'], draw_clock=self.clock())['jobs'][0]['stake_plan']['amount'], 9)
        self.settle((1, 2, 3))
        self.advance()
        signal = self.signal()
        self.assertEqual(dispatch_signal(self.repo, signal['id'], draw_clock=self.clock())['created_count'], 0)
        history = self.repo.get_latest_chase_round(route_id=self.route_id, subscription_id=self.sid, user_id=self.uid)
        self.assertEqual((history['status'], history['end_reason']), ('closed', 'insufficient_next_stake'))
        self.advance(2)
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'], 0)

    def test_edited_execution_capital_preserves_original_experiment(self):
        self.promote_chase()
        preview = self.ready(origin=self.preview_result['origin'], initial_capital=50)
        self.assertTrue(preview['can_create'], preview['blockers'])
        created = self.create(preview, 'edited-capital')
        rule = self.repo.get_auto_trigger_rule(created['rule_id'])
        self.assertEqual(rule['routes'][0]['staking_policy']['execution_limits']['initial_capital'], 50)
        self.assertEqual(preview['source']['staking_policy']['initial_capital'], 100)
        self.assertTrue(any(item['field']=='initial_capital' for item in preview['differences']))

    def test_coverage_window_rejects_late_predictions_until_they_age_out(self):
        self.promote_chase(condition={'type':'hit_rate','operator':'gte','threshold':85,'window_size':50})
        opened = self.now-timedelta(seconds=20)
        for offset in range(-49,1):
            issue = self.latest+offset
            at = opened+timedelta(seconds=210*offset)
            self.chase_source.draw(issue,at,(1,2,4))
            self.chase_source.prediction(issue,at,predictor_id=15,combo='小双',
                created=at-timedelta(seconds=30 if offset==0 else 120))
            self._known_issues.add(issue)
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'],0)
        self.advance(50)
        opened = self.now-timedelta(seconds=20)
        for offset in range(-49,1):
            issue = self.latest+offset
            at = opened+timedelta(seconds=210*offset)
            self.chase_source.draw(issue,at,(1,2,4))
            self.chase_source.prediction(issue,at,predictor_id=15,combo='小双')
            self._known_issues.add(issue)
        self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'],1)
