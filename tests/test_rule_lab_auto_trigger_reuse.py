"""Reuse a plan without losing experiment settings or changing other rules."""
import copy
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from pc28touzhu.services.dispatch_service import _route_effective_strategy
from pc28touzhu.services.platform_service import create_subscription
from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle, update_auto_trigger_rule_status
from pc28touzhu.services.dispatch_service import dispatch_signal
from tests.test_rule_lab_auto_trigger import PromotionFixture


class ReuseExperimentTests(PromotionFixture):
    def existing_fixed(self):
        return create_subscription(self.repo, {
            'user_id': self.uid, 'source_id': self.signal_source['id'], 'name': '共享均注',
            'strategy_v2': {
                'staking_policy': {'mode': 'fixed', 'fixed_amount': 9},
                'play_filter': {'mode': 'selected', 'selected_keys': ['combo:大单']},
                'settlement_policy': {'rule_source': 'subscription_fixed', 'settlement_rule_id': 'pc28_high_regular'},
                'risk_control': {'enabled': True, 'profit_target': 90, 'loss_limit': 90},
            },
        })['item']

    def reuse_preview(self, sub, **changes):
        p = self.preview()
        draft = {**p['draft'], 'subscription_mode': 'reuse', 'subscription_id': sub['id'],
                 'subscription_name': '', 'source_mode': 'existing', 'source_id': sub['source_id'],
                 'delivery_target_ids': [self.target['id']], **changes}
        return self.preview(draft)

    def test_default_prefers_same_source_fixed_and_preserves_unlimited_day_risk(self):
        sub = self.existing_fixed()
        with self.store._connect(write=True) as c:
            risk = json.loads(c.execute('SELECT risk_policy_json FROM lab_batches WHERE id=?', (self.batch['id'],)).fetchone()[0])
            risk['day']['hit_rate_gate'] = dict(enabled=True, threshold=20, min_settled_count=20)
            c.execute('UPDATE lab_batches SET risk_policy_json=? WHERE id=?', (json.dumps(risk), self.batch['id']))
        p = self.preview()
        self.assertEqual(p['draft']['subscription_mode'], 'reuse')
        self.assertEqual(p['draft']['subscription_id'], sub['id'])
        self.assertEqual(p['draft']['max_starts_per_day'], 0)
        self.assertEqual(p['draft']['day_risk']['hit_rate_gate'],
                         dict(enabled=True, threshold=20, min_settled_count=20, basis='financial'))
        self.assertTrue(p['draft']['day_risk']['enabled'])

    def test_reuse_creates_only_rule_and_snapshots_effective_execution(self):
        sub = self.existing_fixed()
        before = self.repo.get_subscription(sub['id'])
        counts = self.counts()
        p = self.reuse_preview(sub)
        self.assertTrue(p['can_create'], p['blockers'])
        result = self.create(p)
        self.assertFalse(result['created_subscription'])
        self.assertEqual(self.counts()['user_subscriptions'], counts['user_subscriptions'])
        self.assertEqual(self.repo.get_subscription(sub['id']), before)
        self.assertEqual(self.counts()['execution_jobs'], 0)
        rule = self.repo.get_auto_trigger_rule(result['rule_id'])
        route = rule['routes'][0]
        strategy = _route_effective_strategy(before['strategy_v2'], route, {'rule_action': rule['action']})
        self.assertEqual(strategy['staking_policy']['fixed_amount'], 1)
        self.assertEqual(strategy['settlement_policy']['settlement_rule_id'], 'pc28_netdisk_regular')
        self.assertEqual(len(strategy['play_filter']['selected_keys']), 4)
        self.assertEqual(route['subscription_risk_mode'], 'override')
        self.assertEqual(route['subscription_risk_control']['loss_limit'], 10)
        self.assertEqual(rule['daily_risk_control']['loss_limit'], 20)
        self.assertEqual(rule['cycle_policy']['max_starts_per_day'], 0)
        detail = rule_origin(self.repo, self.uid, rule['id'], store=self.store)['origin']
        self.assertEqual(detail['adoption_mode'], 'reuse_experiment_settings')
        self.assertEqual(detail['snapshot']['execution_subscription']['staking_policy']['fixed_amount'], 1)
        self.assertFalse(detail['execution_changed'])

    def test_two_rules_reuse_plan_with_independent_overrides(self):
        sub = self.existing_fixed()
        first = self.create(self.reuse_preview(sub), 'reuse-first')
        second = self.create(self.reuse_preview(sub, stake_amount=2, round_risk=dict(enabled=True, profit_target=5, loss_limit=6)), 'reuse-second')
        a = self.repo.get_auto_trigger_rule(first['rule_id'])['routes'][0]
        b = self.repo.get_auto_trigger_rule(second['rule_id'])['routes'][0]
        self.assertEqual(a['staking_policy']['fixed_amount'], 1)
        self.assertEqual(b['staking_policy']['fixed_amount'], 2)
        self.assertEqual(a['subscription_risk_control']['loss_limit'], 10)
        self.assertEqual(b['subscription_risk_control']['loss_limit'], 6)
        self.assertEqual(self.repo.get_subscription(sub['id'])['strategy_v2']['staking_policy']['fixed_amount'], 9)

    def test_reused_rule_dispatches_experiment_amount_and_enforces_its_daily_gate(self):
        sub = self.existing_fixed()
        p = self.reuse_preview(sub, cooldown_issues=0, day_risk=dict(enabled=True, profit_target=20,
            loss_limit=20, hit_rate_gate=dict(enabled=True, threshold=20, min_settled_count=2)))
        result = self.create(p)
        update_auto_trigger_rule_status(self.repo, rule_id=result['rule_id'], user_id=self.uid, status='active')
        now = datetime.now(timezone.utc)
        with patch('pc28touzhu.services.dispatch_service._utc_now', return_value=now):
            signal = self.repo.create_signal_record(source_id=sub['source_id'], lottery_type='pc28', issue_no='4000001',
                bet_type='combo', bet_value='小单', published_at=now.isoformat())
            clock = dict(latest_issue_no='4000000', latest_open_time=(now-timedelta(seconds=20)).isoformat(),
                         fetched_at=now.isoformat(), stale=False)
            performance = dict(latest_settled_issue='4000000', metrics={'combo': {'recent_20': {'hit_rate': 40, 'sample_count': 20}}})
            outcome = run_auto_trigger_cycle(self.repo, user_id=self.uid, rule_id=result['rule_id'],
                now=now, draw_clock=clock, fetcher=lambda _: performance)
            self.assertEqual(outcome['summary']['triggered_count'], 1, outcome)
            job = self.repo.list_execution_jobs(user_id=self.uid)[0]
            self.assertEqual(job['stake_plan']['amount'], 1)
            event = self.repo.get_progression_event(job['progression_event_id'])
            self.assertEqual(event['settlement_rule_id'], 'pc28_netdisk_regular')
            self.repo.report_job_result(str(job['id']), 'fixture', 1, 'delivered', 'fixture-message', now.isoformat(), {}, None)
            self.repo.settle_progression_event(subscription_id=sub['id'], user_id=self.uid,
                progression_event_id=event['id'], result_type='miss')
            signal = self.repo.create_signal_record(source_id=sub['source_id'], lottery_type='pc28', issue_no='4000002',
                bet_type='combo', bet_value='小双', published_at=now.isoformat())
            clock['latest_issue_no'] = '4000001'
            dispatched = dispatch_signal(self.repo, signal['id'], draw_clock=clock)
            self.assertEqual(dispatched['created_count'], 1, dispatched)
            job = dispatched['jobs'][0]
            self.repo.report_job_result(str(job['id']), 'fixture', 1, 'delivered', 'fixture-message-2', now.isoformat(), {}, None)
            event = self.repo.get_progression_event(job['progression_event_id'])
            settled = self.repo.settle_progression_event(subscription_id=sub['id'], user_id=self.uid,
                progression_event_id=event['id'], result_type='miss')
            self.assertTrue(settled['auto_trigger_daily_risk']['stopped'])
            self.assertEqual(settled['auto_trigger_daily_risk']['reason'], 'daily_hit_rate_low')
            signal = self.repo.create_signal_record(source_id=sub['source_id'], lottery_type='pc28', issue_no='4000003',
                bet_type='combo', bet_value='小双', published_at=now.isoformat())
            clock['latest_issue_no'] = '4000002'
            self.assertEqual(dispatch_signal(self.repo, signal['id'], draw_clock=clock)['created_count'], 0)
        self.assertEqual(self.repo.get_subscription(sub['id'])['strategy_v2'], sub['strategy_v2'])

    def test_editing_shared_defaults_does_not_change_overridden_execution(self):
        sub = self.existing_fixed()
        result = self.create(self.reuse_preview(sub))
        changed = copy.deepcopy(sub['strategy_v2'])
        changed['staking_policy']['fixed_amount'] = 50
        changed['risk_control']['loss_limit'] = 100
        self.repo.update_subscription_record(subscription_id=sub['id'], user_id=self.uid,
            source_id=sub['source_id'], strategy=changed, status=sub['status'], name=sub['name'])
        detail = rule_origin(self.repo, self.uid, result['rule_id'], store=self.store)['origin']
        self.assertFalse(detail['execution_changed'], detail['differences'])

    def test_amount_edit_changes_future_fixed_jobs_without_rewriting_pending_bets_or_risk(self):
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule
        sub = self.existing_fixed()
        created = self.create(self.reuse_preview(sub))
        rule = update_auto_trigger_rule_status(self.repo, rule_id=created['rule_id'], user_id=self.uid, status='active')['item']
        now = datetime.now(timezone.utc)
        with patch('pc28touzhu.services.dispatch_service._utc_now', return_value=now):
            self.repo.create_signal_record(source_id=sub['source_id'], lottery_type='pc28', issue_no='4000001',
                bet_type='combo', bet_value='小单', published_at=now.isoformat())
            clock = dict(latest_issue_no='4000000', latest_open_time=(now-timedelta(seconds=20)).isoformat(), fetched_at=now.isoformat(), stale=False)
            performance = dict(latest_settled_issue='4000000', metrics={'combo': {'recent_20': {'hit_rate': 40, 'sample_count': 20}}})
            outcome = run_auto_trigger_cycle(self.repo, user_id=self.uid, rule_id=rule['id'], now=now, draw_clock=clock, fetcher=lambda _: performance)
            self.assertEqual(outcome['summary']['triggered_count'], 1, outcome)
            old_job = self.repo.list_execution_jobs(user_id=self.uid)[0]
            self.assertEqual(old_job['stake_plan']['amount'], 1)
            routes = copy.deepcopy(rule['routes'])
            routes[0]['staking_policy']['fixed_amount'] = 5
            updated = update_auto_trigger_rule(self.repo, rule_id=rule['id'], user_id=self.uid, payload={'routes':routes})['item']
            self.assertEqual(updated['cycle_policy']['max_starts_per_day'], 0)
            self.assertEqual(updated['daily_risk_control'], rule['daily_risk_control'])
            self.assertEqual(updated['routes'][0]['subscription_risk_control'], rule['routes'][0]['subscription_risk_control'])
            self.assertEqual(self.repo.list_execution_jobs(user_id=self.uid)[0]['stake_plan']['amount'], 1)
            self.repo.report_job_result(str(old_job['id']), 'fixture', 1, 'delivered', 'old-amount', now.isoformat(), {}, None)
            settled = self.repo.settle_progression_event(subscription_id=sub['id'], user_id=self.uid,
                progression_event_id=old_job['progression_event_id'], result_type='miss')
            self.assertEqual(self.repo.get_progression_event(old_job['progression_event_id'])['net_delta'], -1)
            signal = self.repo.create_signal_record(source_id=sub['source_id'], lottery_type='pc28', issue_no='4000002',
                bet_type='combo', bet_value='小双', published_at=now.isoformat())
            clock['latest_issue_no'] = '4000001'
            dispatched = dispatch_signal(self.repo, signal['id'], draw_clock=clock)
            self.assertEqual(dispatched['created_count'], 1, dispatched)
            self.assertEqual(dispatched['jobs'][0]['stake_plan']['amount'], 5)
            self.assertEqual(self.repo.get_subscription(sub['id'])['strategy_v2'], sub['strategy_v2'])

    def test_unrepresentable_risk_is_blocked_in_experiment_modes(self):
        sub = self.existing_fixed()
        with self.store._connect(write=True) as c:
            risk = json.loads(c.execute('SELECT risk_policy_json FROM lab_batches WHERE id=?', (self.batch['id'],)).fetchone()[0])
            risk['round']['max_bets'] = 5
            c.execute('UPDATE lab_batches SET risk_policy_json=? WHERE id=?', (json.dumps(risk), self.batch['id']))
        p = self.reuse_preview(sub)
        self.assertFalse(p['can_create'])
        self.assertTrue(any(x['field'] == 'round.max_bets' for x in p['blockers']))

    def test_finite_non_roll_start_limit_cannot_claim_equivalence(self):
        sub = self.existing_fixed()
        p = self.reuse_preview(sub, max_starts_per_day=2)
        self.assertFalse(p['can_create'])
        self.assertTrue(any(x['field'] == 'max_starts_per_day' for x in p['blockers']))

    def test_existing_condition_only_mode_stays_explicit_and_reports_day_edits(self):
        sub = self.existing_fixed()
        p = self.reuse_preview(sub)
        draft = {**p['draft'], 'subscription_mode': 'existing', 'stake_amount': None, 'round_risk': None}
        draft['day_risk'] = copy.deepcopy(draft['day_risk'])
        draft['day_risk']['enabled'] = False
        p = self.preview(draft)
        self.assertTrue(p['can_create'], p['blockers'])
        self.assertEqual(p['mapped']['subscription']['staking_policy']['fixed_amount'], 9)
        self.assertTrue(any(x['field'] == 'day_risk' for x in p['differences']))
