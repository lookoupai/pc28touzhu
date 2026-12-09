"""Read-only source audit: every write is to PromotionFixture temporary databases."""
import copy
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from tests.test_rule_lab_auto_trigger import PromotionFixture, NOW
from pc28touzhu.domain.rule_lab import build_experiments_from_conditions, normalize_batch_payload
from pc28touzhu.domain.rule_lab_risk import empty_risk_runtime, empty_risk_day, admit_risk, settle_risk
from pc28touzhu.domain.rule_lab_group import settle_group
from pc28touzhu.domain.rule_lab_staking import initial_staking_runtime, plan_stake
from pc28touzhu.services.platform_service import create_subscription, resolve_pending_pc28_progressions_from_draws
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle, update_auto_trigger_rule_status
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.pc28_auto_settlement_service import _resolve_pending_win_streak_cycles
from pc28touzhu.api.app import PlatformApiApplication, build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value
import json


class PromotionRuntimeFixture(PromotionFixture):
    def setUp(self):
        super().setUp()
        self.now = datetime(2026, 12, 2, 3, tzinfo=timezone.utc)
        self.latest = 4000000
        for target, callback in (
            ('pc28touzhu.services.dispatch_service._utc_now', lambda: self.now),
            ('pc28touzhu.services.dispatch_service._shanghai_today', lambda: self.day),
            ('pc28touzhu.executor.db_repository._utc_now_iso', lambda: self.now.isoformat()),
        ):
            p = patch(target, side_effect=callback)
            p.start()
            self.addCleanup(p.stop)

    @property
    def day(self):
        return self.now.astimezone(timezone(timedelta(hours=8))).strftime('%Y-%m-%d')

    def promote(self, metric='combo', mode='win_streak_roll', reuse=False, risk=None,
                selection=None, settlement='pc28_fullpay_netdisk_regular', amount=10, condition=None, **funding):
        funds = dict(version=2, mode=mode, initial_capital=1000, max_stake=500)
        if mode == 'win_streak_roll':
            funds.update(target_streak=3, roll_mode='chain')
        if metric == 'kill_group':
            funds['selection'] = selection or {'mode': 'follow'}
        funds.update(funding)
        self.metric = metric
        self.value = {'combo':'大单', 'big_small':'大', 'odd_even':'单', 'kill_group':'小双'}[metric]
        raw = dict(name='玩法审计', mode='backtest', predictor_id=15, metric=metric,
                   stake_amount=amount, start_date='2026-11-01', end_date='2026-11-30',
                   risk_policy=risk or dict(version=1, mode='round'), staking_policy=funds)
        self.config = normalize_batch_payload(raw, now=NOW)
        definitions = build_experiments_from_conditions(metric,
            [condition or {'type':'miss_streak', 'operator':'gte', 'threshold':2}], settlement_rule_ids=[settlement])
        batch = self.store.create_batch(self.uid, self.config, '预测来源15', definitions, now=NOW)
        self.exp = self.store.list_experiments(self.uid, batch['id'])[0]
        self.snapshot = definitions[0]['settlement_snapshot']
        origin = dict(kind='experiment', batch_id=batch['id'], experiment_id=self.exp['id'])
        if reuse:
            staking = dict(mode=mode, fixed_amount=77, base_stake=77)
            if mode == 'win_streak_roll':
                staking.update(structure='single_play', play_type=metric, base_amount=77)
            existing = create_subscription(self.repo, dict(user_id=self.uid, source_id=self.signal_source['id'],
                name='可复用方案', strategy_v2=dict(play_filter=dict(mode='all'), staking_policy=staking)))['item']
            p = self.ready(origin=origin, subscription_mode='reuse', subscription_id=existing['id'], subscription_name='')
        else:
            p = self.ready(origin=origin)
        self.assertTrue(p['can_create'], p['blockers'])
        self.preview_result = p
        created = self.create(p)
        self.sid, self.rid = created['subscription_id'], created['rule_id']
        self.assertEqual(self.counts()['execution_jobs'], 0)
        self.rule = update_auto_trigger_rule_status(self.repo, rule_id=self.rid, user_id=self.uid, status='active')['item']
        self.route_id = self.rule['routes'][0]['id']
        return created

    def clock(self):
        return dict(latest_issue_no=str(self.latest), latest_open_time=(self.now-timedelta(seconds=20)).isoformat(),
                    fetched_at=self.now.isoformat(), stale=False)

    def signal(self, value=None):
        return self.repo.create_signal_record(source_id=self.signal_source['id'], lottery_type='pc28',
            issue_no=str(self.latest+1), bet_type=self.metric, bet_value=value or self.value, published_at=self.now.isoformat())

    def evaluate(self, matches=True):
        performance = dict(latest_settled_issue=str(self.latest), metrics={self.metric:{'streaks':{'current_miss_streak':2 if matches else 0}}})
        performance['metrics'][self.metric]['streaks']['current_hit_streak'] = 2 if matches else 0
        return run_auto_trigger_cycle(self.repo, user_id=self.uid, rule_id=self.rid, now=self.now,
                                     draw_clock=self.clock(), fetcher=lambda _:copy.deepcopy(performance))

    def start(self, value=None):
        self.signal(value)
        result = self.evaluate()
        self.assertEqual(result['summary']['triggered_count'], 1, result)
        return self.repo.list_execution_jobs(user_id=self.uid)[0]

    def advance(self, count=1):
        self.latest += count
        self.now += timedelta(seconds=count*210)

    def settle(self, triplet=(5,8,2)):
        for job in self.repo.list_execution_jobs(user_id=self.uid):
            if job['status'] == 'pending':
                self.repo.report_job_result(str(job['id']), 'offline-audit', 1, 'delivered', 'local-only', self.now.isoformat(), {}, None)
        result = resolve_pending_pc28_progressions_from_draws(self.repo, user_id=self.uid,
            draw_items=[dict(issue_no=str(self.latest+1), draw_context=dict(triplet=list(triplet)))])
        return result, _resolve_pending_win_streak_cycles(self.repo)

    def session(self):
        return self.repo.get_auto_trigger_cycle_session(rule_id=self.rid, subscription_id=self.sid, user_id=self.uid)

