"""Opening gates on single plays use actual availability and paid round starts."""
import copy
import json
import sqlite3
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments, build_features, normalize_batch_payload
from pc28touzhu.domain.rule_lab_templates import normalize_condition
from pc28touzhu.rule_lab_worker import RuleLabWorker
from tests import test_rule_lab_kill_group_worker as group_fixture
from tests.test_rule_lab_staking_roll import natural_risk
from tests.test_rule_lab_source import UTC, stamp


METRICS = ('big_small', 'odd_even', 'combo')
MODES = ('fixed', 'martingale', 'win_streak_roll')


def window(**changes):
    return dict(enabled=True, windows=[dict(start='11:58', end='12:01')],
                allow_pre_window_signal=True, **changes)


class AllPlayEntryTests(unittest.TestCase):
    setUp = group_fixture.KillGroupWorkerTests.setUp
    finish = group_fixture.KillGroupWorkerTests.finish
    trace = group_fixture.KillGroupWorkerTests.trace
    details = group_fixture.KillGroupWorkerTests.details
    draws = group_fixture.KillGroupWorkerTests.group_draws

    def batch(self, metric='big_small', mode='fixed', *, entry=None, risk=None,
              legacy=False, live=False, **changes):
        funds = dict(version=2, mode=mode, initial_capital=1000, max_stake=500)
        if not legacy:
            funds['entry'] = entry if entry is not None else {'enabled': False}
        funds.update(changes)
        raw = dict(name='全玩法时段', mode='live' if live else 'backtest', predictor_id=1,
                   metric=metric, stake_amount=10, staking_policy=funds,
                   risk_policy=risk or natural_risk())
        if not live:
            raw.update(start_date='2026-11-26', end_date=(datetime.fromisoformat(self.now.replace('Z', '+00:00'))+timedelta(hours=8)).date().isoformat())
        config = normalize_batch_payload(raw, now=self.now)
        definitions = [e for e in build_experiments(metric)
                       if e['condition']['type'] == 'always' and e['settlement_rule_id'] == 'pc28_high_regular'][:1]
        batch = self.store.create_batch(1, config, 'source', definitions, now=self.now)
        self.store.set_batch_state(1, batch['id'], 'running', now=self.now)
        return batch['id']

    def test_every_play_and_funding_mode_continues_an_open_round_outside_window(self):
        self.draws([[2, 6, 9]] * 5)
        risk = natural_risk()
        risk['round'].update(enabled=True, profit_target=0, loss_limit=0, max_bets=3)
        for metric in METRICS:
            for mode in MODES:
                with self.subTest(metric=metric, mode=mode):
                    bid = self.batch(metric, mode, entry=window(), risk=risk)
                    result = self.finish(bid, page_size=1)
                    self.assertEqual([r[0] for r in self.trace(bid)], ['1100', '1101', '1102'])
                    self.assertEqual(result['staking']['entry_runtime']['starts'], 1)
                    self.assertEqual(result['staking']['entry_block_counts']['outside_schedule_window'], 2)
                    self.assertNotIn('group', json.loads(self.details(bid)[0]['staking_context_json']))

    def test_all_day_still_rejects_late_fetch_and_legacy_path_remains_unchanged(self):
        self.draws([[2, 6, 9]] * 2)
        self.fixture.execute("UPDATE predictions SET external_fetched_at=? WHERE issue_no='1100'",
                             (stamp(self.opened-timedelta(seconds=20)),))
        for metric in METRICS:
            with self.subTest(metric=metric):
                bid = self.batch(metric)
                self.finish(bid)
                self.assertEqual([r[0] for r in self.trace(bid)], ['1101'])
                old = self.batch(metric, legacy=True)
                result = self.finish(old)
                self.assertEqual([r[0] for r in self.trace(old)], ['1100', '1101'])
                self.assertNotIn('entry', result['staking'])

    def test_quota_blocks_immediate_restart_after_success(self):
        self.draws([[2, 6, 9]] * 4)
        for metric in METRICS:
            bid = self.batch(metric, 'win_streak_roll', target_streak=1, on_target='new_cycle',
                entry=dict(window(max_starts_per_window=1), windows=[dict(start='11:00', end='13:00')]))
            result = self.finish(bid)
            self.assertEqual(len(self.trace(bid)), 1)
            self.assertEqual(result['staking']['entry_block_counts']['schedule_window_limit'], 3)

    def test_failed_reservation_does_not_consume_quota(self):
        self.draws([[2, 6, 9]] * 2)
        bid = self.batch('big_small', 'win_streak_roll', initial_capital=10,
            cycle_funding=dict(mode='equity_percent', percent=1), entry=window())
        result = self.finish(bid)
        self.assertEqual(self.trace(bid), [])
        self.assertEqual(result['staking']['entry_runtime'], {})

    def test_settlement_availability_prevents_backdating_the_next_bet(self):
        self.draws([[2, 6, 9]] * 2)
        available = stamp(self.opened+timedelta(seconds=150))
        self.fixture.execute("UPDATE lottery_draws SET created_at=? WHERE issue_no='1100'", (available,))
        bid = self.batch('combo', 'martingale')
        self.finish(bid)
        self.assertEqual(self.details(bid)[1]['decided_at'], available)

    def test_settlement_from_an_older_pending_period_still_limits_decision_time(self):
        self.draws([[2,6,9]] * 3)
        available=stamp(self.opened+timedelta(seconds=340))
        self.fixture.execute("UPDATE lottery_draws SET created_at=? WHERE issue_no='1100'",(available,))
        bid=self.batch('combo','martingale');self.finish(bid)
        self.assertEqual([r[0] for r in self.trace(bid)],['1100','1102'])
        self.assertEqual(self.details(bid)[1]['decided_at'],available)

    def test_midnight_restart_uses_decision_date(self):
        self.opened = datetime(2026, 11, 26, 15, 56, 40, tzinfo=UTC)
        self.now = stamp(self.opened+timedelta(hours=2))
        self.draws([[2, 6, 9]] * 3)
        bid = self.batch('odd_even', 'win_streak_roll', target_streak=10, day_transition='restart')
        result = self.finish(bid)
        self.assertEqual([r[2] for r in self.trace(bid)], [1, 1, 2])
        self.assertEqual(result['staking']['stop_counts']['calendar_reset'], 1)
        self.assertEqual(self.details(bid)[1]['decided_at'], '2026-11-26T15:58:10Z')

    def test_live_waits_for_future_window_without_consuming_the_signal(self):
        self.fixture.draw(1099, self.opened-timedelta(seconds=210))
        self.fixture.prediction(1099, self.opened-timedelta(seconds=210))
        self.fixture.prediction(1100, self.opened, status='pending')
        bid = self.batch(live=True, entry=dict(window(), windows=[dict(start='11:59', end='12:01')]))
        worker = RuleLabWorker(self.store, self.source)
        worker.tick(now=stamp(self.opened-timedelta(seconds=90)))
        self.assertEqual(self.store.get_pending_decisions(bid), [])
        self.assertIsNone(self.store.get_work_item(bid)['batch']['cursor'].get('last_decided_issue'))
        worker.tick(now=stamp(self.opened-timedelta(seconds=60)))
        pending = self.store.get_pending_decisions(bid)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]['decided_at'], stamp(self.opened-timedelta(seconds=60)))

    def test_version_one_and_foreign_selection_fields_are_rejected(self):
        for metric in METRICS:
            with self.subTest(metric=metric):
                for changes in (dict(version=1), dict(selection={'mode': 'follow'}), dict(play_type='kill_group')):
                    with self.assertRaises(ValueError):
                        self.batch(metric, **changes)

    def test_timing_invalid_history_cannot_supply_a_condition_streak(self):
        history = [dict(issue_no='1099', open_at='2026-11-26T03:56:30Z',
            draw_available_at='2026-11-26T03:56:40Z',triplet=[2,6,9],
            prediction_created_at='2026-11-26T03:54:30Z',
            prediction_external_fetched_at='2026-11-26T03:56:00Z',
            prediction_settled_at='2026-11-26T03:56:45Z',
            prediction_values=dict(big_small='大',odd_even='单',combo='大单'))]
        for metric in METRICS:
            self.assertEqual(build_features(metric,history,decision_at='2026-11-26T03:58:00Z')['hit_streak'],1)
            self.assertEqual(build_features(metric,history,decision_at='2026-11-26T03:58:00Z',include_timing=True)['hit_streak'],0)
            bid = self.batch(metric);work=self.store.get_work_item(bid)
            work['experiments'][0]['condition']=normalize_condition(metric,dict(type='hit_streak',operator='gte',threshold=1))
            worker=RuleLabWorker(self.store,self.source)
            pred=dict(created_at='2026-11-26T03:58:00Z',big_small='大',odd_even='单',combo='大单')
            with patch.object(worker,'_history',return_value=history):
                decisions=worker._timed_decisions(work,pred,issue='1100',target_open_at='2026-11-26T04:00:00Z')[0]
            self.assertEqual(decisions,[])

    def test_store_rejects_changed_direction_clock_and_missing_event_without_reserving(self):
        self.draws([[2,6,9]])
        bid=self.batch('combo');prediction=self.source.get_predictions(1,['1100'],observed_at=self.now)['items'][0]
        with self.store._connect(write=True) as c:self.store._cache(c,[],[prediction])
        work=self.store.get_work_item(bid);worker=RuleLabWorker(self.store,self.source)
        worker._cache={};worker._features={};worker._archives={}
        decision=worker._timed_decisions(work,prediction,issue='1100',target_open_at=stamp(self.opened))[0][0]
        before=self.store.list_experiments(1,bid)
        for key,value in [('bet_value','小双'),('decided_at','2026-11-26T03:57:00Z'),('entry_event',None)]:
            bad=copy.deepcopy(decision);bad[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):
                self.store.commit_step(bid,work['batch']['revision'],now=self.now,cursor=work['batch']['cursor'],decisions=[bad])
            self.assertEqual(self.store.list_experiments(1,bid),before)
            self.assertEqual(self.store.get_pending_decisions(bid),[])

    def test_frozen_comparison_inputs_remain_comparable_across_round_states(self):
        from pc28touzhu.services.rule_lab_service import RuleLabService
        self.draws([[2,6,9],[1,3,9],[2,6,9],[1,4,7]])
        bid=self.batch('combo','win_streak_roll',entry=window())
        self.store.set_batch_state(1,bid,'paused',now=self.now)
        exp=self.store.list_experiments(1,bid)[0];service=RuleLabService(self.store,self.source)
        raw=dict(source=dict(kind='experiment',batch_id=bid,experiment_id=exp['id']),
            start_date='2026-11-26',end_date='2026-11-26',initial_capital=1000,max_stake=500,policy_version=2,
            candidates=[dict(label='三关',strategy={'mode':'win_streak_roll'}),dict(label='倍投',strategy={'mode':'martingale'})])
        preview=service.preview_staking_study(1,raw,now=self.now)
        study=service.create_staking_study(1,dict(raw,name='同输入开轮比较',request_id='all-play-evidence',
            preview_revision=preview['preview_revision'],enqueue=True),now=self.now)['study']
        for _ in range(30):
            RuleLabWorker(self.store,self.source).tick(now=self.now)
            if self.store.get_study(1,study['id'])['status']=='completed':break
        final=self.store.get_study(1,study['id'])
        self.assertEqual(final['status'],'completed')
        self.assertTrue(final['comparable'],final['comparison_reason'])


if __name__ == '__main__':
    unittest.main()
