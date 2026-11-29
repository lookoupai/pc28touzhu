"""Real temporary sources and ledger exercise grouped event replay."""
import copy
import json
import sqlite3
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from tests.test_rule_lab_kill_group_domain import NETDISK, HIGH
from tests.test_rule_lab_source import UTC, stamp
from tests.test_rule_lab_staking_roll import natural_risk
from tests import test_rule_lab_staking_worker as funded_fixture


class KillGroupWorkerTests(unittest.TestCase):
    finish = funded_fixture.FundedWorkerTests.finish
    trace = funded_fixture.FundedWorkerTests.trace

    def setUp(self):
        funded_fixture.FundedWorkerTests.setUp(self)
        self.fixture.execute('ALTER TABLE predictions ADD COLUMN external_fetched_at TEXT')
        with sqlite3.connect(self.store.db_path) as c:
            c.executescript('''CREATE TABLE test_group_trace(experiment_id INTEGER,issue_no TEXT,bet_value TEXT,
                stake_cents INTEGER,decided_at TEXT,staking_context_json TEXT);
                CREATE TRIGGER test_group_deleted BEFORE DELETE ON lab_decisions WHEN OLD.status='pending'
                BEGIN INSERT INTO test_group_trace VALUES(OLD.experiment_id,OLD.issue_no,OLD.bet_value,
                    OLD.stake_cents,OLD.decided_at,OLD.staking_context_json);END;''')

    def batch(self, mode='fixed', *, base=10, risk=None, live=False, rule=NETDISK, condition='always', date_range=('2026-11-26','2026-11-26'), **changes):
        policy = dict(version=2, mode=mode, initial_capital=1000, max_stake=500)
        policy.update(changes)
        raw = dict(name='杀组回放', mode='live' if live else 'backtest', predictor_id=1, metric='kill_group',
                   stake_amount=base, risk_policy=risk or natural_risk(), staking_policy=policy)
        if not live:
            raw.update(start_date=date_range[0], end_date=date_range[1])
        config = normalize_batch_payload(raw, now=self.now)
        definitions = [e for e in build_experiments('kill_group', settlement_rule_ids=[rule]) if e['settlement_rule_id'] == rule and e['condition']['type'] == condition][:1]
        batch = self.store.create_batch(1, config, 'source', definitions, now=self.now)
        self.store.set_batch_state(1, batch['id'], 'running', now=self.now)
        return batch['id']

    def group_draws(self, draws, *, offset=0, combos=None):
        for index, balls in enumerate(draws):
            at = self.opened+timedelta(seconds=210*(index+offset))
            self.fixture.draw(1100+index+offset, at, balls)
            self.fixture.prediction(1100+index+offset, at, combo=combos[index] if combos else '大单')

    def details(self, bid):
        with sqlite3.connect(self.store.db_path) as c:
            c.row_factory = sqlite3.Row
            return [dict(row) for row in c.execute('''SELECT * FROM test_group_trace WHERE experiment_id IN
                (SELECT id FROM lab_experiments WHERE batch_id=?) ORDER BY issue_no''', (bid,))]

    def test_fixed_group_cost_and_direction_are_frozen_as_three_legs(self):
        self.group_draws([[2, 6, 9], [1, 4, 7]])
        bid = self.batch()
        result = self.finish(bid, page_size=1)
        self.assertEqual([r[1] for r in self.trace(bid)], [3000, 3000])
        self.assertEqual(result['stake_total'], 60)
        self.assertEqual(result['net_profit'], -16.8)
        self.assertEqual(result['settled_count'], 2)
        self.assertEqual(result['staking']['balance_cents'], 98320)
        context = json.loads(self.details(bid)[0]['staking_context_json'])
        self.assertEqual(context['group']['selected_combos'], ['大单', '大双', '小单'])
        self.assertEqual([leg['stake_amount'] for leg in context['group']['legs']], [10, 10, 10])
        self.assertEqual(result['staking']['last_group_settlement']['issue_no'], '1101')

    def test_partial_refund_loses_money_and_advances_only_one_step(self):
        self.group_draws([[1, 3, 9], [2, 6, 9]])
        bid = self.batch('martingale', rule=HIGH)
        result = self.finish(bid)
        self.assertEqual([r[1] for r in self.trace(bid)], [3000, 6000])
        self.assertEqual(result['net_profit'], 46.6)
        self.assertEqual(result['staking']['step_counts'][:2], [1, 1])
        self.assertEqual(result['staking']['step'], 1)

    def test_roll_traces_match_the_three_gate_reference(self):
        self.group_draws([[2, 6, 9]]*3)
        bid = self.batch('win_streak_roll')
        result = self.finish(bid)
        self.assertEqual([r[1] for r in self.trace(bid)], [900, 1200, 1500])
        self.assertEqual(result['staking']['roll_success'], 1)
        self.assertEqual(result['net_profit'], 15.84)

    def test_fixed_and_filter_selection_preserve_the_source_evidence(self):
        self.group_draws([[2, 6, 9], [2, 6, 9]], combos=['大单', '小双'])
        fixed = self.batch(selection={'mode': 'fixed', 'value': '大单'})
        filtered = self.batch(selection={'mode': 'filter', 'value': '大单'})
        self.assertEqual(self.finish(fixed)['net_profit'], -60)
        self.assertEqual(self.finish(filtered)['net_profit'], -30)
        self.assertEqual([row['bet_value'] for row in self.details(fixed)], ['大单', '大单'])
        self.assertEqual([row['issue_no'] for row in self.details(filtered)], ['1101'])

    def test_fetch_after_cutoff_is_rejected_without_changing_legacy_source_hash(self):
        self.group_draws([[2, 6, 9], [2, 6, 9]])
        before = self.source.get_predictions(1, ['1100'], observed_at=self.now)['items'][0]['input_hash']
        self.fixture.execute("UPDATE predictions SET external_fetched_at=? WHERE issue_no='1100'",
                             (stamp(self.opened-timedelta(seconds=20)),))
        after = self.source.get_predictions(1, ['1100'], observed_at=self.now)['items'][0]
        self.assertEqual(after['input_hash'], before)
        self.assertEqual(after.get('external_fetched_at'), stamp(self.opened-timedelta(seconds=20)))
        bid = self.batch()
        self.finish(bid)
        self.assertEqual([row[0] for row in self.trace(bid)], ['1101'])

    def test_window_daily_quota_and_continuing_rounds(self):
        self.group_draws([[2, 6, 9]]*5)
        entry = dict(enabled=True, windows=[dict(start='11:58', end='12:01')],
                     allow_pre_window_signal=True, max_starts_per_window=1, max_starts_per_day=1)
        bid = self.batch('win_streak_roll', entry=entry, on_target='new_cycle')
        result = self.finish(bid)
        self.assertEqual([row[0] for row in self.trace(bid)], ['1100', '1101', '1102'])
        self.assertEqual(result['staking']['entry_runtime']['starts'], 1)
        self.assertEqual(result['staking']['roll_success'], 1)
        self.assertTrue(result['staking']['entry_block_counts']['outside_schedule_window'])

    def test_within_one_window_new_cycle_still_obeys_quota(self):
        self.group_draws([[2, 6, 9]]*4)
        bid = self.batch('win_streak_roll', target_streak=1, on_target='new_cycle',
            entry=dict(enabled=True, windows=[dict(start='11:00', end='13:00')],
                       allow_pre_window_signal=True, max_starts_per_window=1, max_starts_per_day=0))
        result = self.finish(bid)
        self.assertEqual(len(self.trace(bid)), 1)
        self.assertEqual(result['staking']['entry_block_counts']['schedule_window_limit'], 3)

    def test_midnight_window_uses_signal_publication_and_candidate_day(self):
        self.opened = datetime(2026, 11, 25, 16, 1, tzinfo=UTC)
        self.now = stamp(self.opened+timedelta(hours=2))
        self.group_draws([[2, 6, 9]])
        entry = dict(enabled=True, windows=[dict(start='00:00', end='00:59')], allow_pre_window_signal=True)
        bid = self.batch(entry=entry)
        result = self.finish(bid)
        self.assertEqual(self.details(bid)[0]['decided_at'], '2026-11-25T16:00:00Z')
        self.assertEqual(result['staking']['entry_runtime']['day'], '2026-11-26')
        blocked = self.batch(entry=dict(entry, allow_pre_window_signal=False))
        self.assertEqual(self.finish(blocked)['settled_count'], 0)

    def test_delayed_previous_settlement_cannot_be_used_before_its_availability(self):
        self.group_draws([[2, 6, 9]]*2)
        available = self.opened+timedelta(seconds=150)
        self.fixture.execute("UPDATE lottery_draws SET created_at=? WHERE issue_no='1100'", (stamp(available),))
        bid = self.batch('martingale')
        self.finish(bid)
        self.assertEqual(self.details(bid)[1]['decided_at'], stamp(available))

    def test_calendar_restart_waits_for_actual_decision_day_not_future_draw_day(self):
        self.opened = datetime(2026, 11, 26, 15, 56, 40, tzinfo=UTC)
        self.now = stamp(self.opened+timedelta(hours=2))
        self.group_draws([[2, 6, 9]]*3)
        bid = self.batch('win_streak_roll', target_streak=10, day_transition='restart',
                         date_range=('2026-11-26','2026-11-27'))
        result = self.finish(bid)
        self.assertEqual([r[2] for r in self.trace(bid)], [1, 1, 2])
        self.assertEqual(result['staking']['stop_counts']['calendar_reset'], 1)
        self.assertEqual(self.details(bid)[1]['decided_at'], '2026-11-26T15:58:10Z')

    def test_comparison_evidence_does_not_depend_on_whether_a_funding_round_is_active(self):
        self.group_draws([[2, 6, 9]])
        bid = self.batch(entry=dict(enabled=True, windows=[dict(start='11:58',end='12:01')],allow_pre_window_signal=True))
        self.finish(bid)
        self.group_draws([[2, 6, 9]], offset=1)
        work = self.store.get_work_item(bid)
        starting = copy.deepcopy(work)
        starting['experiments'][0]['risk_runtime']['active_round'] = None
        worker = RuleLabWorker(self.store, self.source)
        worker._features = {}; worker._cache = {}; worker._archives = {}
        prediction = self.source.get_predictions(1,['1101'],observed_at=self.now)['items'][0]
        args = dict(issue='1101',target_open_at=stamp(self.opened+timedelta(seconds=210)))
        active_decisions, active_evidence, _ = worker._group_decisions(work,prediction,**args)
        opening_decisions, opening_evidence, _ = worker._group_decisions(starting,prediction,**args)
        self.assertTrue(active_decisions[0]['entry_event']['allowed'])
        self.assertFalse(opening_decisions[0]['entry_event']['allowed'])
        self.assertEqual(active_evidence,opening_evidence)

    def live_setup(self):
        self.fixture.draw(1099, self.opened-timedelta(seconds=210))
        self.fixture.prediction(1099, self.opened-timedelta(seconds=210))
        self.fixture.prediction(1100, self.opened, status='pending')
        bid = self.batch('martingale', live=True, rule=HIGH)
        RuleLabWorker(self.store, self.source).tick(now=stamp(self.opened-timedelta(seconds=60)))
        return bid

    def test_live_pending_survives_pause_and_releases_atomically_once(self):
        bid = self.live_setup()
        pending = self.store.get_pending_decisions(bid)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]['stake_cents'], 3000)
        before = self.store.list_experiments(1, bid)[0]
        self.store.set_batch_state(1, bid, 'paused', now=self.now)
        self.fixture.draw(1100, self.opened, [1, 3, 9])
        with patch.object(self.store, '_daily', side_effect=RuntimeError('group rollback')):
            with self.assertRaises(RuntimeError):
                RuleLabWorker(self.store, self.source).tick(now=self.now)
        self.assertEqual(self.store.list_experiments(1, bid)[0], before)
        self.assertEqual(self.store.get_pending_decisions(bid), pending)
        RuleLabWorker(self.store, self.source).tick(now=self.now)
        result = self.store.list_experiments(1, bid)[0]
        self.assertEqual(result['staking']['balance_cents'], 98000)
        self.assertEqual(result['staking']['step'], 2)
        self.assertEqual(len(self.store.get_pending_decisions(bid)), 0)
        RuleLabWorker(self.store, self.source).tick(now=self.now)
        self.assertEqual(result, self.store.list_experiments(1, bid)[0])


if __name__ == '__main__':
    unittest.main()
