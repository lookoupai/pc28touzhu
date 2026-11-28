"""Independent replay checks for user-visible finite-funds behavior."""
from __future__ import annotations

import copy
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
import threading
from concurrent.futures import ThreadPoolExecutor

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabError, RuleLabStore
from tests.test_rule_lab_risk import policy as risk_policy
from tests.test_rule_lab_source import SourceFixture, UTC, stamp
from tests import test_rule_lab_api as api_fixture


class StakingReplayIndependentQaTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = SourceFixture(self.root / 'source.db')
        self.source = RuleLabSource(self.fixture.path)
        # First tested draw is 00:01 Beijing time; all warm-up rows precede the
        # requested calendar day and cannot become simulated funded bets.
        self.opened = datetime(2026, 11, 25, 16, 1, tzinfo=UTC)
        self.now = stamp(self.opened + timedelta(hours=1))
        for offset in range(-100, 0):
            opened = self.opened + timedelta(seconds=210 * offset)
            self.fixture.draw(1100 + offset, opened)
            self.fixture.prediction(1100 + offset, opened)
        self.store = RuleLabStore(self.root / 'lab' / 'lab.db')
        self.store.initialize()
        with sqlite3.connect(self.store.db_path) as conn:
            conn.executescript('''
                CREATE TABLE qa_funding_trace (
                    experiment_id INTEGER, issue_no TEXT, issue_key INTEGER,
                    bet_value TEXT, stake_cents INTEGER);
                CREATE TRIGGER qa_funding_settlement BEFORE DELETE ON lab_decisions
                WHEN OLD.status='pending' BEGIN
                    INSERT INTO qa_funding_trace VALUES (
                        OLD.experiment_id, OLD.issue_no, OLD.issue_key,
                        OLD.bet_value, OLD.stake_cents);
                END;
            ''')

    def draws(self, results):
        for index, result in enumerate(results):
            opened = self.opened + timedelta(seconds=210 * index)
            balls = (3, 6, 8) if result == 'win' else (1, 2, 3)
            self.fixture.draw(1100 + index, opened, balls)
            self.fixture.prediction(1100 + index, opened)

    def make(self, name, *, capital=None, strategy='fixed', risk=None):
        risk = copy.deepcopy(risk or risk_policy())
        payload = dict(name=name, mode='backtest', predictor_id=1, metric='big_small',
                       stake_amount=10, start_date='2026-11-26', end_date='2026-11-26',
                       risk_policy=risk)
        if capital is not None:
            payload['staking_policy'] = dict(version=1, mode=strategy, initial_capital=capital,
                                              max_stake=1000)
            if strategy == 'martingale':
                payload['staking_policy'].update(multiplier=2, max_steps=5,
                                                  refund_action='hold', cap_action='stop_round')
        config = normalize_batch_payload(payload, now=self.now)
        batch = self.store.create_batch(1, config, name, build_experiments('big_small')[:1], now=self.now)
        self.store.set_batch_state(1, batch['id'], 'running', now=self.now)
        return batch['id']

    def finish(self, ids, *, worker_class=RuleLabWorker):
        for _ in range(40):
            worker_class(self.store, self.source).tick(now=self.now)
            if all(self.store.get_batch(1, bid)['status'] == 'completed' for bid in ids):
                return
        self.fail('Replay did not complete: ' + repr([self.store.get_batch(1, bid) for bid in ids]))

    def snapshot(self, bid):
        with sqlite3.connect(self.store.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute('SELECT * FROM lab_experiments WHERE batch_id=?', (bid,)).fetchone()
            return dict(id=row['id'], stats=json.loads(row['stats_json']),
                        risk=json.loads(row['risk_runtime_json']),
                        funds=json.loads(row['staking_runtime_json']))

    def trace(self, eid):
        with sqlite3.connect(self.store.db_path) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute(
                'SELECT issue_no,bet_value,stake_cents FROM qa_funding_trace '
                'WHERE experiment_id=? ORDER BY issue_key', (eid,))]

    def test_funded_fixed_keeps_every_legacy_risk_restart_when_capital_is_sufficient(self):
        self.draws(['win', 'win', 'loss', 'win', 'win', 'loss'])
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1, loss_limit=1, max_bets=1)
        risk['day']['enabled'] = False
        original = self.make('旧均注', risk=risk)
        funded = self.make('有本金均注', capital=1000, risk=risk)
        self.finish([original, funded])
        old, new = self.snapshot(original), self.snapshot(funded)
        self.assertEqual(new['stats'], old['stats'])
        self.assertEqual(self.trace(new['id']), self.trace(old['id']))
        self.assertEqual(new['stats']['settled_count'], 6)
        self.assertEqual(new['funds']['balance_cents'], 100000 + old['stats']['net_cents'])
        self.assertEqual(new['funds']['reserved_cents'], 0)

    def test_25_capital_stops_before_20_bet_but_finishes_common_input_window(self):
        self.draws(['loss', 'win', 'win', 'win', 'win'])
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1000, loss_limit=1000, max_bets=100)
        risk['day']['enabled'] = False
        bid = self.make('资金不足', capital=25, strategy='martingale', risk=risk)
        self.finish([bid])
        result = self.snapshot(bid)
        self.assertEqual(result['stats']['settled_count'], 1)
        self.assertEqual(result['stats']['net_cents'], -1000)
        self.assertEqual(result['stats']['stake_cents'], 1000)
        self.assertEqual(result['funds']['balance_cents'], 1500)
        self.assertEqual(result['funds']['state'], 'exhausted')
        self.assertEqual(result['funds']['stop_reason'], 'insufficient_next_stake')
        self.assertEqual(result['funds']['insufficient_next_count'], 1)
        self.assertEqual(result['funds']['reserved_cents'], 0)
        self.assertEqual(self.store.get_work_item(bid)['batch']['cursor']['last_issue_no'], '1104')
        self.assertEqual(self.store.get_pending_decisions(bid), [])

    def test_yield_before_settlement_never_changes_dynamic_stakes(self):
        self.draws(['loss', 'loss', 'win', 'loss', 'win', 'win'])
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1000, loss_limit=1000, max_bets=100)
        risk['day']['enabled'] = False
        reference = self.make('不间断', capital=1000, strategy='martingale', risk=risk)
        self.finish([reference])
        actual = self.make('结算前断点', capital=1000, strategy='martingale', risk=risk)
        interruptions = set()

        class YieldingWorker(RuleLabWorker):
            def _settle_pending(inner, batch_id, *, available_at=None):
                if (batch_id == actual and available_at and available_at not in interruptions
                        and inner.store.get_pending_decisions(batch_id)):
                    interruptions.add(available_at)
                    inner._deadline = 0
                return super()._settle_pending(batch_id, available_at=available_at)

        self.finish([actual], worker_class=YieldingWorker)
        expected, restarted = self.snapshot(reference), self.snapshot(actual)
        self.assertTrue(interruptions)
        self.assertEqual(restarted['stats'], expected['stats'])
        self.assertEqual(restarted['funds'], expected['funds'])
        self.assertEqual(self.trace(restarted['id']), self.trace(expected['id']))
        self.assertEqual([row['stake_cents'] for row in self.trace(restarted['id'])],
                         [1000, 2000, 4000, 1000, 2000, 1000])

    def test_two_odds_keep_independent_steps_when_high_rule_refunds(self):
        for index, balls in enumerate(((1, 2, 3), (4, 4, 6), (3, 6, 8))):
            opened = self.opened + timedelta(seconds=210 * index)
            self.fixture.draw(1100 + index, opened, balls)
            self.fixture.prediction(1100 + index, opened)
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1000, loss_limit=1000, max_bets=100)
        risk['day']['enabled'] = False
        policy = dict(version=1, mode='martingale', initial_capital=100,
                      max_stake=1000, multiplier=2, max_steps=5,
                      refund_action='hold', cap_action='stop_round')
        config = normalize_batch_payload(dict(
            name='独立赔率资金链', mode='backtest', predictor_id=1, metric='big_small',
            stake_amount=10, start_date='2026-11-26', end_date='2026-11-26',
            risk_policy=risk, staking_policy=policy), now=self.now)
        batch = self.store.create_batch(1, config, 'fixture', build_experiments('big_small')[:2],
                                        now=self.now)
        self.store.set_batch_state(1, batch['id'], 'running', now=self.now)
        self.finish([batch['id']])
        results = {row['settlement_rule_id']: row
                   for row in self.store.list_experiments(1, batch['id'])}
        netdisk, high = results['pc28_netdisk_regular'], results['pc28_high_regular']
        self.assertEqual([r['stake_cents'] for r in self.trace(netdisk['id'])], [1000, 2000, 1000])
        self.assertEqual([r['stake_cents'] for r in self.trace(high['id'])], [1000, 2000, 2000])
        self.assertEqual(netdisk['staking']['balance_cents'], 11994)
        self.assertEqual(high['staking']['balance_cents'], 12692)
        self.assertEqual(high['refund_count'], 1)

    def test_funded_risk_edit_cannot_disable_the_required_round_accounting(self):
        risk = risk_policy()
        cfg = normalize_batch_payload(dict(
            name='资金草稿', mode='live', predictor_id=1, metric='big_small', stake_amount=10,
            risk_policy=risk,
            staking_policy=dict(mode='martingale', initial_capital=100)), now=self.now)
        batch = self.store.create_batch(1, cfg, 'fixture', build_experiments('big_small')[:1],
                                        now=self.now)
        before = self.snapshot(batch['id'])
        with self.assertRaises((ValueError, RuleLabError)):
            self.store.set_risk_policy(1, batch['id'], {'version': 1, 'mode': 'legacy'}, now=self.now)
        self.assertEqual(self.store.get_batch(1, batch['id'])['risk_policy']['mode'], 'round')
        self.assertEqual(self.snapshot(batch['id']), before)

    def test_concurrent_settlement_claims_return_reserved_money_only_once(self):
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1000, loss_limit=1000, max_bets=100)
        risk['day']['enabled'] = False
        bid = self.make('并发结算', capital=100, strategy='martingale', risk=risk)
        work = self.store.get_work_item(bid)
        eid = work['experiments'][0]['id']
        decision = dict(experiment_id=eid, issue_no='1100', bet_value='大', stake_cents=1000,
                        decided_at=stamp(self.opened - timedelta(seconds=40)),
                        decision_mode='backtest', feature_issue_no='1099',
                        condition_value=True, condition_matched=True, risk_date='2026-11-26')
        self.store.commit_step(bid, work['batch']['revision'], cursor={'last_issue_no': '1100'},
                               now=self.now, decisions=[decision])
        work = self.store.get_work_item(bid)
        self.assertEqual(self.snapshot(bid)['funds']['reserved_cents'], 1000)
        outcome = dict(experiment_id=eid, issue_no='1100', status='settled',
                       settled_at=stamp(self.opened), result_type='miss', net_cents=-1000,
                       direction_hit=False, refund_reason='', skip_reason='')
        barrier = threading.Barrier(2)

        def settle_once(_):
            barrier.wait(timeout=5)
            store = RuleLabStore(self.store.db_path)
            return store.commit_step(bid, work['batch']['revision'], cursor=work['batch']['cursor'],
                                     now=self.now, outcomes=[outcome])

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(settle_once, range(2)))
        self.assertEqual(sum(result['committed'] for result in results), 1)
        result = self.snapshot(bid)
        self.assertEqual((result['stats']['settled_count'], result['stats']['net_cents']), (1, -1000))
        self.assertEqual((result['funds']['balance_cents'], result['funds']['reserved_cents'],
                          result['funds']['step']), (9000, 0, 2))
        self.assertEqual(self.store.get_pending_decisions(bid), [])

    def test_daily_stop_retains_the_actual_stopping_issue_after_later_draws(self):
        self.draws(['loss', 'win', 'win', 'win'])
        risk = risk_policy(cooldown_issues=0)
        risk['round'].update(profit_target=1000, loss_limit=1000, max_bets=100)
        risk['day'].update(enabled=True, profit_target=0, loss_limit=5)
        bid = self.make('当日止损期号', capital=100, strategy='martingale', risk=risk)
        self.finish([bid])
        funds = self.snapshot(bid)['funds']
        self.assertEqual(funds['state'], 'day_stopped')
        self.assertEqual(funds['stop_reason'], 'day_loss_limit')
        self.assertEqual(funds['stop_issue'], '1100')
        self.assertEqual(funds['balance_cents'], 9000)


class StakingCreationIndependentQaTests(unittest.TestCase):
    setUp = api_fixture.RuleLabApiTests.setUp

    def prepared(self, *, request_id):
        risk = risk_policy()
        batch = self.service.create_batch(1, dict(
            name='对照原实验', mode='backtest', predictor_id=7, metric='big_small',
            stake_amount=10, start_date='2026-11-25', end_date='2026-11-26', risk_policy=risk),
            now=api_fixture.NOW)['batch']
        experiment = self.store.list_experiments(1, batch['id'])[0]
        source = dict(kind='experiment', batch_id=batch['id'], experiment_id=experiment['id'])
        raw = dict(source=source, start_date='2026-11-25', end_date='2026-11-26',
                   initial_capital=100, max_stake=1000,
                   candidates=[dict(label='两倍五层', strategy=dict(mode='martingale', multiplier=2,
                                                                    max_steps=5))])
        preview = self.service.preview_staking_study(1, raw, now=api_fixture.NOW)
        return dict(raw, name='有限资金对照', request_id=request_id,
                    preview_revision=preview['preview_revision'], enqueue=False)

    def persisted(self):
        with self.store._connect() as conn:
            names = [row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'lab_%' ORDER BY name")]
            return {name: [tuple(row) for row in conn.execute('SELECT * FROM ' + name + ' ORDER BY rowid')]
                    for name in names}

    def test_failure_after_child_creation_rolls_back_every_record_and_identifier(self):
        payload = self.prepared(request_id='qa-staking-failure-after-children')
        before = self.persisted()
        with self.store._connect(write=True) as conn:
            conn.execute("""CREATE TRIGGER reject_staking_study BEFORE INSERT ON lab_studies
                WHEN NEW.kind='staking' BEGIN SELECT RAISE(ABORT,'qa reject final study'); END""")
        with self.assertRaises((RuleLabError, sqlite3.DatabaseError)):
            self.service.create_staking_study(1, payload, now=api_fixture.NOW)
        self.assertEqual(self.persisted(), before)
        with self.store._connect(write=True) as conn:
            conn.execute('DROP TRIGGER reject_staking_study')
        response = self.service.create_staking_study(1, payload, now=api_fixture.NOW)
        self.assertTrue(response['created'])
        self.assertEqual(len(response['study']['children']), 2)

    def test_concurrent_same_request_creates_one_group_with_two_funded_accounts(self):
        payload = self.prepared(request_id='qa-staking-concurrent-create')
        with self.store._connect() as conn:
            count_before = conn.execute('SELECT count(*) FROM lab_experiments').fetchone()[0]
        barrier = threading.Barrier(2)

        def submit(_):
            barrier.wait(timeout=5)
            return self.service.create_staking_study(1, payload, now=api_fixture.NOW)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(submit, range(2)))
        self.assertEqual(sorted(row['created'] for row in results), [False, True])
        self.assertEqual(results[0]['study']['id'], results[1]['study']['id'])
        with self.store._connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM lab_experiments').fetchone()[0], count_before + 2)
            self.assertEqual(conn.execute('SELECT count(*) FROM lab_studies').fetchone()[0], 1)
            self.assertEqual(conn.execute('SELECT count(*) FROM lab_command_receipts WHERE request_id=?',
                                          (payload['request_id'],)).fetchone()[0], 1)


if __name__ == '__main__':
    unittest.main()
