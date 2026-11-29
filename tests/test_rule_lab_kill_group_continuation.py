"""Kill-group decisions and window state persist across month segments."""
import unittest

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests import test_rule_lab_staking_continuation as fixture
from tests.test_rule_lab_staking_roll import natural_risk


class KillGroupContinuationTests(unittest.TestCase):
    enable = fixture.FundedContinuationTests.enable
    clock = fixture.FundedContinuationTests.clock
    summary = fixture.FundedContinuationTests.summary
    tick_until = fixture.FundedContinuationTests.tick_until
    capture = fixture.FundedContinuationTests.capture
    append = fixture.FundedContinuationTests.append
    finish_append = fixture.FundedContinuationTests.finish_append
    state = fixture.FundedContinuationTests.state

    def setUp(self):
        fixture.FundedContinuationTests.setUp(self)
        self.fixture.execute('ALTER TABLE predictions ADD COLUMN external_fetched_at TEXT')
        self.fixture.execute('UPDATE predictions SET external_fetched_at=created_at')
        # A fetched timestamp after insertion is preserved in both the warm
        # seed and subsequent immutable archive pages.
        self.fixture.execute("UPDATE predictions SET external_fetched_at='2026-11-28 15:59:30' WHERE issue_no='1100'")
        self.fixture.execute("UPDATE predictions SET prediction_combo='小双' WHERE issue_no='1102'")

    def baseline(self, name):
        store = RuleLabStore(self.root/name/'lab.db')
        store.initialize()
        funding = dict(version=2, mode='win_streak_roll', initial_capital=1000, max_stake=500,
            target_streak=20, roll_mode='chain', day_transition='restart',
            cycle_funding={'mode': 'equity_percent', 'percent': 3},
            entry=dict(enabled=True, windows=[dict(start='00:00', end='24:00')],
                       allow_pre_window_signal=True, max_starts_per_window=4, max_starts_per_day=4))
        config = normalize_batch_payload(dict(name=name, mode='backtest', predictor_id=1, metric='kill_group',
            stake_amount=10, start_date='2026-11-29', end_date='2026-11-29',
            risk_policy=natural_risk(), staking_policy=funding), now=self.clock())
        batch = store.create_batch(1, config, 'source', build_experiments('kill_group')[:1], now=self.clock())
        store.set_batch_state(1, batch['id'], 'running', now=self.clock())
        for _ in range(20):
            RuleLabWorker(store, self.source).tick(now=self.clock())
            if store.get_batch(1, batch['id'])['status'] == 'completed':
                break
        self.assertEqual(store.get_batch(1, batch['id'])['status'], 'completed')
        return store, batch['id']

    def test_split_preserves_three_legs_pending_and_window_state(self):
        full, fid = self.baseline('kill-full')
        split, sid = self.baseline('kill-split')
        for store, bid in ((full, fid), (split, sid)):
            self.enable(store, bid)
            self.capture(store, bid)
        archive = split.archive_source(sid)
        first = archive.get_predictions(1, ['1100'], observed_at=self.clock())['items'][0]
        self.assertEqual(first.get('external_fetched_at'), '2026-11-28T15:59:30Z')
        self.append(full, fid, '2026-12-01', 'kill-full-append')
        self.finish_append(full, fid, '1106')
        self.append(split, sid, '2026-11-30', 'kill-first-append')
        self.finish_append(split, sid, '1103')
        pending = split.get_pending_decisions(sid)
        self.assertTrue(pending)
        self.assertEqual(len(pending[0]['staking_context']['group']['legs']), 3)
        self.assertGreater(pending[0]['stake_cents'], 0)
        frozen = self.state(split)
        for _ in range(2):
            RuleLabWorker(split, self.source).tick(now=self.clock())
        self.assertEqual(self.state(split), frozen)
        self.append(split, sid, '2026-12-01', 'kill-next-append')
        self.finish_append(split, sid, '1106')
        self.assertEqual(self.state(split), self.state(full))


if __name__ == '__main__':
    unittest.main()
