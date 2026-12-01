"""A closed day settles available bets without closing an unfinished round."""
import json
import sqlite3
import unittest
from unittest.mock import patch

from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_store import RuleLabError
from tests import test_rule_lab_continuous_worker as continuous


class TailSettlementTests(unittest.TestCase):
    setUp = continuous.ContinuousWorkerTests.setUp
    make_baseline = continuous.ContinuousWorkerTests.make_baseline
    enable = continuous.ContinuousWorkerTests.enable
    clock = continuous.ContinuousWorkerTests.clock
    summary = continuous.ContinuousWorkerTests.summary
    tick_until = continuous.ContinuousWorkerTests.tick_until
    capture = continuous.ContinuousWorkerTests.capture
    append = continuous.ContinuousWorkerTests.append
    finish_append = continuous.ContinuousWorkerTests.finish_append
    economic_state = staticmethod(continuous.ContinuousWorkerTests.economic_state)

    def on_time(self):
        self.fixture.execute("UPDATE lottery_draws SET created_at='2026-11-30 15:59:40' WHERE issue_no='1103'")

    def test_closed_day_settles_last_bet_and_keeps_active_round(self):
        self.on_time()
        store, bid = self.make_baseline('closed-day')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'closed-day-append')
        self.finish_append(store, bid, '1103')
        self.assertEqual(store.get_pending_decisions(bid), [])
        state = self.economic_state(store)
        self.assertIn('1103', {row['issue_no'] for row in state['settled_trace']})
        self.assertTrue(any(e['risk_runtime_json']['active_round'] for e in state['experiments']))
        self.assertEqual(store.get_work_batch(bid)['cursor']['last_issue_no'], '1103')
        self.assertFalse(any(row['issue_no']=='1104' for row in state['settled_trace']))
        for _ in range(3):
            RuleLabWorker(store, self.source).tick(now=self.clock())
        self.assertEqual(self.economic_state(store), state)

    def test_on_time_tail_split_and_unsplit_have_identical_economic_state(self):
        self.on_time()
        full, full_id = self.make_baseline('full-tail')
        split, split_id = self.make_baseline('split-tail')
        for store, bid in ((full, full_id), (split, split_id)):
            self.enable(store, bid); self.capture(store, bid)
        self.append(full, full_id, '2026-12-01', 'full-tail-append')
        self.finish_append(full, full_id, '1106')
        self.append(split, split_id, '2026-11-30', 'split-tail-first')
        self.finish_append(split, split_id, '1103')
        self.assertEqual(split.get_pending_decisions(split_id), [])
        self.append(split, split_id, '2026-12-01', 'split-tail-second')
        self.finish_append(split, split_id, '1106')
        self.assertEqual(self.economic_state(split), self.economic_state(full))

    def test_earlier_next_decision_limits_tail_even_before_midnight(self):
        self.on_time()
        # The next draw is just after midnight, but its decision precedes the
        # previous result. Closing at midnight alone would leak that result.
        self.fixture.execute("UPDATE lottery_draws SET open_time='2026-12-01 00:00:10',created_at='2026-11-30 16:00:20' WHERE issue_no='1104'")
        store, bid = self.make_baseline('early-next')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'early-next-append')
        self.finish_append(store, bid, '1103')
        self.assertIn('1103', {row['issue_no'] for row in store.get_pending_decisions(bid)})

    def test_missing_next_issue_proof_keeps_pending_and_repair_is_noop(self):
        self.on_time()
        store, bid = self.make_baseline('no-proof')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'no-proof-append')
        store.prepare_due_appends(now=self.clock())
        # Frozen archive damage cannot be replaced with current wallclock or a
        # guessed 210-second cadence when deciding whether the tail is safe.
        with store._connect(write=True) as c:
            c.execute("DELETE FROM lab_input_versions WHERE kind='draw' AND issue_key=1104")
        self.finish_append(store, bid, '1103')
        self.assertTrue(store.get_pending_decisions(bid))
        preview = store.continuation_preview(1, 'batch', bid, now=self.clock())
        self.assertFalse(store.prepare_tail_settlement(1, 'batch', bid,
            expected_revision=preview['expected_revision'], now=self.clock())['created'])

    def test_tail_budget_yield_does_not_complete_early(self):
        self.on_time()
        store, bid = self.make_baseline('tail-yield')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'tail-yield-append')
        yielded = []
        class YieldTailWorker(RuleLabWorker):
            def _settle_pending(worker, batch_id, *, available_at=None):
                if available_at=='2026-11-30T16:00:00Z' and not yielded:
                    yielded.append(True); worker._deadline=0
                return super()._settle_pending(batch_id, available_at=available_at)
        for _ in range(15):
            YieldTailWorker(store, self.source).tick(now=self.clock())
            if yielded:break
        self.assertTrue(yielded)
        self.assertEqual(store.get_batch(1,bid)['status'],'running')
        self.assertTrue(store.get_pending_decisions(bid))
        self.finish_append(store,bid,'1103')
        self.assertEqual(store.get_pending_decisions(bid),[])

    def test_pause_during_tail_prevents_settlement_and_completion(self):
        self.on_time()
        store, bid = self.make_baseline('tail-pause')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'tail-pause-append')
        paused = []
        test = self
        class PauseTailWorker(RuleLabWorker):
            def _settle_pending(worker, batch_id, *, available_at=None):
                if available_at=='2026-11-30T16:00:00Z' and not paused:
                    worker.store.set_batch_state(1,batch_id,'paused',now=worker._now)
                    paused.append(test.economic_state(worker.store))
                return super()._settle_pending(batch_id,available_at=available_at)
        for _ in range(15):
            PauseTailWorker(store,self.source).tick(now=self.clock())
            if paused:break
        self.assertTrue(paused)
        self.assertEqual(self.economic_state(store),paused[0])
        self.assertEqual(store.get_batch(1,bid)['status'],'paused')
        store.set_batch_state(1,bid,'running',now=self.clock())
        self.finish_append(store,bid,'1103')
        self.assertEqual(store.get_pending_decisions(bid),[])

    def test_multiple_pages_of_due_tail_are_drained_before_completed(self):
        # Legacy per-issue mode can have >200 pending bets. All become visible
        # at the tail, after its last decision, and must drain across pages.
        self.fixture.execute("UPDATE lottery_draws SET created_at='2026-11-30 15:59:40' WHERE CAST(issue_no AS INTEGER) BETWEEN 1101 AND 1103")
        store,bid=self.make_baseline('tail-pages',round_mode=False,stress_versions=100)
        self.enable(store,bid);self.capture(store,bid)
        self.append(store,bid,'2026-11-30','tail-pages-append')
        self.finish_append(store,bid,'1103')
        self.assertEqual(store.get_pending_decisions(bid),[])
        rows=[r for r in self.economic_state(store)['settled_trace'] if int(r['issue_no'])>=1101]
        self.assertEqual(len(rows),300)

    def test_completed_old_tail_repair_is_a_resumable_zero_decision_segment(self):
        self.on_time()
        store, bid = self.make_baseline('old-tail')
        self.enable(store, bid); self.capture(store, bid)
        self.append(store, bid, '2026-11-30', 'old-tail-append')
        with patch.object(RuleLabWorker, '_settle_continuation_tail', return_value=True, create=True):
            self.finish_append(store, bid, '1103')
        pending = store.get_pending_decisions(bid)
        self.assertTrue(pending)
        before = self.economic_state(store)
        preview = store.continuation_preview(1, 'batch', bid, now=self.clock())
        with self.assertRaises(RuleLabError) as stale:
            store.prepare_tail_settlement(1, 'batch', bid, expected_revision='stale', now=self.clock())
        self.assertEqual(stale.exception.code,'stale_revision')
        repaired = store.prepare_tail_settlement(1, 'batch', bid,
            expected_revision=preview['expected_revision'], now=self.clock())
        self.assertTrue(repaired['created'])
        self.finish_append(store, bid, '1103')
        self.assertEqual(store.get_pending_decisions(bid), [])
        after = self.economic_state(store)
        for old, new in zip(before['experiments'], after['experiments']):
            self.assertEqual(new['stats_json']['trigger_count'], old['stats_json']['trigger_count'])
        segments = store.list_segments(1, 'batch', bid)['segments']
        self.assertEqual(segments[0]['kind'], 'settlement')
        self.assertEqual(segments[0]['summary']['batches'][0]['processed_issues'], 0)
        self.assertEqual(segments[0]['summary']['pending_count'], 0)
        with sqlite3.connect(store.db_path) as c:
            from pc28touzhu.services.rule_lab_series import _unpack
            latest = _unpack(c.execute('SELECT payload FROM lab_checkpoints ORDER BY id DESC LIMIT 1').fetchone()[0])
        self.assertEqual(latest['pending'], [])
        self.assertTrue(any(json.loads(e['risk_runtime_json'])['active_round'] for e in latest['experiments']))
        preview = store.continuation_preview(1, 'batch', bid, now=self.clock())
        again = store.prepare_tail_settlement(1, 'batch', bid,
            expected_revision=preview['expected_revision'], now=self.clock())
        self.assertFalse(again['created'])
        self.assertEqual(self.economic_state(store), after)
        self.append(store, bid, '2026-12-01', 'repair-next-day')
        self.finish_append(store, bid, '1106')
        full, full_id = self.make_baseline('repair-reference')
        self.enable(full, full_id); self.capture(full, full_id)
        self.append(full, full_id, '2026-12-01', 'repair-reference-append')
        self.finish_append(full, full_id, '1106')
        self.assertEqual(self.economic_state(store), self.economic_state(full))


class FundedTailSettlementTests(unittest.TestCase):
    from tests import test_rule_lab_staking_continuation as funded
    setUp=continuous.ContinuousWorkerTests.setUp
    enable=continuous.ContinuousWorkerTests.enable
    clock=continuous.ContinuousWorkerTests.clock
    summary=continuous.ContinuousWorkerTests.summary
    tick_until=continuous.ContinuousWorkerTests.tick_until
    capture=continuous.ContinuousWorkerTests.capture
    append=continuous.ContinuousWorkerTests.append
    finish_append=continuous.ContinuousWorkerTests.finish_append
    baseline=funded.FundedContinuationTests.baseline
    state=funded.FundedContinuationTests.state

    def test_funded_and_timed_entry_rounds_release_tail_stake_before_next_day(self):
        from tests.test_rule_lab_staking_worker import funding
        self.fixture.execute("UPDATE lottery_draws SET created_at='2026-11-30 15:59:40' WHERE issue_no='1103'")
        for timed in (False,True):
            with self.subTest(timed=timed):
                policy=funding(capital=1000)
                if timed:policy.update(version=2,entry={'enabled':False})
                full,fid=self.baseline('funds-full-'+str(timed),funding_policy=policy)
                split,sid=self.baseline('funds-split-'+str(timed),funding_policy=policy)
                for store,bid in ((full,fid),(split,sid)):
                    self.enable(store,bid);self.capture(store,bid)
                self.append(full,fid,'2026-12-01','funds-full');self.finish_append(full,fid,'1106')
                self.append(split,sid,'2026-11-30','funds-first');self.finish_append(split,sid,'1103')
                self.assertEqual(split.get_pending_decisions(sid),[])
                self.assertEqual(self.state(split)['experiments'][0]['funds']['reserved_cents'],0)
                self.append(split,sid,'2026-12-01','funds-second');self.finish_append(split,sid,'1106')
                self.assertEqual(self.state(split),self.state(full))


if __name__ == '__main__':
    unittest.main()
