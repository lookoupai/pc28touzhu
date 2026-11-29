"""Timed single-play accounts stay identical when month segments split pending bets."""
import unittest

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests import test_rule_lab_kill_group_continuation as fixture
from tests.test_rule_lab_staking_roll import natural_risk


class AllPlayEntryContinuationTests(unittest.TestCase):
    enable = fixture.KillGroupContinuationTests.enable
    clock = fixture.KillGroupContinuationTests.clock
    summary = fixture.KillGroupContinuationTests.summary
    tick_until = fixture.KillGroupContinuationTests.tick_until
    capture = fixture.KillGroupContinuationTests.capture
    append = fixture.KillGroupContinuationTests.append
    finish_append = fixture.KillGroupContinuationTests.finish_append
    state = fixture.KillGroupContinuationTests.state

    def setUp(self):
        fixture.KillGroupContinuationTests.setUp(self)
        self.fixture.execute("UPDATE predictions SET prediction_big_small='小',prediction_odd_even='双',prediction_combo='小双' WHERE issue_no='1102'")

    def baseline(self, name, metric):
        store=RuleLabStore(self.root/name/'lab.db');store.initialize()
        policy=dict(version=2,mode='win_streak_roll',initial_capital=1000,max_stake=500,
            target_streak=20,roll_mode='chain',day_transition='restart',cycle_funding={'mode':'equity_percent','percent':1},
            entry=dict(enabled=True,windows=[dict(start='00:00',end='24:00')],allow_pre_window_signal=True,
                       max_starts_per_window=4,max_starts_per_day=4))
        config=normalize_batch_payload(dict(name=name,mode='backtest',predictor_id=1,metric=metric,stake_amount=9,
            start_date='2026-11-29',end_date='2026-11-29',risk_policy=natural_risk(),staking_policy=policy),now=self.clock())
        batch=store.create_batch(1,config,'source',build_experiments(metric)[:1],now=self.clock())
        store.set_batch_state(1,batch['id'],'running',now=self.clock())
        for _ in range(20):
            RuleLabWorker(store,self.source).tick(now=self.clock())
            if store.get_batch(1,batch['id'])['status']=='completed':break
        self.assertEqual(store.get_batch(1,batch['id'])['status'],'completed')
        return store,batch['id']

    def test_split_and_full_replay_preserve_times_quotas_funds_and_pending(self):
        for metric in ('big_small','odd_even','combo'):
            with self.subTest(metric=metric):
                full,fid=self.baseline(metric+'-full',metric)
                split,sid=self.baseline(metric+'-split',metric)
                for store,bid in ((full,fid),(split,sid)):
                    self.enable(store,bid);self.capture(store,bid)
                prediction=split.archive_source(sid).get_predictions(1,['1100'],observed_at=self.clock())['items'][0]
                self.assertEqual(prediction['external_fetched_at'],'2026-11-28T15:59:30Z')
                self.append(full,fid,'2026-12-01',metric+'-full-append');self.finish_append(full,fid,'1106')
                self.append(split,sid,'2026-11-30',metric+'-first-append');self.finish_append(split,sid,'1103')
                pending=split.get_pending_decisions(sid);self.assertTrue(pending)
                self.assertIn('entry_event',pending[0]['staking_context'])
                self.assertNotIn('group',pending[0]['staking_context'])
                before=self.state(split)
                for _ in range(2):RuleLabWorker(split,self.source).tick(now=self.clock())
                self.assertEqual(before,self.state(split))
                self.append(split,sid,'2026-12-01',metric+'-next-append');self.finish_append(split,sid,'1106')
                self.assertEqual(self.state(split),self.state(full))


if __name__=='__main__':unittest.main()
