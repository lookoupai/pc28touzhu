"""有限资金在归档分段、跨月pending和每tick重启后保持相同经济路径。"""
from __future__ import annotations

import json
import sqlite3
import unittest

from tests import test_rule_lab_continuous_worker as continuous
from tests.test_rule_lab_staking_worker import funding,generous_risk
from tests.test_rule_lab_source import stamp
from pc28touzhu.domain.rule_lab import build_experiments,normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_series import _unpack


class FundedContinuationTests(unittest.TestCase):
    setUp=continuous.ContinuousWorkerTests.setUp
    enable=continuous.ContinuousWorkerTests.enable
    clock=continuous.ContinuousWorkerTests.clock
    summary=continuous.ContinuousWorkerTests.summary
    tick_until=continuous.ContinuousWorkerTests.tick_until
    capture=continuous.ContinuousWorkerTests.capture
    append=continuous.ContinuousWorkerTests.append
    finish_append=continuous.ContinuousWorkerTests.finish_append

    def baseline(self,name,*,capital=1000,funding_policy=None):
        store=RuleLabStore(self.root/name/'lab.db');store.initialize()
        config=normalize_batch_payload(dict(name=name,mode='backtest',predictor_id=1,metric='big_small',stake_amount=10,
            start_date='2026-11-29',end_date='2026-11-29',risk_policy=generous_risk(),staking_policy=funding_policy or funding(capital=capital)),now=self.clock())
        b=store.create_batch(1,config,'source',build_experiments('big_small')[:1],now=self.clock())
        store.set_batch_state(1,b['id'],'running',now=self.clock())
        for _ in range(20):
            RuleLabWorker(store,self.source).tick(now=self.clock())
            if store.get_batch(1,b['id'])['status']=='completed':break
        self.assertEqual(store.get_batch(1,b['id'])['status'],'completed')
        return store,b['id']

    def state(self,store):
        with store._connect() as c:
            return dict(experiments=[dict(stats=json.loads(r['stats_json']),risk=json.loads(r['risk_runtime_json']),
                funds=json.loads(r['staking_runtime_json']),decided=r['last_decided_issue'],settled=r['last_settled_issue']) for r in c.execute('SELECT * FROM lab_experiments ORDER BY id')],
                pending=[tuple(r) for r in c.execute('SELECT experiment_id,issue_no,stake_cents,staking_context_json FROM lab_decisions ORDER BY issue_key')],
                days=[tuple(r) for r in c.execute('SELECT * FROM lab_daily ORDER BY experiment_id,stat_date')])

    def test_split_at_month_end_keeps_pending_stake_and_funds_identical(self):
        full,fid=self.baseline('full');split,sid=self.baseline('split')
        for store,bid in ((full,fid),(split,sid)):self.enable(store,bid);self.capture(store,bid)
        self.append(full,fid,'2026-12-01','funded-full-append');self.finish_append(full,fid,'1106')
        self.append(split,sid,'2026-11-30','funded-first-append');self.finish_append(split,sid,'1103')
        pending=split.get_pending_decisions(sid);self.assertEqual(pending[0]['issue_no'],'1103')
        self.assertEqual(pending[0]['stake_cents'],2000)
        before=self.state(split)
        for _ in range(2):RuleLabWorker(split,self.source).tick(now=self.clock())
        self.assertEqual(before,self.state(split))
        with split._connect() as c:
            saved=_unpack(c.execute('SELECT payload FROM lab_checkpoints ORDER BY segment_id DESC LIMIT 1').fetchone()[0])
        self.assertEqual(json.loads(saved['experiments'][0]['staking_runtime_json'])['reserved_cents'],2000)
        self.assertTrue(json.loads(saved['pending'][0]['staking_context_json'])['runtime_before'])
        self.append(split,sid,'2026-12-01','funded-second-append');self.finish_append(split,sid,'1106')
        self.assertEqual(self.state(split),self.state(full))

    def test_roll_pending_second_gate_survives_month_boundary_and_restart(self):
        from tests.test_rule_lab_staking_roll import rollover
        # Make the first continuation draw profitable: issue1103 then freezes
        # with the same active rollover round across November/December.
        self.fixture.execute("UPDATE predictions SET prediction_big_small='小' WHERE issue_no='1102'")
        funds=rollover(initial_capital=1000,target_streak=10)
        full,fid=self.baseline('roll-full',funding_policy=funds)
        split,sid=self.baseline('roll-split',funding_policy=funds)
        for store,bid in ((full,fid),(split,sid)):self.enable(store,bid);self.capture(store,bid)
        self.append(full,fid,'2026-12-01','roll-full-append');self.finish_append(full,fid,'1106')
        self.append(split,sid,'2026-11-30','roll-first-append');self.finish_append(split,sid,'1103')
        pending=split.get_pending_decisions(sid);self.assertEqual(pending[0]['issue_no'],'1103')
        prior=split.list_experiments(1,sid)[0]['staking']
        self.assertEqual(prior['win_streak'],3)
        self.assertGreater(prior['reserved_cents'],0)
        before=self.state(split)
        for _ in range(2):RuleLabWorker(split,self.source).tick(now=self.clock())
        self.assertEqual(self.state(split),before)
        self.append(split,sid,'2026-12-01','roll-second-append');self.finish_append(split,sid,'1106')
        self.assertEqual(self.state(split),self.state(full))

    def test_terminal_funding_does_not_reset_when_appending(self):
        self.fixture.execute("UPDATE predictions SET prediction_big_small='小' WHERE issue_no='1100'")
        store,bid=self.baseline('terminal',capital=15)
        self.enable(store,bid);self.capture(store,bid)
        self.append(store,bid,'2026-11-30','funded-exhaust-append');self.finish_append(store,bid,'1103')
        first=store.list_experiments(1,bid)[0]['staking']
        self.assertEqual((first['balance_cents'],first['state']),(500,'exhausted'))
        self.append(store,bid,'2026-12-01','funded-still-exhausted');self.finish_append(store,bid,'1106')
        self.assertEqual(first,store.list_experiments(1,bid)[0]['staking'])

    def test_archive_replay_initializes_new_account_without_reusing_balance(self):
        store,bid=self.baseline('original');self.enable(store,bid);self.capture(store,bid)
        # 当前results-only采集只种入末100期；显式补存真实源的完整暖机页才有资格完整重测。
        from pc28touzhu.services.rule_lab_archive import _save_page
        with store._connect(write=True) as c:
            stream=dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
            draws=self.source.history_draws(before_issue='1100',limit=100,observed_at=self.clock())['items']
            predictions=self.source.get_predictions(1,[d['issue_no'] for d in draws],observed_at=self.clock())['items']
            _save_page(c,stream,draws,predictions,[dict(issue_no=d['issue_no'],**{'class':'present'}) for d in draws],self.clock())
        eid=store.list_experiments(1,bid)[0]['id']
        cfg=normalize_batch_payload(dict(name='完整资金重测',mode='backtest',predictor_id=1,metric='big_small',stake_amount=10,
            start_date='2026-11-29',end_date='2026-11-29',risk_policy=generous_risk(),staking_policy=funding(capital=1000)),now=self.clock())
        child=store.create_archive_replay(1,bid,eid,cfg,now=self.clock())
        view=store.list_experiments(1,child['id'])[0]
        self.assertEqual(child['staking_policy'],funding(capital=1000))
        self.assertEqual((view['staking']['balance_cents'],view['settled_count']),(100000,0))
        self.assertNotEqual(view['staking']['balance_cents'],store.list_experiments(1,bid)[0]['staking']['balance_cents'])


if __name__=='__main__':unittest.main()
