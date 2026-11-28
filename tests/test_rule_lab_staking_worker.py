"""资金计算通过真实来源、worker和临时SQLite，不创建实际投注。"""
from __future__ import annotations

import copy
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments,normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests.test_rule_lab_source import SourceFixture,UTC,stamp
from tests.test_rule_lab_risk import policy


def funding(mode='martingale',capital=100,**changes):
    value=dict(version=1,mode=mode,initial_capital=capital,max_stake=1000)
    if mode=='martingale':value.update(multiplier=2,max_steps=5,refund_action='hold',cap_action='stop_round')
    value.update(changes);return value


def generous_risk():
    value=policy();value['round'].update(profit_target=100000,loss_limit=100000,max_bets=100)
    value['day']['enabled']=False;return value


class FundedWorkerTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.fixture=SourceFixture(Path(self.tmp.name)/'source.db');self.source=RuleLabSource(self.fixture.path)
        self.store=RuleLabStore(Path(self.tmp.name)/'lab.db');self.store.initialize()
        self.opened=datetime(2026,11,26,4,tzinfo=UTC);self.now=stamp(self.opened+timedelta(hours=2))
        with sqlite3.connect(self.store.db_path) as c:
            c.executescript('''CREATE TABLE test_funded_trace(experiment_id INTEGER,issue_no TEXT,stake_cents INTEGER,round_no INTEGER);
                CREATE TRIGGER test_funded_deleted BEFORE DELETE ON lab_decisions WHEN OLD.status='pending'
                BEGIN INSERT INTO test_funded_trace VALUES(OLD.experiment_id,OLD.issue_no,OLD.stake_cents,OLD.round_no);END;''')

    def batch(self,*,funded=None,risk=None,mode='backtest',base=10,start=True):
        raw=dict(name='资金',mode=mode,predictor_id=1,metric='big_small',stake_amount=base,risk_policy=risk or generous_risk())
        if funded is not None:raw['staking_policy']=funded
        if mode=='backtest':raw.update(start_date='2026-11-26',end_date='2026-11-26')
        cfg=normalize_batch_payload(raw,now=self.now)
        batch=self.store.create_batch(1,cfg,'source',build_experiments('big_small')[:1],now=self.now)
        if start:self.store.set_batch_state(1,batch['id'],'running',now=self.now)
        return batch['id']

    def draws(self,outcomes):
        for i,win in enumerate(outcomes):
            at=self.opened+timedelta(seconds=210*i)
            self.fixture.draw(1100+i,at,(3,6,8) if win else (1,2,3));self.fixture.prediction(1100+i,at)

    def finish(self,bid,*,page_size=200):
        for _ in range(40):
            RuleLabWorker(self.store,self.source,page_size=page_size).tick(now=self.now)
            if self.store.get_batch(1,bid)['status']=='completed':break
        self.assertEqual(self.store.get_batch(1,bid)['status'],'completed')
        return self.store.list_experiments(1,bid)[0]

    def trace(self,bid):
        with sqlite3.connect(self.store.db_path) as c:
            return c.execute('SELECT issue_no,stake_cents,round_no FROM test_funded_trace WHERE experiment_id IN (SELECT id FROM lab_experiments WHERE batch_id=?) ORDER BY issue_no',(bid,)).fetchall()

    def test_real_worker_uses_ten_twenty_forty_and_freezes_actual_stakes(self):
        self.draws([False,False,True]);bid=self.batch(funded=funding());e=self.finish(bid,page_size=1)
        self.assertEqual([r[1] for r in self.trace(bid)],[1000,2000,4000])
        self.assertEqual((e['net_profit'],e['stake_total'],e['staking']['balance_cents']),(9.92,70,10992))
        self.assertEqual(e['staking']['step_counts'][:3],[1,1,1])
        before=copy.deepcopy(e);RuleLabWorker(self.store,self.source).tick(now=self.now)
        self.assertEqual(before,self.store.list_experiments(1,bid)[0])

    def test_exhaustion_stops_only_bets_and_keeps_full_input_progress(self):
        self.draws([False,True,True,True,True]);bid=self.batch(funded=funding(capital=25));e=self.finish(bid)
        self.assertEqual(len(self.trace(bid)),1);self.assertEqual(e['staking']['balance_cents'],1500)
        self.assertEqual((e['staking']['state'],e['staking']['stop_reason']),('exhausted','insufficient_next_stake'))
        self.assertEqual(self.store.get_batch(1,bid)['processed_issues'],5)
        self.assertEqual(e['staking']['insufficient_next_count'],1)

    def test_funded_fixed_matches_old_round_path_even_with_zero_cooldown(self):
        self.draws([True,False,True,True,False]);risk=generous_risk();risk['round'].update(profit_target=1,loss_limit=1)
        a=self.batch(risk=risk);b=self.batch(funded=funding('fixed',1000),risk=risk)
        ea=self.finish(a);eb=self.finish(b)
        self.assertEqual(self.trace(a),self.trace(b))
        for key in ('net_profit','stake_total','settled_count','risk_state'):self.assertEqual(ea[key],eb[key],key)

    def test_cap_stops_round_then_requires_newer_evidence(self):
        self.draws([False,False,False,False]);bid=self.batch(funded=funding(max_steps=2));e=self.finish(bid)
        self.assertEqual(self.trace(bid),[('1100',1000,1),('1101',2000,1),('1103',1000,2)])
        self.assertEqual(e['staking']['cap_hits'],1)
        self.assertEqual(e['risk_state']['completed_rounds'],1)

    def test_daily_stop_is_visible_and_keeps_full_last_loss(self):
        self.draws([False,True,True]);risk=generous_risk();risk['day'].update(enabled=True,loss_limit=5,profit_target=0)
        bid=self.batch(funded=funding(),risk=risk);e=self.finish(bid)
        self.assertEqual(e['net_profit'],-10);self.assertEqual(e['staking']['state'],'day_stopped')
        self.assertEqual(e['staking']['stop_reason'],'day_loss_limit')
        self.assertEqual(e['staking']['stopped_day'],'2026-11-26')

    def test_strategy_study_queue_finishes_common_input_even_after_exhaustion(self):
        from pc28touzhu.services.rule_lab_service import RuleLabService
        self.draws([False,True,True,True,True])
        bid=self.batch(start=False);eid=self.store.list_experiments(1,bid)[0]['id']
        service=RuleLabService(self.store,self.source)
        raw=dict(source=dict(kind='experiment',batch_id=bid,experiment_id=eid),start_date='2026-11-26',end_date='2026-11-26',
            initial_capital=25,max_stake=1000,candidates=[dict(label='有限倍投',strategy=dict(mode='martingale'))])
        pv=service.preview_staking_study(1,raw,now=self.now)
        result=service.create_staking_study(1,dict(raw,name='真实资金队列',request_id='worker-funding-study',preview_revision=pv['preview_revision'],enqueue=True),now=self.now)
        sid=result['study']['id']
        for _ in range(40):
            RuleLabWorker(self.store,self.source).tick(now=self.now)
            if self.store.get_study(1,sid)['status']=='completed':break
        study=self.store.get_study(1,sid);self.assertEqual(study['status'],'completed')
        self.assertTrue(study['comparable'],study['comparison_reason'])
        rows=self.store.study_comparison(1,sid)['rows']
        self.assertEqual([r['settled_count'] for r in rows],[5,1])
        self.assertEqual(rows[1]['staking']['balance_cents'],1500)
        self.assertTrue(all(r['comparable'] for r in rows))
        self.assertEqual(len(service.list_queue(1,state='completed')['items']),1)

    def live_setup(self):
        self.fixture.draw(1000,self.opened);self.fixture.prediction(1000,self.opened)
        self.fixture.prediction(1001,self.opened+timedelta(seconds=210),status='pending',created=self.opened+timedelta(seconds=30))
        bid=self.batch(funded=funding(),mode='live')
        RuleLabWorker(self.store,self.source).tick(now=stamp(self.opened+timedelta(seconds=60)))
        return bid

    def test_live_pause_and_restart_settles_frozen_funds_once(self):
        bid=self.live_setup();e=self.store.list_experiments(1,bid)[0]
        self.assertEqual((e['staking']['available_cents'],e['staking']['reserved_cents']),(9000,1000))
        self.store.set_batch_state(1,bid,'paused',now=self.now)
        at=self.opened+timedelta(seconds=210);self.fixture.draw(1001,at,(1,2,3))
        self.fixture.execute("UPDATE predictions SET status='settled',settled_at=? WHERE issue_no='1001'",(stamp(at+timedelta(seconds=15)),))
        RuleLabWorker(self.store,self.source).tick(now=stamp(at+timedelta(seconds=30)))
        e=self.store.list_experiments(1,bid)[0]
        self.assertEqual((e['staking']['balance_cents'],e['staking']['reserved_cents'],e['staking']['step']),(9000,0,2))
        self.assertEqual(self.store.get_batch(1,bid)['status'],'paused')
        RuleLabWorker(self.store,self.source).tick(now=self.now)
        self.assertEqual(e,self.store.list_experiments(1,bid)[0])

    def test_live_invalid_early_open_releases_money_without_loss_or_progression(self):
        bid=self.live_setup();self.fixture.draw(1001,self.opened+timedelta(seconds=80),(1,2,3))
        RuleLabWorker(self.store,self.source).tick(now=stamp(self.opened+timedelta(seconds=100)))
        e=self.store.list_experiments(1,bid)[0]
        self.assertEqual((e['settled_count'],e['skipped_count'],e['net_profit']),(0,1,0))
        self.assertEqual((e['staking']['balance_cents'],e['staking']['reserved_cents'],e['staking']['step']),(10000,0,1))
        self.assertEqual(sum(e['staking']['step_counts']),0);self.assertEqual(e['risk_state']['invalid_rounds'],1)

    def test_settlement_failure_rolls_back_funds_stats_and_pending_together(self):
        bid=self.live_setup();at=self.opened+timedelta(seconds=210);self.fixture.draw(1001,at)
        before=self.store.list_experiments(1,bid)[0]
        with patch.object(self.store,'_daily',side_effect=RuntimeError('injected after funds')):
            with self.assertRaises(RuntimeError):RuleLabWorker(self.store,self.source).tick(now=stamp(at+timedelta(seconds=30)))
        self.assertEqual(before,self.store.list_experiments(1,bid)[0]);self.assertEqual(len(self.store.get_pending_decisions(bid)),1)
        RuleLabWorker(self.store,self.source).tick(now=stamp(at+timedelta(seconds=30)))
        self.assertEqual(self.store.list_experiments(1,bid)[0]['staking']['balance_cents'],10998)


if __name__=='__main__':unittest.main()
