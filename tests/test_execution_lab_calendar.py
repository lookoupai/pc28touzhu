"""v2 calendars run through the actual worker and a disposable SQLite ledger."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests.test_rule_lab_source import SourceFixture, UTC, stamp
from tests.test_rule_lab_risk import policy


class ExecutionLabFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.fixture = SourceFixture(Path(self.tmp.name)/'source.db')
        self.source = RuleLabSource(self.fixture.path)
        self.store = RuleLabStore(Path(self.tmp.name)/'lab.db')
        self.store.initialize()
        self.opened = datetime(2026,12,2,15,58,tzinfo=UTC)
        self.now = stamp(self.opened+timedelta(days=2))
        with sqlite3.connect(self.store.db_path) as c:
            c.executescript('''CREATE TABLE test_decisions(issue_no TEXT,decided_at TEXT,risk_date TEXT,stake_cents INTEGER);
                CREATE TRIGGER test_decision_trace AFTER INSERT ON lab_decisions BEGIN
                INSERT INTO test_decisions VALUES(NEW.issue_no,NEW.decided_at,NEW.risk_date,NEW.stake_cents); END;''')
        for offset in (-1,):
            at=self.opened+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,at)
            self.fixture.prediction(1100+offset,at)

    def batch(self, *, version=2, mode='backtest', risk=None, staking=None, metric='big_small'):
        risk=risk or dict(version=1,mode='legacy')
        if version==2:risk={**risk,'execution_contract_version':2}
        payload=dict(name='calendar',mode=mode,predictor_id=1,metric=metric,risk_policy=risk)
        if staking:payload['staking_policy']=staking
        if mode=='backtest':payload.update(start_date='2026-12-02',end_date='2026-12-03')
        cfg=normalize_batch_payload(payload,now=self.now)
        batch=self.store.create_batch(1,cfg,'source',build_experiments(metric)[:1],now=self.now)
        self.store.set_batch_state(1,batch['id'],'running',now=self.now)
        return batch

    def run_batch(self,batch,page_size=200):
        for _ in range(30):
            RuleLabWorker(self.store,self.source,page_size=page_size).tick(now=self.now)
            state=self.store.get_batch(1,batch['id'])
            self.assertNotEqual(state['status'],'error',state)
            if state['status']=='completed':return
        self.fail('worker did not complete')

    def trace(self):
        with sqlite3.connect(self.store.db_path) as c:
            c.row_factory=sqlite3.Row
            return [dict(row) for row in c.execute('SELECT * FROM test_decisions ORDER BY rowid')]


class ExecutionLabCalendarTests(ExecutionLabFixture):
    def test_v2_first_available_opportunity_replaces_fixed_minus_40(self):
        self.fixture.draw(1100,self.opened)
        created=self.opened-timedelta(seconds=120)
        self.fixture.prediction(1100,self.opened,created=created)
        self.run_batch(self.batch())
        decision=next(row for row in self.trace() if row['issue_no']=='1100')
        self.assertEqual(decision['decided_at'],stamp(created))

    def test_v1_keeps_fixed_minus_40(self):
        self.fixture.draw(1100,self.opened)
        self.fixture.prediction(1100,self.opened)
        self.run_batch(self.batch(version=1))
        decision=next(row for row in self.trace() if row['issue_no']=='1100')
        self.assertEqual(decision['decided_at'],stamp(self.opened-timedelta(seconds=40)))

    def test_same_target_retries_at_midnight_after_previous_day_stop(self):
        for offset in (0,1):
            at=self.opened+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,at)
            self.fixture.prediction(1100+offset,at)
        risk=policy();risk['day'].update(profit_target=1,loss_limit=20)
        batch=self.batch(risk=risk)
        self.run_batch(batch,page_size=1)
        decision=next(row for row in self.trace() if row['issue_no']=='1101')
        self.assertEqual(decision['decided_at'],'2026-12-02T16:00:00Z')
        self.assertEqual(decision['risk_date'],'2026-12-03')

    def test_actual_late_draw_does_not_extend_observed_forecast_window(self):
        self.fixture.draw(1100,self.opened+timedelta(seconds=180))
        self.fixture.prediction(1100,self.opened+timedelta(seconds=180),created=self.opened)
        self.run_batch(self.batch())
        self.assertNotIn('1100',[row['issue_no'] for row in self.trace()])

    def test_missing_previous_draw_never_uses_target_actual_time_as_forecast(self):
        self.fixture.execute("DELETE FROM lottery_draws WHERE issue_no='1099'")
        self.fixture.draw(1100,self.opened)
        self.fixture.prediction(1100,self.opened)
        self.run_batch(self.batch())
        self.assertEqual(self.trace(),[])

    def test_delayed_result_is_not_credited_until_visible_even_without_round_mode(self):
        available=self.opened+timedelta(seconds=350)
        self.fixture.draw(1100,self.opened,available=available)
        self.fixture.prediction(1100,self.opened)
        for offset in (1,2,3):
            opened=self.opened+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,opened)
            self.fixture.prediction(1100+offset,opened)
        batch=self.batch()
        RuleLabWorker(self.store,self.source,page_size=1).tick(now=self.now) # Missing predecessor of warm row.
        RuleLabWorker(self.store,self.source,page_size=1).tick(now=self.now) # 1100 accepted, result still invisible.
        self.assertEqual(self.store.list_experiments(1,batch['id'])[0]['settled_count'],0)
        self.assertEqual([row['issue_no'] for row in self.store.get_pending_decisions(batch['id'])],['1100'])
        self.run_batch(batch,page_size=1)
        by_issue={row['issue_no']:row for row in self.trace()}
        self.assertNotIn('1101',by_issue)
        self.assertEqual(by_issue['1102']['decided_at'],stamp(available))
        self.assertEqual(by_issue['1102']['risk_date'],'2026-12-03')

    def test_delayed_yesterday_result_stops_yesterday_but_admits_today(self):
        opened=self.opened+timedelta(seconds=60) # 23:59 draw; result arrives at 00:01.
        available=self.opened+timedelta(seconds=180)
        self.fixture.draw(1100,opened,available=available)
        self.fixture.prediction(1100,opened,created=self.opened-timedelta(seconds=120))
        self.fixture.draw(1101,opened+timedelta(seconds=210))
        self.fixture.prediction(1101,opened+timedelta(seconds=210),created=self.opened+timedelta(seconds=150))
        risk=policy();risk['day'].update(profit_target=1,loss_limit=20)
        batch=self.batch(risk=risk)
        self.run_batch(batch,page_size=1)
        by_issue={row['issue_no']:row for row in self.trace()}
        self.assertEqual(by_issue['1100']['risk_date'],'2026-12-02')
        self.assertEqual(by_issue['1101']['decided_at'],stamp(available))
        self.assertEqual(by_issue['1101']['risk_date'],'2026-12-03')
        with sqlite3.connect(self.store.db_path) as c:
            days=c.execute('SELECT stat_date,net_cents FROM lab_daily ORDER BY stat_date').fetchall()
        self.assertEqual(days,[('2026-12-02',100),('2026-12-03',100)])

    def test_restart_between_opportunities_does_not_duplicate_an_accepted_decision(self):
        for offset in (0,1,2):
            opened=self.opened+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,opened);self.fixture.prediction(1100+offset,opened)
        batch=self.batch()
        class YieldingWorker(RuleLabWorker):
            def _commit(worker,work,**kwargs):
                committed=super()._commit(work,**kwargs)
                if committed and (kwargs.get('cursor') or {}).get('execution_opportunity'):
                    worker._deadline=0
                return committed
        for _ in range(20):
            YieldingWorker(self.store,self.source,page_size=1).tick(now=self.now)
            if self.store.get_batch(1,batch['id'])['status']=='completed':break
        self.assertEqual(self.store.get_batch(1,batch['id'])['status'],'completed')
        self.assertEqual([row['issue_no'] for row in self.trace()],['1100','1101','1102'])
        self.assertEqual(self.store.list_experiments(1,batch['id'])[0]['settled_count'],3)

    def test_missing_prediction_direction_is_skipped_without_stopping_batch(self):
        self.fixture.draw(1100,self.opened)
        self.fixture.prediction(1100,self.opened,big_small=None)
        self.run_batch(self.batch())
        self.assertEqual(self.trace(),[])

    def test_entry_window_retries_at_midnight_and_preserves_funded_budget(self):
        target=self.opened+timedelta(seconds=210)
        self.fixture.draw(1100,self.opened);self.fixture.prediction(1100,self.opened)
        self.fixture.draw(1101,target);self.fixture.prediction(1101,target)
        staking=dict(version=2,mode='fixed',initial_capital=100,max_stake=100,
            entry=dict(enabled=True,windows=[dict(start='00:00',end='01:00')],allow_pre_window_signal=True))
        risk=policy();risk['day']['enabled']=False
        batch=self.batch(risk=risk,staking=staking)
        self.run_batch(batch,page_size=1)
        self.assertEqual([(row['issue_no'],row['decided_at']) for row in self.trace()],
                         [('1101','2026-12-02T16:00:00Z')])
        experiment=self.store.list_experiments(1,batch['id'])[0]
        self.assertEqual(experiment['settled_count'],1)

    def test_source_result_created_before_open_is_only_visible_at_open(self):
        self.fixture.draw(1100,self.opened,available=self.opened-timedelta(seconds=30))
        self.fixture.prediction(1100,self.opened)
        target=self.opened+timedelta(seconds=210)
        self.fixture.draw(1101,target)
        self.fixture.prediction(1101,target,created=self.opened-timedelta(seconds=10))
        batch=self.batch()
        self.run_batch(batch,page_size=1)
        by_issue={row['issue_no']:row for row in self.trace()}
        self.assertEqual(by_issue['1101']['decided_at'],stamp(self.opened))

    def test_pending_result_older_than_feature_history_is_a_retry_opportunity(self):
        available=self.opened+timedelta(seconds=210*101-60)
        for offset in range(102):
            opened=self.opened+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,opened,available=available if offset==0 else None)
            self.fixture.prediction(1100+offset,opened)
        batch=self.batch()
        self.run_batch(batch)
        by_issue={row['issue_no']:row for row in self.trace()}
        self.assertEqual(set(by_issue),{'1100','1201'})
        self.assertEqual(by_issue['1201']['decided_at'],stamp(available))

    def test_live_cannot_borrow_tomorrow_and_retries_same_issue_after_midnight(self):
        self.fixture.draw(1098,self.opened-timedelta(seconds=420))
        self.fixture.execute("UPDATE lottery_draws SET result_number=1 WHERE issue_no='1098'")
        self.fixture.prediction(1100,self.opened,status='pending')
        risk=policy();risk['day'].update(profit_target=1,loss_limit=20)
        batch=self.batch(mode='live',risk=risk)
        worker=RuleLabWorker(self.store,self.source)
        worker.tick(now='2026-12-02T15:56:00Z')
        self.assertEqual(len(self.store.get_pending_decisions(batch['id'])),1)
        self.fixture.draw(1100,self.opened)
        self.fixture.prediction(1101,self.opened+timedelta(seconds=210),status='pending')
        worker.tick(now='2026-12-02T15:59:30Z')
        self.assertEqual(self.store.get_pending_decisions(batch['id']),[])
        before=self.store.get_batch(1,batch['id'])
        worker.tick(now='2026-12-02T15:59:45Z')
        after=self.store.get_batch(1,batch['id'])
        self.assertEqual(after['processed_issues'],before['processed_issues'])
        self.assertEqual(after['skip_counts'],before['skip_counts'])
        worker.tick(now='2026-12-02T16:00:00Z')
        pending=self.store.get_pending_decisions(batch['id'])
        self.assertEqual(len(pending),1)
        self.assertEqual((pending[0]['issue_no'],pending[0]['decided_at']),('1101','2026-12-02T16:00:00Z'))


if __name__=='__main__':unittest.main()
