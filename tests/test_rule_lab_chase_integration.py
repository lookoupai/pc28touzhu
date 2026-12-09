"""Real v2 replay across four metrics must remain comparable on one frozen source."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime,timedelta
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services import rule_lab_history
from tests.test_rule_lab_source import SourceFixture,UTC,stamp


class ChaseIntegrationTests(unittest.TestCase):
    def test_four_metrics_finish_with_matching_segment_entries_and_input_digests(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);fixture=SourceFixture(root/'source.db')
            opened=datetime(2026,11,25,16,1,tzinfo=UTC);now='2026-11-28T04:00:00Z'
            balls=[(1,4,6),(2,6,9),(3,6,9),(1,3,6),(1,3,9)]
            for index in range(-100,413):
                at=opened+timedelta(seconds=210*index)
                fixture.draw(1100+index,at,balls[index%len(balls)]);fixture.prediction(1100+index,at)
            store=RuleLabStore(root/'lab'/'lab.db');source=RuleLabSource(fixture.path,timeout_seconds=2)
            service=RuleLabService(store,source);resolve=service._resolve_definition
            # Catalog breadth is asserted by API tests; this integration uses
            # its unconditional member to exercise all 24 account paths.
            def one_condition(*args,**kwargs):
                config,predictor,experiments=resolve(*args,**kwargs)
                return config,predictor,experiments[:1]
            request=dict(predictor_id=1,metrics=['big_small','odd_even','combo','kill_group'],
                start_date='2026-11-26',end_date='2026-11-26',initial_capital=1000,
                base_total_amount=3,settlement_rule_id='pc28_high_regular',cooldown_issues=10)
            with patch.object(service,'_resolve_definition',side_effect=one_condition):
                preview=service.preview_chase_study(1,request,now=now)
                study=service.create_chase_study(1,dict(request,name='Four metrics',request_id='chase-full-integration',
                    preview_revision=preview['preview_revision'],enqueue=True),now=now)['study']
            with store._connect(write=True) as c:
                c.executescript('''CREATE TABLE test_chase_trace(experiment_id INTEGER,issue_no TEXT,stake_cents INTEGER,round_no INTEGER);
                    CREATE TRIGGER test_chase_decision BEFORE DELETE ON lab_decisions WHEN OLD.status='pending'
                    BEGIN INSERT INTO test_chase_trace VALUES(OLD.experiment_id,OLD.issue_no,OLD.stake_cents,OLD.round_no);END;''')
            for _ in range(20):
                rule_lab_history.process_jobs(store,source,now=now)
                if store.get_study(1,study['id'])['history']['state']=='ready':break
            self.assertEqual(store.get_study(1,study['id'])['history']['state'],'ready')
            worker=RuleLabWorker(store,source);clock=datetime.fromisoformat(now.replace('Z','+00:00'))
            for _ in range(300):
                clock+=timedelta(seconds=1);worker.tick(now=stamp(clock))
                current=store.get_study(1,study['id'])
                if current['status'] in ('completed','error','resource_paused'):break
            self.assertEqual(current['status'],'completed',current)
            self.assertTrue(current['comparable'],current['comparison_reason'])
            self.assertEqual(len({e['digest'] for e in current['actual_coverage']}),1)
            report=store.study_comparison(1,study['id']);rows={r['experiment_id']:r for r in report['rows']}
            for row in report['rows']:
                with store._connect() as c:
                    trace=lambda eid:[tuple(r) for r in c.execute('SELECT issue_no,round_no FROM test_chase_trace WHERE experiment_id=? ORDER BY issue_no',(eid,))]
                    self.assertEqual(trace(row['id']),trace(row['baseline_experiment_id']),row['variant_key'])
                self.assertTrue(row['settled_count']>0,row)
                self.assertGreater(row['staking']['balance_cents'],0)
                self.assertEqual(set(row['staking']['stop_counts'])-{'chase_profit','chase_loss_cap'},set())
                self.assertEqual(row['delta_net_profit'],round(row['net_profit']-rows[row['baseline_experiment_id']]['net_profit'],2))
            with store._connect() as c:self.assertEqual(c.execute('PRAGMA foreign_key_check').fetchall(),[])


if __name__=='__main__':unittest.main()
