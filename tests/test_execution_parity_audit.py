import copy
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime,timedelta,timezone
from pathlib import Path

from pc28touzhu.services.execution_parity_audit import capture,compare_traces,shadow_readiness,read_trace
from pc28touzhu.domain.rule_lab import normalize_batch_payload,build_experiments_from_conditions
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_source import RuleLabSource
from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from tests.test_rule_lab_source import SourceFixture


def record(issue='1001'):
    return dict(issue_no=issue,metric='big_small',bet_value='大',planned_legs=[dict(metric='big_small',bet_value='大',stake_cents=1000)],
        accepted=True,decision_at='2026-12-02T15:55:00Z',feature_issue_no='1000',
        stake_cents=1000,admission_day='2026-12-02',accounting_day='2026-12-02',net_cents=-1000,stop_scope='day',stop_reason='day_loss')


class AuditComparisonTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)

    def compare(self,left,right,**kw):
        return compare_traces(left,right,self.root/'out',**kw)

    def test_equal_timezone_representations_pass_with_details(self):
        right=dict(record(),decision_at='2026-12-02T23:55:00+08:00')
        result=self.compare([record()],[right])
        self.assertEqual((result['status'],result['candidate_count']),('pass',1))
        rows=[json.loads(line) for line in (self.root/'out/trace.jsonl').read_text().splitlines()]
        self.assertEqual(rows[1]['left']['stake_cents'],1000)
        self.assertEqual(result['online_shadow'],'pending')

    def test_first_difference_has_both_actual_values(self):
        result=self.compare([record()],[dict(record(),accounting_day='2026-12-03')])
        self.assertEqual(result['status'],'different')
        self.assertEqual(result['first_difference']['issue_no'],'1001')
        self.assertEqual(result['first_difference']['fields'],['accounting_day'])
        row=json.loads((self.root/'out/trace.jsonl').read_text().splitlines()[1])
        self.assertEqual(row['right']['accounting_day'],'2026-12-03')

    def test_opposite_direction_and_leg_allocation_cannot_pass_equal_net(self):
        other=dict(record(),bet_value='小',planned_legs=[dict(metric='big_small',bet_value='小',stake_cents=1000)])
        result=self.compare([record()],[other])
        self.assertEqual(result['status'],'different')
        self.assertEqual(result['first_difference']['fields'],['bet_value','planned_legs'])
        missing=record();missing.pop('planned_legs')
        result=compare_traces([record()],[missing],self.root/'missing')
        self.assertEqual(result['status'],'incomplete')

    def test_budget_stops_generator_and_never_passes(self):
        consumed=[]
        def stream():
            for index in range(100000):
                consumed.append(index);yield record(str(index+1001))
        result=self.compare(stream(),stream(),max_rows=2)
        self.assertEqual(result['status'],'incomplete')
        self.assertEqual(result['reason'],'trace_budget_reached')
        self.assertLessEqual(len(consumed),4)

    def test_byte_bound_is_enforced_before_writing(self):
        result=self.compare([record()],[record()],max_bytes=1024)
        self.assertEqual(result['status'],'incomplete')
        self.assertLessEqual(sum(p.stat().st_size for p in (self.root/'out').iterdir()),1024)

    def test_missing_unsettled_duplicate_or_naive_time_never_pass(self):
        cases=[([],[]),([record()],[dict(record(),net_cents=None)]),
            ([record(),record()],[record(),record()]),([record()],[dict(record(),decision_at='2026-12-02T15:55:00')])]
        for index,(left,right) in enumerate(cases):
            with self.subTest(index=index):
                result=compare_traces(left,right,self.root/str(index))
                self.assertEqual(result['status'],'incomplete')

    def test_seven_day_limit_and_existing_output(self):
        rows=[record(),dict(record('1002'),decision_at='2026-12-10T15:55:00Z')]
        self.assertEqual(self.compare(rows,rows)['reason'],'seven_day_budget_reached')
        with self.assertRaises(FileExistsError):self.compare([],[])

    def test_shadow_gate_requires_real_observation_and_each_metric(self):
        kwargs=dict(evidence_kind='offline',started_at='2026-11-26T00:00:00Z',ended_at='2026-12-03T00:00:00Z',
            midnight_count=7,candidates_by_metric=dict(big_small=2880,odd_even=2880),difference_count=0,complete=True)
        self.assertFalse(shadow_readiness(**kwargs)['ready'])
        kwargs['evidence_kind']='production_shadow'
        self.assertTrue(shadow_readiness(**kwargs)['ready'])
        kwargs['candidates_by_metric']['odd_even']=999
        self.assertFalse(shadow_readiness(**kwargs)['ready'])

    def test_compare_cli_has_distinct_exit_codes(self):
        left=self.root/'left.jsonl';right=self.root/'right.jsonl'
        left.write_text(json.dumps(record())+'\n');right.write_text(json.dumps(dict(record(),net_cents=0))+'\n')
        command=[sys.executable,'scripts/maintenance/audit_execution_parity.py','compare','--left',str(left),
                 '--right',str(right),'--output',str(self.root/'out')]
        result=subprocess.run(command,capture_output=True,text=True)
        self.assertEqual(result.returncode,1,result.stderr)
        right.write_text('{}\n');command[-1]=str(self.root/'incomplete')
        result=subprocess.run(command,capture_output=True,text=True)
        self.assertEqual(result.returncode,2,result.stderr)
        right.write_text(left.read_text());command[-1]=str(self.root/'pass')
        self.assertEqual(subprocess.run(command,capture_output=True).returncode,0)
        self.assertEqual(subprocess.run(command,capture_output=True).returncode,3)

    def test_reader_rejects_large_lines(self):
        path=self.root/'input.jsonl';path.write_text('x'*65537)
        result=self.compare(read_trace(path),[])
        self.assertEqual(result['reason'],'input_row_budget_reached')

    def test_untimed_rejections_do_not_prove_a_complete_interval(self):
        rejected=dict(record(),accepted=False,bet_value=None,planned_legs=[],stake_cents=0,
            decision_at=None,feature_issue_no=None,admission_day='',accounting_day='',net_cents=None)
        self.assertEqual(self.compare([rejected],[rejected])['reason'],'no_timed_decision_evidence')


class AuditCaptureTests(ExecutionRuntimeFixture):
    def fixture(self):
        self.v2()
        source=SourceFixture(Path(self.tmp.name)/'audit-source.db')
        source.execute("INSERT INTO predictors VALUES(15,'source','pc28',1,1,'records','PRIVATE_SENTINEL')")
        opened=datetime(2026,12,2,15,55,tzinfo=timezone.utc)
        for index in range(2):
            at=opened+timedelta(seconds=index*210)
            source.draw(1000+index,at);source.prediction(1000+index,at,predictor_id=15)
        config=normalize_batch_payload(dict(name='local',mode='backtest',predictor_id=15,metric='big_small',
            start_date='2026-12-02',end_date='2026-12-02',risk_policy=dict(self.config['risk_policy'],execution_contract_version=2)),now='2026-12-04T00:00:00Z')
        batch=self.store.create_batch(self.uid,config,'local',build_experiments_from_conditions('big_small',[{'type':'always'}])[:1],now='2026-12-04T00:00:00Z')
        self.store.set_batch_state(self.uid,batch['id'],'running',now='2026-12-04T00:00:00Z')
        RuleLabWorker(self.store,RuleLabSource(source.path)).tick(now='2026-12-04T00:00:00Z')
        eid=self.store.list_experiments(self.uid,batch['id'])[0]['id']
        return dict(platform_db=self.repo.db_path,lab_db=self.store.db_path,source_db=source.path,user_id=self.uid,
            rule_id=self.rid,experiment_id=eid,start_date='2026-12-02',end_date='2026-12-02',output=Path(self.tmp.name)/'capture')

    def test_results_only_capture_is_incomplete_readonly_and_contains_no_credentials(self):
        args=self.fixture()
        with self.repo._connect() as conn:
            conn.execute('''INSERT INTO auto_trigger_events(rule_id,user_id,subscription_id,source_id,predictor_id,
                latest_issue_no,status,reason,matched_conditions_json,snapshot_json)
                VALUES(?,?,?,?,15,'1000','failed',?,'[]',?)''',
                (self.rid,self.uid,self.sid,self.signal_source['id'],'https://example.invalid?token=PRIVATE_SENTINEL',
                 json.dumps({'stat_date':'2026-12-02'})))
        before={key:hashlib.sha256(Path(args[key]).read_bytes()).hexdigest() for key in ('platform_db','lab_db','source_db')}
        result=capture(**args)
        self.assertEqual(result['reason'],'lab_terminal_history_unavailable')
        self.assertGreater(result['expected_lab_terminal'],0)
        self.assertEqual(result['lab_terminal'],0)
        text=(args['output']/'trace.jsonl').read_text()
        self.assertNotIn('PRIVATE_SENTINEL',text);self.assertNotIn('SECRET_SENTINEL',text);self.assertNotIn('Authorization',text)
        self.assertIn('"triplet"',text);self.assertIn('"condition"',text)
        self.assertEqual(before,{key:hashlib.sha256(Path(args[key]).read_bytes()).hexdigest() for key in before})

    def test_wrong_owner_missing_schema_and_budget_are_incomplete(self):
        args=self.fixture();args['user_id']=self.other
        self.assertEqual(capture(**args)['reason'],'selection_not_owned_or_missing')
        args.update(user_id=self.uid,output=Path(self.tmp.name)/'budget',max_rows=2)
        self.assertEqual(capture(**args)['reason'],'trace_budget_reached')
        args.update(output=Path(self.tmp.name)/'missing',source_db=Path(self.tmp.name)/'does-not-exist.db',max_rows=50000)
        self.assertEqual(capture(**args)['status'],'incomplete')
        self.assertFalse(Path(args['source_db']).exists())

    def test_capture_refuses_long_interval_and_invalid_ids(self):
        args=self.fixture();args['end_date']='2026-12-10'
        with self.assertRaises(ValueError):capture(**args)
        args.update(end_date='2026-12-02',user_id=True)
        with self.assertRaises(ValueError):capture(**args)


if __name__=='__main__':unittest.main()
