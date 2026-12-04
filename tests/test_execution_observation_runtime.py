"""在真实临时worker/派单/回执/结算流程验证旁路观测。"""
import json
import inspect
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import normalize_batch_payload, build_experiments_from_conditions
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services import execution_observation as audit
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle
from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from tests.test_execution_contract import V2
from tests.test_rule_lab_source import SourceFixture, stamp


def enable(conn, *, side, now, batch_id=1, experiment_id=1, rule_id=1,
           subscription_id=1, route_id=1, user_id=1, source_id=1):
    at = datetime.fromisoformat(now.replace('Z', '+00:00'))
    row = audit.prepare_session(conn, session_id='00000000-0000-4000-8000-000000000001',
        side=side, user_id=user_id, batch_id=batch_id, experiment_id=experiment_id,
        rule_id=rule_id, subscription_id=subscription_id, route_id=route_id,
        metric='big_small', request_id='runtime-test', request_hash='a'*64,
        config_hash='b'*64, source_hash='c'*64,
        config={'metric':'big_small','source_id':source_id,'execution_contract_version':2,'stake_cents':100},
        started_at=now, ends_at=stamp(at+timedelta(days=3)), now=now)
    audit.activate_session(conn,row['id'],now=now)
    return row['id']


def rows(path, *, phase=None, issue=None):
    with sqlite3.connect(path) as conn:
        conn.row_factory=sqlite3.Row
        records=[{**dict(r),'payload':json.loads(r['payload_json'])} for r in
                 conn.execute('SELECT * FROM execution_observation_events ORDER BY id')]
    return [r for r in records if (phase is None or r['phase']==phase) and (issue is None or r['issue_no']==str(issue))]


class LabObservationRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.fixture=SourceFixture(self.root/'source.db')
        self.source=RuleLabSource(self.fixture.path);self.store=RuleLabStore(self.root/'lab.db');self.store.initialize()
        self.opened=datetime(2026,12,2,15,58,tzinfo=timezone.utc)
        self.now=self.opened+timedelta(seconds=60)
        self.fixture.draw(1000,self.opened)
        self.fixture.prediction(1000,self.opened)
        self.fixture.prediction(1001,self.opened+timedelta(seconds=210),status='pending',created=self.opened+timedelta(seconds=30))
        self.worker=RuleLabWorker(self.store,self.source,max_tick_seconds=5)
        for name,value in (('_UNPERSISTED_FAILURES',set()),('_PROCESS_UNHEALTHY',False)):
            p=patch.object(audit,name,value);p.start();self.addCleanup(p.stop)

    def batch(self, *, matched=True, recording=True):
        risk=dict(version=1,mode='round',round=dict(enabled=True,profit_target=10,loss_limit=10),
                  day=dict(enabled=True,profit_target=20,loss_limit=20),cooldown_issues=10,**V2)
        config=normalize_batch_payload(dict(name='观察',mode='live',predictor_id=1,metric='big_small',
                                            stake_amount=1,risk_policy=risk),now=stamp(self.now))
        condition={'type':'always'} if matched else {'type':'miss_streak','operator':'gte','threshold':5}
        definitions=build_experiments_from_conditions('big_small',[condition],
                                                      settlement_rule_ids=['pc28_fullpay_netdisk_regular'])
        batch=self.store.create_batch(1,config,'公开来源',definitions,now=stamp(self.now))
        eid=self.store.list_experiments(1,batch['id'])[0]['id']
        if recording:
            with self.store._connect(write=True) as conn:
                enable(conn,side='lab',now=stamp(self.now),batch_id=batch['id'],experiment_id=eid)
        self.store.set_batch_state(1,batch['id'],'running',now=stamp(self.now))
        return batch,eid

    def settle(self):
        opened=self.opened+timedelta(seconds=210)
        self.fixture.draw(1001,opened,(3,6,8))
        self.fixture.execute("UPDATE predictions SET status='settled',settled_at=? WHERE issue_no='1001'",
                             ((opened+timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S'),))
        self.now=opened+timedelta(seconds=30)
        self.worker.tick(now=stamp(self.now))

    def test_unmatched_repeated_poll_is_one_fact_with_source_and_cutoff(self):
        self.batch(matched=False)
        for seconds in (0,15,30):
            self.worker.tick(now=stamp(self.now+timedelta(seconds=seconds)))
        candidates=rows(self.store.db_path,phase='candidate',issue=1001)
        unmatched=[r for r in candidates if r['payload'].get('reason')=='condition_unmatched']
        self.assertEqual(len(unmatched),1)
        self.assertFalse(unmatched[0]['payload']['condition_matched'])
        self.assertEqual(unmatched[0]['payload']['feature_issue_no'],'1000')
        self.assertIn('published_at',unmatched[0]['payload'])

    def test_actual_acceptance_and_cross_day_settlement_survive_results_only(self):
        batch,eid=self.batch()
        self.worker.tick(now=stamp(self.now));self.settle()
        admissions=[r for r in rows(self.store.db_path,phase='admission',issue=1001) if r['payload'].get('accepted')]
        settlements=rows(self.store.db_path,phase='settlement',issue=1001)
        self.assertEqual((len(admissions),len(settlements)),(1,1))
        self.assertEqual(admissions[0]['payload']['admission_day'],'2026-12-02')
        self.assertEqual(settlements[0]['payload']['accounting_day'],'2026-12-03')
        self.assertEqual(settlements[0]['payload']['net_cents'],99)
        self.assertEqual(settlements[0]['payload']['draw_open_at'],audit.timestamp(stamp(self.opened+timedelta(seconds=210))))
        self.assertEqual(settlements[0]['payload']['result_available_at'],audit.timestamp(stamp(self.opened+timedelta(seconds=220))))
        self.assertEqual(settlements[0]['payload']['processed_at'],audit.timestamp(stamp(self.now)))
        self.assertEqual(self.store.get_pending_decisions(batch['id']),[])
        self.assertEqual(self.store.list_experiments(1,batch['id'])[0]['settled_count'],1)

    def test_no_recording_preserves_original_result_without_audit_rows(self):
        batch,eid=self.batch(recording=False)
        self.worker.tick(now=stamp(self.now));self.settle()
        self.assertEqual(self.store.list_experiments(1,batch['id'])[0]['net_profit'],0.99)
        self.assertEqual(rows(self.store.db_path),[])

    def test_missing_prediction_and_closed_window_are_explicit(self):
        self.batch(matched=False)
        self.fixture.execute("DELETE FROM predictions WHERE issue_no='1001'")
        self.worker.tick(now=stamp(self.now))
        self.worker.tick(now=stamp(self.opened+timedelta(seconds=180)))
        reasons={r['payload'].get('reason') for r in rows(self.store.db_path,phase='candidate',issue=1001)}
        self.assertIn('prediction_missing',reasons)
        self.assertIn('closed_window',reasons)

    def test_capture_insert_failure_does_not_change_experiment_acceptance(self):
        batch,eid=self.batch()
        with sqlite3.connect(self.store.db_path) as conn:
            conn.execute("CREATE TRIGGER fail_capture BEFORE INSERT ON execution_observation_events BEGIN SELECT RAISE(ABORT,'capture broke'); END")
        self.worker.tick(now=stamp(self.now))
        self.assertEqual(len(self.store.get_pending_decisions(batch['id'])),1)
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT state FROM execution_observation_sessions').fetchone()[0],'incomplete')

    def test_worker_restart_does_not_clear_capture_continuity_failure(self):
        self.batch(matched=False);self.worker.tick(now=stamp(self.now))
        with patch.object(audit,'_PROCESS_EPOCH','d'*64):
            self.worker.tick(now=stamp(self.now+timedelta(seconds=15)))
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT incomplete_reason FROM execution_observation_sessions').fetchone()[0],'observer_restarted')

    def test_audit_table_read_failure_does_not_abort_business_commit(self):
        batch,eid=self.batch()
        original=self.store._open_connection
        def denied():
            conn=original()
            conn.set_authorizer(lambda action,table,column,db,origin:
                sqlite3.SQLITE_DENY if action==sqlite3.SQLITE_READ and table=='execution_observation_sessions' else sqlite3.SQLITE_OK)
            return conn
        with patch.object(self.store,'_open_connection',side_effect=denied):
            self.worker.tick(now=stamp(self.now))
        self.assertEqual(len(self.store.get_pending_decisions(batch['id'])),1)
        self.assertTrue(audit._PROCESS_UNHEALTHY)

    def test_recording_before_start_marks_initial_baseline_incomplete(self):
        batch,eid=self.batch()
        with sqlite3.connect(self.store.db_path) as conn:
            conn.execute('UPDATE execution_observation_sessions SET started_at=?',
                         (audit.timestamp(stamp(self.now+timedelta(seconds=30))),))
        self.worker.tick(now=stamp(self.now))
        self.assertEqual(len(self.store.get_pending_decisions(batch['id'])),1)
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT incomplete_reason FROM execution_observation_sessions').fetchone()[0],'initial_baseline_incomplete')

    def test_maintenance_writer_contention_is_retryable_without_losing_facts(self):
        batch,eid=self.batch(matched=False)
        with sqlite3.connect(self.store.db_path) as lock:
            lock.execute('BEGIN IMMEDIATE')
            self.store.observation_maintenance(now=stamp(self.now))
            lock.rollback()
        self.assertFalse(audit._PROCESS_UNHEALTHY)
        self.worker.tick(now=stamp(self.now))
        self.assertEqual(len(rows(self.store.db_path,phase='candidate',issue=1001)),1)
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT state FROM execution_observation_sessions').fetchone()[0],'active')

    def test_known_gap_continues_real_admission_and_settlement_without_clearing_gap(self):
        batch,eid=self.batch()
        with self.store._connect(write=True) as conn:
            sid=conn.execute('SELECT id FROM execution_observation_sessions').fetchone()[0]
            audit.mark_incomplete(conn,sid,'capture_storage_error',now=stamp(self.now))
        self.worker.tick(now=stamp(self.now));self.settle()
        self.assertEqual(len(rows(self.store.db_path,phase='admission',issue=1001)),1)
        self.assertEqual(len(rows(self.store.db_path,phase='settlement',issue=1001)),1)
        self.assertEqual(self.store.list_experiments(1,batch['id'])[0]['net_profit'],.99)
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT state,incomplete_reason FROM execution_observation_sessions').fetchone(),
                             ('incomplete','capture_storage_error'))

    def test_failed_candidate_write_retains_gap_but_next_worker_poll_recovers(self):
        batch,eid=self.batch()
        candidate=dict(experiment_id=eid,issue_no='1001',payload=dict(metric='big_small',reason='prediction_missing'))
        with sqlite3.connect(self.store.db_path) as lock:
            lock.execute('BEGIN IMMEDIATE')
            self.store.record_observation_candidates(batch['id'],[candidate],now=stamp(self.now))
            lock.rollback()
        self.worker.tick(now=stamp(self.now));self.settle()
        self.assertEqual(len(rows(self.store.db_path,phase='admission',issue=1001)),1)
        self.assertEqual(len(rows(self.store.db_path,phase='settlement',issue=1001)),1)
        with sqlite3.connect(self.store.db_path) as conn:
            self.assertEqual(conn.execute('SELECT state FROM execution_observation_sessions').fetchone()[0],'incomplete')

    def test_failed_optional_pending_poll_does_not_poison_settlement(self):
        batch,eid=self.batch();self.worker.tick(now=stamp(self.now))
        from pc28touzhu.services.rule_lab_store import RuleLabError
        original=self.worker._source
        def unavailable(method,*args,**kwargs):
            if method=='latest_draw':raise RuleLabError('source_unavailable','temporary source read')
            return original(method,*args,**kwargs)
        with patch.object(self.worker,'_source',side_effect=unavailable):
            self.worker.tick(now=stamp(self.now+timedelta(seconds=15)))
        self.assertFalse(audit._PROCESS_UNHEALTHY)
        self.settle()
        self.assertEqual(len(rows(self.store.db_path,phase='settlement',issue=1001)),1)

    def test_recovery_log_contains_codes_not_exception_secrets(self):
        with patch.object(audit,'_ERROR_LOG_TIMES',{}),self.assertLogs(audit.__name__,level='WARNING') as log:
            audit.log_failure(sqlite3.OperationalError('secret token private path'),'test_write')
            audit.log_failure(sqlite3.OperationalError('secret token private path'),'test_write')
        self.assertEqual(len(log.output),1)
        self.assertIn('code=OperationalError',log.output[0])
        self.assertNotIn('secret',log.output[0])


class RuleObservationRuntimeTests(ExecutionRuntimeFixture):
    def setUp(self):
        super().setUp()
        for name,value in (('_UNPERSISTED_FAILURES',set()),('_PROCESS_UNHEALTHY',False)):
            p=patch.object(audit,name,value);p.start();self.addCleanup(p.stop)

    def observed_rule(self, *, recording=True):
        self.v2(amount=1,risk=dict(version=1,mode='round',round=dict(enabled=True,profit_target=10,loss_limit=10),
                                  day=dict(enabled=True,profit_target=20,loss_limit=20),cooldown_issues=10))
        if recording:
            with self.repo._connect() as conn:
                self.session_id=enable(conn,side='rule',now=stamp(self.now),user_id=self.uid,
                    batch_id=self.exp['batch_id'],experiment_id=self.exp['id'],rule_id=self.rid,
                    subscription_id=self.sid,route_id=self.route_id,source_id=self.signal_source['id'])

    def test_source_export_naive_utc_publication_is_recorded_as_utc(self):
        self.observed_rule()
        self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',
            issue_no=str(self.latest+1),bet_type='big_small',bet_value='大',
            published_at=self.now.strftime('%Y-%m-%d %H:%M:%S'))
        facts=[r for r in rows(self.repo.db_path,phase='candidate') if r['payload'].get('reason')=='source_observed']
        self.assertEqual(len(facts),1)
        self.assertEqual(facts[0]['payload']['published_at'],audit.timestamp(stamp(self.now)))
        with self.repo._connect() as conn:self.assertEqual(audit.get_session(conn,self.session_id)['state'],'active')

    def test_existing_naive_utc_signal_does_not_invalidate_rule_candidate(self):
        self.observed_rule();signal=self.signal()
        with self.repo._connect() as conn:
            conn.execute('UPDATE normalized_signals SET published_at=? WHERE id=?',
                         (self.now.strftime('%Y-%m-%d %H:%M:%S'),signal['id']))
        self.evaluate(matches=False)
        facts=[r for r in rows(self.repo.db_path,phase='candidate') if r['payload'].get('reason')=='condition_unmatched']
        self.assertEqual(len(facts),1)
        self.assertEqual(facts[0]['payload']['published_at'],audit.timestamp(stamp(self.now)))
        with self.repo._connect() as conn:self.assertEqual(audit.get_session(conn,self.session_id)['state'],'active')

    def test_unobserved_source_timestamp_does_not_affect_active_pair(self):
        self.observed_rule()
        with self.repo._connect() as conn:
            audit.record_source(conn,source_id=99999,signal_id=1,issue_no=str(self.latest+1),
                metric='big_small',bet_value='大',published_at='unrelated source timestamp',observed_at=stamp(self.now))
            self.assertEqual(audit.get_session(conn,self.session_id)['state'],'active')

    def test_unmatched_rule_polls_keep_first_time_and_changed_condition_fact(self):
        self.observed_rule();self.signal()
        for seconds in (0,1,1):
            self.now+=timedelta(seconds=seconds);self.evaluate(matches=False)
        facts=[r for r in rows(self.repo.db_path,phase='candidate') if r['payload'].get('reason')=='condition_unmatched']
        self.assertEqual(len(facts),1)
        self.assertEqual(facts[0]['payload']['condition_value'],0)
        self.evaluate(matches=True)
        admissions=[r for r in rows(self.repo.db_path,phase='admission') if r['payload'].get('accepted')]
        self.assertEqual(len(admissions),1)

    def test_numeric_string_streak_uses_existing_normalization(self):
        self.observed_rule();self.signal()
        run_auto_trigger_cycle(self.repo,user_id=self.uid,rule_id=self.rid,now=self.now,draw_clock=self.clock(),
            fetcher=lambda _:dict(latest_settled_issue=str(self.latest),metrics={'big_small':{'streaks':{'current_miss_streak':'5'}}}))
        facts=[r for r in rows(self.repo.db_path,phase='candidate') if r['payload'].get('reason')=='conditions_matched']
        self.assertEqual(facts[0]['payload']['condition_value'],5)
        with self.repo._connect() as conn:self.assertEqual(audit.get_session(conn,self.session_id)['state'],'active')

    def test_continuing_round_dispatch_has_its_own_acceptance(self):
        self.observed_rule();first=self.start();self.accept()
        opened=self.now+timedelta(seconds=190);self.now+=timedelta(seconds=200)
        self.settle_draw(opened=stamp(opened),observed=stamp(self.now),triplet=(3,6,8))
        self.latest+=1;self.now+=timedelta(seconds=10);signal=self.signal()
        self.evaluate()  # 原规则已有轮次，在此提前跳过。
        dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        facts=[r for r in rows(self.repo.db_path,phase='admission') if r['payload'].get('accepted')]
        self.assertEqual({r['issue_no'] for r in facts},{str(self.latest),str(self.latest+1)})
        self.assertEqual(self.repo.get_execution_job(first['id'])['status'],'delivered')

    def test_legacy_delivery_is_transport_not_remote_acceptance(self):
        self.observed_rule();job=self.start();self.accept()
        events=[r for r in rows(self.repo.db_path,phase='delivery') if r['payload'].get('transport_status')=='delivered']
        self.assertEqual(len(events),1)
        self.assertEqual(events[0]['payload']['acceptance_status'],'unknown')
        self.assertNotIn('local-only',json.dumps(rows(self.repo.db_path)))
        self.assertEqual(events[0]['payload']['job_id'],job['id'])

    def test_normal_callback_latency_is_not_late(self):
        self.observed_rule();job=self.start();sent_at=stamp(self.now)
        self.now+=timedelta(milliseconds=100)
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',sent_at,{},None)
        event=rows(self.repo.db_path,phase='delivery')[0]
        self.assertFalse(event['payload']['late'])
        self.assertNotEqual(event['observed_at'],event['payload']['executed_at'])

    def test_reported_delivery_and_effective_unconfirmed_are_both_retained(self):
        self.observed_rule();job=self.start()
        with self.repo._connect() as conn:
            conn.execute('UPDATE execution_jobs SET betting_protocol_json=? WHERE id=?',
                         (json.dumps({'mode':'announcement','bot_id':123}),job['id']))
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',stamp(self.now),{},None)
        event=rows(self.repo.db_path,phase='delivery')[0]['payload']
        self.assertEqual(event['reported_status'],'delivered')
        self.assertEqual(event['effective_status'],'unconfirmed')
        self.assertEqual(event['acceptance_status'],'unconfirmed')

    def test_ignored_report_preserves_final_effective_delivery(self):
        self.observed_rule();job=self.start();self.accept()
        result=self.repo.report_job_result(str(job['id']),'local-audit',2,'failed',None,stamp(self.now),{},'late failure')
        self.assertTrue(result['ignored'])
        event=rows(self.repo.db_path,phase='delivery')[-1]['payload']
        self.assertTrue(event['ignored'])
        self.assertEqual((event['reported_status'],event['effective_status']),('failed','delivered'))

    def test_actual_reconciliation_records_delivery_without_raw_evidence(self):
        self.observed_rule();job=self.start()
        self.repo.upsert_executor_heartbeat(executor_id='local-audit',version='test',capabilities={},status='online',last_seen_at=stamp(self.now))
        self.repo.report_job_result(str(job['id']),'local-audit',1,'unconfirmed',None,stamp(self.now),{},None)
        item=self.repo.claim_execution_reconciliations(executor_id='local-audit',limit=1)[0]
        evidence=dict(message_id=300,target_key=item['target']['key'],
            telegram_account_id=(item.get('telegram_account') or {}).get('id'),text=item['message_text'],
            issue_no=item['issue_no'],telegram_message_date=item['execute_after'],provenance='local_result')
        result=self.repo.reconcile_execution_delivery(job_id=job['id'],executor_id='local-audit',payload=dict(
            reconciliation_token=item['reconciliation_token'],original_attempt_token=item['original_attempt']['token'],
            outcome='transport_confirmed',evidence=evidence))
        self.assertEqual(result['delivery_status'],'delivered')
        events=rows(self.repo.db_path,phase='delivery')
        self.assertEqual([r['payload']['transport_status'] for r in events],['unconfirmed','delivered'])
        self.assertIn('reconciliation:',events[-1]['event_key'])
        self.assertNotIn(item['reconciliation_token'],json.dumps(events))
        self.assertNotIn('target_key',json.dumps(events))

    def test_fixed_funding_records_the_same_actual_ledger_used_by_admission(self):
        self.observed_rule();job=self.start()
        admissions=[r for r in rows(self.repo.db_path,phase='admission') if r['payload'].get('accepted')]
        self.assertEqual(admissions[0]['payload']['funds'],
                         {'balance_cents':100000,'reserved_cents':100,'available_cents':99900})
        self.accept();opened=self.now+timedelta(seconds=190);self.now+=timedelta(seconds=200)
        self.settle_draw(opened=stamp(opened),observed=stamp(self.now),triplet=(3,6,8))
        settlement=rows(self.repo.db_path,phase='settlement')[-1]['payload']
        self.assertEqual(settlement['funds'],{'balance_cents':100099,'reserved_cents':0,'available_cents':100099})
        self.assertEqual(settlement['risk_day']['settled_count'],1)

    def test_late_settlement_uses_actual_draw_day_and_is_idempotent(self):
        self.observed_rule();self.now=self.now.replace(hour=15,minute=58);self.start();self.accept()
        self.now=self.now.replace(hour=16,minute=5)
        self.settle_draw(opened='2026-12-02T16:01:30Z',observed=stamp(self.now),triplet=(3,6,8))
        self.settle_draw(opened='2026-12-02T16:01:30Z',observed=stamp(self.now),triplet=(3,6,8))
        settlements=rows(self.repo.db_path,phase='settlement')
        self.assertEqual(len(settlements),1)
        self.assertEqual(settlements[0]['payload']['accounting_day'],'2026-12-03')
        self.assertEqual(settlements[0]['payload']['net_cents'],99)

    def test_business_transaction_rollback_removes_dispatch_evidence(self):
        self.observed_rule();self.signal();original=self.repo
        try:
            with self.assertRaisesRegex(RuntimeError,'rollback'):
                with original.transaction() as bound:
                    self.repo=bound;self.evaluate();raise RuntimeError('rollback')
        finally:
            self.repo=original
        self.assertEqual(original.list_execution_jobs(user_id=self.uid),[])
        self.assertEqual(rows(original.db_path,phase='admission'),[])

    def test_source_observation_never_serializes_normalized_payload_or_credentials(self):
        self.observed_rule()
        self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',
            issue_no=str(self.latest+1),bet_type='big_small',bet_value='大',published_at=stamp(self.now),
            normalized_payload={'headers':{'Authorization':'secret-123'},'chat_id':'secret-chat'})
        facts=[r for r in rows(self.repo.db_path,phase='candidate') if r['payload'].get('reason')=='source_observed']
        self.assertEqual(len(facts),1)
        self.assertNotIn('secret',json.dumps(facts))
        self.assertIn('published_at',facts[0]['payload'])
        self.assertIn('source_observed_at',facts[0]['payload'])

    def test_observation_connection_failure_does_not_change_actual_dispatch(self):
        self.observed_rule();self.signal()
        original=type(self.repo)._connect
        @contextmanager
        def failing_observation(repository):
            if inspect.stack()[2].function=='observe_repository':
                raise sqlite3.OperationalError('audit-only connection failure')
            with original(repository) as conn:yield conn
        with patch.object(type(self.repo),'_connect',failing_observation):
            result=self.evaluate()
        self.assertEqual(result['summary']['triggered_count'],1)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.uid)),1)
        self.assertTrue(audit._PROCESS_UNHEALTHY)

    def test_observation_commit_failure_does_not_change_actual_dispatch(self):
        self.observed_rule();self.signal()
        original=type(self.repo)._connect
        @contextmanager
        def failing_observation(repository):
            dedicated=inspect.stack()[2].function=='observe_repository' and repository._transaction_connection is None
            with original(repository) as conn:
                yield conn
                if dedicated:raise sqlite3.OperationalError('audit-only commit failure')
        with patch.object(type(self.repo),'_connect',failing_observation):
            result=self.evaluate()
        self.assertEqual(result['summary']['triggered_count'],1)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.uid)),1)
        self.assertTrue(audit._PROCESS_UNHEALTHY)

    def test_expired_then_late_delivered_preserves_void_and_final_settlement(self):
        self.observed_rule();job=self.start();sent_at=stamp(self.now)
        opened=self.now+timedelta(seconds=190);self.now+=timedelta(seconds=300)
        self.repo.expire_due_jobs()
        self.assertEqual(self.repo.get_progression_event(job['progression_event_id'])['status'],'void')
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',sent_at,{},None)
        self.settle_draw(opened=stamp(opened),observed=stamp(self.now),triplet=(3,6,8))
        settlements=rows(self.repo.db_path,phase='settlement')
        self.assertEqual([r['payload']['status'] for r in settlements],['void','settled'])
        self.assertEqual(settlements[-1]['payload']['net_cents'],99)
        with self.repo._connect() as conn:
            self.assertEqual(audit.get_session(conn,self.session_id)['state'],'active')

    def test_dispatch_does_not_invent_refusal_for_unselected_rule(self):
        self.observed_rule();signal=self.signal()
        with self.repo._connect() as conn:
            audit.record_dispatch(conn,signal_id=signal['id'],result={'skipped_routes':[]},
                now=stamp(self.now),draw_clock=self.clock(),subscription_id=999,
                auto_trigger_context={'rule_id':999,'routes':[]})
        self.assertEqual(rows(self.repo.db_path,phase='admission'),[])

    def test_missing_actual_dispatch_clock_is_incomplete_instead_of_inferred(self):
        self.observed_rule();job=self.start()
        with self.repo._connect() as conn:
            conn.execute("DELETE FROM execution_observation_events WHERE phase='admission'")
            audit.record_dispatch(conn,signal_id=job['signal_id'],result={},now=stamp(self.now),draw_clock=None)
        facts=rows(self.repo.db_path,phase='admission')
        self.assertIsNone(facts[0]['payload']['feature_issue_no'])
        with self.repo._connect() as conn:
            self.assertEqual(audit.get_session(conn,self.session_id)['incomplete_reason'],'admission_cutoff_unavailable')


if __name__=='__main__':unittest.main()
