"""独立试跑截止只约束新增执行，不妨碍已发送回执和结算。"""
import json
import sqlite3
from datetime import datetime,timedelta,timezone
from unittest.mock import patch

from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services import execution_observation as audit
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.platform_service import resolve_pending_pc28_progressions_from_draws
from tests.test_execution_observation_api import ObservationApiTests,PREFIX
from tests.test_rule_lab_source import stamp


class ObservationTrialTests(ObservationApiTests):
    # 仅复用fixture，不重复运行父类整套API测试。
    def setUp(self):
        super().setUp()
        parent=self
        class Clock(datetime):
            @classmethod
            def now(cls,tz=None):return parent.now.astimezone(tz) if tz else parent.now.replace(tzinfo=None)
        timer=patch('pc28touzhu.executor.db_repository.datetime',Clock);timer.start();self.addCleanup(timer.stop)

    def set_trial(self,session,seconds=60,**kwargs):
        return self.request(PREFIX+'/'+session['id']+'/trial',{'run_until':stamp(self.now+timedelta(seconds=seconds))},**kwargs)

    def start_job(self):
        self.activate_business()
        signal=self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no=str(self.latest+1),
            bet_type='big_small',bet_value='大',published_at=stamp(self.now))
        result=run_auto_trigger_cycle(self.repo,user_id=self.uid,rule_id=self.rid,now=self.now,draw_clock=self.clock())
        self.assertEqual(result['summary']['triggered_count'],1,result)
        return self.repo.list_execution_jobs(user_id=self.uid,signal_id=signal['id'])[0]

    def test_trial_defaults_absent_then_sets_without_starting_business(self):
        session=self.create_pair()
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertIsNone(detail['session'].get('trial'))
        response=self.set_trial(session,3*86400)
        self.assertEqual(response['status'],200,response)
        self.assertEqual(response['body']['session']['trial']['run_until'],audit.timestamp(stamp(self.now+timedelta(days=3))))
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid)['status'],'inactive')
        self.assertEqual(self.store.get_batch(self.uid,self.live['id'])['status'],'paused')
        with self.repo._connect() as conn:self.assertEqual(conn.execute('SELECT COUNT(*) FROM execution_jobs').fetchone()[0],0)

    def test_trial_owner_and_duration_validation(self):
        session=self.create_pair();path=PREFIX+'/'+session['id']+'/trial'
        self.assertEqual(self.set_trial(session,uid=self.other)['status'],404)
        for until in (None,'2026-12-02T15:00:00',stamp(self.now),stamp(self.now+timedelta(days=8))):
            response=self.request(path,{'run_until':until})
            self.assertEqual(response['status'],400,response)
        self.assertEqual(self.request(path,{'run_until':stamp(self.now+timedelta(days=1)),'enabled':False})['status'],400)

    def test_exact_retry_after_deadline_reports_saved_expired_lease(self):
        session=self.create_pair();until=stamp(self.now+timedelta(seconds=1))
        path=PREFIX+'/'+session['id']+'/trial'
        self.assertEqual(self.request(path,{'run_until':until})['status'],200)
        self.now+=timedelta(seconds=2)
        retry=self.request(path,{'run_until':until})
        self.assertEqual(retry['status'],200,retry)
        self.assertTrue(retry['body']['session']['trial']['expired'])
        self.assertEqual(retry['body']['session']['trial']['run_until'],audit.timestamp(until))

    def test_expired_lease_blocks_continuing_dispatch_without_new_job(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session,180)['status'],200)
        self.activate_business();self.observe_period()
        self.now=self.opened+timedelta(seconds=60)
        signal=self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no=str(self.latest+1),bet_type='big_small',bet_value='大',published_at=stamp(self.now))
        result=dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        self.assertEqual(result['created_count'],0,result)
        self.assertIn('trial_expired',{r['reason'] for r in result['skipped_routes']})

    def test_pending_legacy_executor_cannot_pull_after_deadline(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session,10)['status'],200)
        job=self.start_job();self.now+=timedelta(seconds=11)
        self.assertEqual(self.repo.claim_ready_jobs('legacy-executor'),[])

    def test_lease_survives_capture_stop_and_session_cleanup(self):
        session=self.create_pair();response=self.set_trial(session)
        self.assertEqual(response['status'],200,response)
        self.request(PREFIX+'/'+session['id']+'/stop',{})
        with self.repo._connect() as conn:
            conn.execute('DELETE FROM execution_observation_sessions WHERE id=?',(session['id'],))
        self.now+=timedelta(seconds=61)
        recreated=DatabaseRepository(self.repo.db_path)
        verdict=recreated.execution_admission(user_id=self.uid,rule_id=self.rid,route_id=self.route['id'],
            subscription_id=self.sid,issue_no='1001',decision_at=self.now)
        self.assertFalse(verdict['allowed']);self.assertEqual(verdict['reason'],'trial_expired')

    def test_expiry_prevents_new_round_and_direct_admission(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session)['status'],200)
        self.activate_business();self.now+=timedelta(seconds=61)
        self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no='1001',
            bet_type='big_small',bet_value='大',published_at=stamp(self.now))
        result=run_auto_trigger_cycle(self.repo,user_id=self.uid,rule_id=self.rid,now=self.now,draw_clock=self.clock())
        self.assertEqual(result['summary']['triggered_count'],0)
        self.assertEqual(result['rules'][0]['reason'],'trial_expired')
        with self.repo._connect() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM auto_trigger_rule_runs WHERE rule_id=?',(self.rid,)).fetchone()[0],0)
        verdict=self.repo.execution_admission(user_id=self.uid,rule_id=self.rid,route_id=self.route['id'],subscription_id=self.sid,issue_no='1001',decision_at=self.now)
        self.assertEqual(verdict['reason'],'trial_expired')

    def test_expired_lease_blocks_legacy_version_fallback_and_pending_pull(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session)['status'],200)
        job=self.start_job();self.now+=timedelta(seconds=61)
        with self.repo._connect() as conn:
            raw=json.loads(conn.execute('SELECT daily_risk_control_json FROM auto_trigger_rules WHERE id=?',(self.rid,)).fetchone()[0])
            for key in ('execution_contract_version','stat_date_basis','admission_date_basis'):raw.pop(key,None)
            conn.execute('UPDATE auto_trigger_rules SET daily_risk_control_json=? WHERE id=?',(json.dumps(raw),self.rid))
            conn.execute('UPDATE subscription_progression_events SET execution_contract_version=1 WHERE id=?',(job['progression_event_id'],))
        verdict=self.repo.execution_admission(user_id=self.uid,rule_id=self.rid,route_id=self.route['id'],subscription_id=self.sid,issue_no='1001',decision_at=self.now)
        self.assertEqual(verdict['reason'],'trial_expired')
        self.assertEqual(self.repo.pull_ready_jobs('local-trial'),[])

    def test_expiry_blocks_claim_and_final_send_authorization(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session)['status'],200)
        job=self.start_job()
        self.repo.upsert_executor_heartbeat(executor_id='trial-executor',version='test',capabilities={'betting_acceptance_v1':True},status='online',last_seen_at=stamp(self.now))
        claim=self.repo.claim_ready_jobs('trial-executor',10)[0]
        self.now+=timedelta(seconds=61)
        self.assertEqual(self.repo.claim_ready_jobs('trial-executor',10),[])
        self.assertFalse(self.repo.validate_execution_claim(job['id'],'trial-executor',claim['attempt_token'])['allowed'])

    def test_authorization_after_deadline_with_unexpired_claim_is_denied(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session,10)['status'],200)
        job=self.start_job();self.repo.upsert_executor_heartbeat(executor_id='trial-executor',version='test',capabilities={'betting_acceptance_v1':True},status='online',last_seen_at=stamp(self.now))
        claim=self.repo.claim_ready_jobs('trial-executor',10)[0]
        self.now+=timedelta(seconds=11)
        self.assertFalse(self.repo.validate_execution_claim(job['id'],'trial-executor',claim['attempt_token'])['allowed'])

    def test_sent_before_deadline_can_report_and_settle_after_deadline(self):
        session=self.create_pair();self.assertEqual(self.set_trial(session,10)['status'],200)
        job=self.start_job();sent_at=stamp(self.now)
        self.repo.report_job_result(str(job['id']),'trial',1,'unconfirmed',None,sent_at,{},None)
        self.now=self.opened+timedelta(seconds=240)
        self.repo.report_job_result(str(job['id']),'trial',2,'delivered','local-only',sent_at,{},None)
        result=resolve_pending_pc28_progressions_from_draws(self.repo,user_id=self.uid,
            draw_items=[dict(issue_no='1001',observed_at=stamp(self.now),draw_context=dict(triplet=[3,6,8],open_time=stamp(self.opened+timedelta(seconds=210))))],draw_source='local-trial')
        self.assertEqual(result['summary']['resolved_count'],1,result)
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(event['status'],'settled');self.assertEqual(event['net_delta'],.99)

    def test_no_lease_allows_original_execution_and_continuation(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        self.now=self.opened+timedelta(seconds=60)
        signal=self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no=str(self.latest+1),bet_type='big_small',bet_value='大',published_at=stamp(self.now))
        result=dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        self.assertEqual(result['created_count'],1,result)


# unittest会继承父类测试；本文件仅运行独立lease案例。
for _name in tuple(name for name in ObservationApiTests.__dict__ if name.startswith('test_')):
    if _name not in ObservationTrialTests.__dict__:setattr(ObservationTrialTests,_name,None)
del ObservationApiTests


if __name__=='__main__':
    import unittest
    unittest.main()
