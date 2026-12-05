"""配对API使用真实临时两库、来源、实验worker与自动执行链路。"""
import json
import sqlite3
from datetime import datetime,timedelta,timezone
from unittest.mock import patch

from pc28touzhu.api.app import PlatformApiApplication,build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME,build_session_cookie_value
from pc28touzhu.domain.rule_lab import normalize_batch_payload,build_experiments_from_conditions
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services import execution_observation as audit
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle,update_auto_trigger_rule_status,update_auto_trigger_rule
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.platform_service import resolve_pending_pc28_progressions_from_draws
from pc28touzhu.services.rule_lab_source import RuleLabSource
from tests.test_rule_lab_auto_trigger import PromotionFixture
from tests.test_rule_lab_source import SourceFixture,stamp
from tests.test_execution_contract import V2

PREFIX='/api/platform/rule-lab/execution-observations'


class ObservationApiTests(PromotionFixture):
    def setUp(self):
        super().setUp()
        self.now=datetime(2026,12,2,15,51,tzinfo=timezone.utc)
        self.opened=self.now-timedelta(seconds=60);self.latest=1000
        self.fixture=SourceFixture(self.root/'source.db')
        self.fixture.execute('UPDATE predictors SET id=15 WHERE id=1')
        self.source=RuleLabSource(self.fixture.path);self.service.source=self.source
        self.fixture.draw(1000,self.opened)
        self.fixture.prediction(1000,self.opened,predictor_id=15)
        self.fixture.prediction(1001,self.opened+timedelta(seconds=210),status='pending',
                                created=self.opened+timedelta(seconds=30),predictor_id=15)
        parent=self
        class Clock(datetime):
            @classmethod
            def now(cls,tz=None):return parent.now.astimezone(tz) if tz else parent.now.replace(tzinfo=None)
        for target,value in (
            ('pc28touzhu.services.execution_observation.datetime',Clock),
            ('pc28touzhu.domain.pc28_execution_issue.datetime',Clock),
            ('pc28touzhu.executor.db_repository._utc_now_iso',lambda:stamp(self.now)),
            ('pc28touzhu.services.platform_service._utc_now_iso',lambda:stamp(self.now)),
            ('pc28touzhu.services.dispatch_service._utc_now',lambda:self.now),
            ('pc28touzhu.services.dispatch_service._shanghai_today',lambda:self.now.astimezone(timezone(timedelta(hours=8))).date().isoformat()),
        ):
            p=patch(target,value);p.start();self.addCleanup(p.stop)
        for name,value in (('_UNPERSISTED_FAILURES',set()),('_PROCESS_UNHEALTHY',False)):
            p=patch.object(audit,name,value);p.start();self.addCleanup(p.stop)
        risk=dict(version=1,mode='round',round=dict(enabled=True,profit_target=10,loss_limit=10),
                  day=dict(enabled=True,profit_target=20,loss_limit=20),cooldown_issues=10,**V2)
        config=normalize_batch_payload(dict(name='配对live',mode='live',predictor_id=15,metric='big_small',
                                            stake_amount=1,risk_policy=risk),now=stamp(self.now))
        definitions=build_experiments_from_conditions('big_small',[{'type':'always'}],
                                                      settlement_rule_ids=['pc28_fullpay_netdisk_regular'])
        self.live=self.store.create_batch(self.uid,config,'来源15',definitions,now=stamp(self.now))
        self.live_eid=self.store.list_experiments(self.uid,self.live['id'])[0]['id']
        self.live_origin=dict(kind='experiment',batch_id=self.live['id'],experiment_id=self.live_eid)
        preview=self.service.preview_auto_trigger(self.uid,dict(origin=self.live_origin,current_execution_contract=True))
        draft=dict(preview['draft'],delivery_target_ids=[self.target['id']])
        preview=self.service.preview_auto_trigger(self.uid,dict(origin=self.live_origin,draft=draft,current_execution_contract=True))
        self.assertTrue(preview['can_create'],preview['blockers'])
        self.created=self.service.create_auto_trigger(self.uid,dict(origin=self.live_origin,draft=preview['draft'],
            preview_revision=preview['preview_revision'],request_id='live-rule',acknowledge_differences=True,current_execution_contract=True))
        self.rid=self.created['rule_id'];self.sid=self.created['subscription_id']
        self.route=self.repo.get_auto_trigger_rule(self.rid)['routes'][0]
        self.app=PlatformApiApplication(self.repo,'offline','fixture-secret',rule_lab_service=self.service)
        self.worker=RuleLabWorker(self.store,self.source,max_tick_seconds=5)

    def request(self,path=PREFIX,body=None,*,uid=None,anonymous=False,method=None,query=''):
        uid=self.uid if uid is None else uid
        headers={} if anonymous else {'HTTP_COOKIE':SESSION_COOKIE_NAME+'='+build_session_cookie_value(uid,'fixture-secret')}
        env=build_testing_environ(path,method=method or ('GET' if body is None else 'POST'),body=body,headers=headers,query=query)
        captured={}
        output=self.app(env,lambda status,headers:captured.update(status=int(status.split()[0]),headers=dict(headers)))
        chunks=list(output);raw=b''.join(chunks)
        captured.update(raw=raw,chunks=len(chunks),body=json.loads(raw) if raw and not path.endswith('.jsonl') else None)
        return captured

    def payload(self,**changes):
        return dict(batch_id=self.live['id'],experiment_id=self.live_eid,rule_id=self.rid,
                    duration_days=3,request_id='pair-one',**changes)

    def create_pair(self):
        result=self.request(body=self.payload())
        self.assertEqual(result['status'],201,result)
        return result['body']['session']

    def end_capture_before_latest_draw_available(self,session):
        end=audit.timestamp(stamp(self.opened+timedelta(seconds=5)))
        for context in (self.repo._connect(),self.store._connect(write=True)):
            with context as conn:conn.execute('UPDATE execution_observation_sessions SET ends_at=? WHERE id=?',(end,session['id']))
        return end

    def clock(self):
        return dict(latest_issue_no=str(self.latest),latest_open_time=stamp(self.opened),
                    fetched_at=stamp(self.now),stale=False,verified_pc28=True)

    def activate_business(self):
        self.store.set_batch_state(self.uid,self.live['id'],'running',now=stamp(self.now))
        update_auto_trigger_rule_status(self.repo,user_id=self.uid,rule_id=self.rid,status='active')

    def observe_period(self,index=0):
        issue=self.latest+1
        self.now=self.opened+timedelta(seconds=60)
        if issue!=1001:
            self.fixture.prediction(issue,self.opened+timedelta(seconds=210),status='pending',
                                    created=self.opened+timedelta(seconds=30),predictor_id=15)
        signal=self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',
            issue_no=str(issue),bet_type='big_small',bet_value='大',published_at=stamp(self.opened+timedelta(seconds=30)))
        self.worker.tick(now=stamp(self.now))
        run_auto_trigger_cycle(self.repo,user_id=self.uid,rule_id=self.rid,now=self.now,draw_clock=self.clock())
        dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        for job in self.repo.list_execution_jobs(user_id=self.uid,signal_id=signal['id']):
            if job['status']=='pending':self.repo.report_job_result(str(job['id']),'local-pair',1,'delivered','local-only',stamp(self.now),{},None)
        opened=self.opened+timedelta(seconds=210);balls=(3,6,8) if index%2==0 else (2,4,6)
        self.fixture.draw(issue,opened,balls)
        self.fixture.execute("UPDATE predictions SET status='settled',settled_at=? WHERE predictor_id=15 AND issue_no=?",
            ((opened+timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S'),str(issue)))
        self.now=opened+timedelta(seconds=30)
        self.worker.tick(now=stamp(self.now))
        resolve_pending_pc28_progressions_from_draws(self.repo,user_id=self.uid,
            draw_items=[dict(issue_no=str(issue),observed_at=stamp(self.now),
                draw_context=dict(triplet=list(balls),open_time=stamp(opened)))],draw_source='local-pair')
        self.latest=issue;self.opened=opened

    def test_default_off_and_create_keeps_business_paused_then_retry_is_idempotent(self):
        before=self.request()
        self.assertEqual(before['status'],200,before)
        self.assertFalse(before['body']['enabled']);self.assertEqual(before['body']['items'],[])
        session=self.create_pair()
        self.assertEqual(session['state'],'active')
        self.assertEqual(session['start_issue_no'],'1001')
        self.assertEqual(self.store.get_batch(self.uid,self.live['id'])['status'],'paused')
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid)['status'],'inactive')
        retry=self.request(body=self.payload())
        self.assertEqual(retry['status'],200,retry)
        self.assertEqual(retry['body']['session']['id'],session['id'])
        with self.repo._connect() as c, self.store._connect() as l:
            a=audit.get_session(c,session['id']);b=audit.get_session(l,session['id'])
            self.assertEqual((a['config_hash'],a['started_at'],a['ends_at']), (b['config_hash'],b['started_at'],b['ends_at']))

    def test_owner_methods_payload_and_duration_boundaries(self):
        self.assertEqual(self.request(anonymous=True)['status'],401)
        regular=self.repo.create_user_record(username='normal',role='user')['id']
        self.assertEqual(self.request(uid=regular)['status'],403)
        self.assertEqual(self.request(body=self.payload(),uid=self.other)['status'],404)
        for value in (0,8,True,1.5,'3'):
            payload=self.payload();payload['duration_days']=value
            self.assertEqual(self.request(body=payload)['status'],400)
        payload=self.payload();payload['user_id']=self.other
        self.assertEqual(self.request(body=payload)['status'],400)
        session=self.create_pair();url=PREFIX+'/'+session['id']
        self.assertEqual(self.request(url,uid=self.other)['status'],404)
        self.assertEqual(self.request(url,body={})['status'],405)
        self.assertEqual(self.request(url,query='limit=201')['status'],400)
        self.assertEqual(self.request(url+'/export.jsonl',uid=self.other)['status'],404)

    def test_existing_business_history_cannot_be_framed_as_zero_baseline(self):
        self.activate_business();self.observe_period()
        response=self.request(body=self.payload())
        self.assertEqual(response['status'],409,response)
        self.assertEqual(response['body']['code'],'initial_baseline_not_empty')
        with self.repo._connect() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0],0)

    def test_partial_prepare_retry_and_expiry_never_claim_complete_pair(self):
        original=audit.prepare_session
        def fail_lab(conn,**kwargs):
            if kwargs['side']=='lab':raise sqlite3.OperationalError('private-storage-detail')
            return original(conn,**kwargs)
        with patch.object(audit,'prepare_session',side_effect=fail_lab):
            failed=self.request(body=self.payload())
        self.assertEqual(failed['status'],503,failed)
        self.assertNotIn('private-storage-detail',str(failed))
        pending=self.request()['body']['items'][0]
        self.assertEqual(pending['state'],'pending')
        self.assertFalse(pending['paired'])
        self.now+=timedelta(seconds=1)
        retry=self.request(body=self.payload())
        self.assertEqual(retry['status'],200,retry)
        self.assertTrue(retry['body']['session']['paired'])
        self.assertEqual(retry['body']['session']['id'],pending['id'])

    def test_pending_pair_expiry_never_reactivates(self):
        original=audit.prepare_session
        def fail_lab(conn,**kwargs):
            if kwargs['side']=='lab':raise sqlite3.OperationalError('test')
            return original(conn,**kwargs)
        with patch.object(audit,'prepare_session',side_effect=fail_lab):self.assertEqual(self.request(body=self.payload())['status'],503)
        self.now+=timedelta(seconds=61)
        result=self.request(body=self.payload())
        self.assertEqual(result['status'],200,result)
        self.assertEqual(result['body']['session']['state'],'incomplete')
        self.assertFalse(result['body']['session']['enabled'])

    def test_configuration_changed_then_restored_remains_incomplete(self):
        session=self.create_pair();self.activate_business()
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'cooldown_issues':3})
        self.observe_period()
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'cooldown_issues':10})
        detail=self.request(PREFIX+'/'+session['id'])
        self.assertEqual(detail['status'],200,detail)
        self.assertEqual(detail['body']['comparison']['status'],'incomplete')
        self.assertIn('configuration_changed',detail['body']['comparison']['incomplete_reasons'])

    def test_source_identity_changed_then_restored_is_not_hidden(self):
        session=self.create_pair()
        with self.repo._connect() as c:
            original=c.execute('SELECT config_json FROM signal_sources WHERE id=?',(self.signal_source['id'],)).fetchone()[0]
            config=json.loads(original);config['fetch']['url']=config['fetch']['url'].replace('/15/','/16/')
            c.execute('UPDATE signal_sources SET config_json=? WHERE id=?',(json.dumps(config),self.signal_source['id']))
        self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no='1001',
            bet_type='big_small',bet_value='大',published_at=stamp(self.now))
        with self.repo._connect() as c:c.execute('UPDATE signal_sources SET config_json=? WHERE id=?',(original,self.signal_source['id']))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'incomplete')

    def test_missing_side_and_shared_missing_candidate_periods_never_pass(self):
        session=self.create_pair()
        self.fixture.draw(1001,self.opened+timedelta(seconds=210));self.now=self.opened+timedelta(seconds=250)
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'incomplete')
        self.assertIn('candidate_coverage_gap',detail['comparison']['incomplete_reasons'])
        with self.store._connect(write=True) as c:c.execute('DELETE FROM execution_observation_sessions WHERE id=?',(session['id'],))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'incomplete')
        self.assertFalse(detail['session']['paired'])

    def test_stop_is_idempotent_and_changes_only_observation(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        before=self.repo.get_auto_trigger_rule(self.rid)
        for _ in range(2):
            result=self.request(PREFIX+'/'+session['id']+'/stop',{})
            self.assertEqual(result['status'],200,result)
            self.assertEqual(result['body']['session']['state'],'stopped')
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid),before)
        self.assertEqual(self.store.get_batch(self.uid,self.live['id'])['status'],'running')

    def test_real_twelve_period_cross_midnight_pair_compares_via_api_and_streams_export(self):
        session=self.create_pair();self.activate_business()
        for index in range(12):self.observe_period(index)
        detail=self.request(PREFIX+'/'+session['id'],query='limit=5')
        self.assertEqual(detail['status'],200,detail)
        comparison=detail['body']['comparison']
        self.assertEqual(comparison['difference_count'],0,comparison)
        self.assertEqual(comparison['status'],'equal_so_far',comparison)
        self.assertEqual(comparison['lab_settled'],12)
        self.assertEqual(comparison['rule_settled'],12)
        self.assertTrue(comparison['financial_days_equal'])
        self.assertGreaterEqual(len(comparison['lab_days']),2)
        self.assertGreater(comparison['timing_difference_count'],0)
        self.assertEqual(len(detail['body']['items']),5)
        self.assertIsNotNone(detail['body']['next_cursor'])
        exported=self.request(PREFIX+'/'+session['id']+'/export.jsonl')
        self.assertEqual(exported['status'],200)
        self.assertGreater(exported['chunks'],3)
        data=[json.loads(line) for line in exported['raw'].splitlines()]
        self.assertEqual(data[0]['kind'],'metadata');self.assertEqual(data[-1]['kind'],'summary')
        self.assertTrue(any(row.get('kind')=='event' and row.get('side')=='lab' for row in data))
        self.assertTrue(any(row.get('kind')=='event' and row.get('side')=='rule' for row in data))
        self.assertNotIn(b'SECRET_SENTINEL',exported['raw'])
        self.assertNotIn(b'fixture-group',exported['raw'])
        self.assertEqual(comparison['acceptance_evidence'],'legacy_transport_only')

    def test_completed_window_can_be_equal_and_later_source_growth_does_not_extend_it(self):
        session=self.create_pair();self.activate_business()
        for index in range(4):self.observe_period(index)
        self.end_capture_before_latest_draw_available(session)
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'equal',detail['comparison'])
        self.assertTrue(detail['comparison']['complete'])
        self.assertFalse(detail['session']['enabled'])
        self.assertEqual(detail['session']['state'],'completed')
        self.assertFalse(self.request()['body']['items'][0]['enabled'])
        expected=detail['comparison']['expected_end_issue']
        self.fixture.draw(self.latest+1,self.opened+timedelta(seconds=210))
        self.now+=timedelta(hours=1)
        after=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(after['status'],'equal',after)
        self.assertEqual(after['expected_end_issue'],expected)

    def test_source_stall_cannot_prove_window_completion(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        self.now+=timedelta(days=3,minutes=1)
        result=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(result['comparison']['status'],'incomplete')
        self.assertIn('source_coverage_stale',result['comparison']['incomplete_reasons'])
        self.assertFalse(result['session']['enabled'])

    def test_source_draw_after_end_must_be_contiguous(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        # 1001已形成真实两侧事实，但末端来源被替换成1002，不能拿它证明连续覆盖。
        self.end_capture_before_latest_draw_available(session)
        self.fixture.execute("UPDATE lottery_draws SET issue_no='1002' WHERE issue_no='1001'")
        result=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(result['status'],'incomplete')
        self.assertIn('source_draw_gap',result['incomplete_reasons'])

    def test_acceptance_scope_comes_from_actual_target_protocol(self):
        with self.repo._connect() as conn:
            conn.execute('UPDATE delivery_targets SET betting_protocol_json=? WHERE id=?',
                         (json.dumps({'mode':'announcement','bot_id':123}),self.target['id']))
        session=self.create_pair();self.activate_business();self.observe_period()
        result=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(result['comparison']['acceptance_evidence'],'platform_receipt')
        self.assertEqual(result['comparison']['remote_acceptance_counts']['unknown'],1)
        self.assertEqual(result['comparison']['remote_acceptance_counts']['confirmed'],0)
        self.assertNotEqual(result['comparison']['status'],'equal')
        rule=result['items'][0]['rule']
        self.assertIsNotNone(rule['published_at'])
        self.assertIsNotNone(rule['source_observed_at'])

    def test_both_sides_missing_required_fields_never_become_equal(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        for context in (self.repo._connect(),self.store._connect(write=True)):
            with context as conn:
                for row in conn.execute("SELECT id,payload_json,phase FROM execution_observation_events WHERE phase IN ('admission','settlement')").fetchall():
                    payload=json.loads(row['payload_json'])
                    if row['phase']=='admission':payload.pop('stake_cents',None)
                    else:payload.pop('risk_day',None);payload.pop('stop_scope',None)
                    conn.execute('UPDATE execution_observation_events SET payload_json=? WHERE id=?',(json.dumps(payload),row['id']))
        result=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(result['status'],'incomplete')
        self.assertIn('admission_fields_missing',result['incomplete_reasons'])
        self.assertIn('settlement_fields_missing',result['incomplete_reasons'])
        self.assertIn('risk_day_evidence_missing',result['incomplete_reasons'])

    def test_audit_totals_must_match_original_daily_ledgers(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.store._connect(write=True) as conn:conn.execute('UPDATE lab_daily SET net_cents=net_cents+1 WHERE experiment_id=? AND settled_count>0',(self.live_eid,))
        with self.repo._connect() as conn:conn.execute('UPDATE auto_trigger_risk_days SET financial_net_cents=financial_net_cents+1 WHERE rule_id=? AND route_id=0',(self.rid,))
        result=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(result['status'],'incomplete')
        self.assertIn('lab_daily_evidence_mismatch',result['incomplete_reasons'])
        self.assertIn('rule_risk_ledger_mismatch',result['incomplete_reasons'])

    def test_direction_difference_is_visible_even_when_money_matches(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.repo._connect() as conn:
            row=conn.execute("SELECT id,payload_json FROM execution_observation_events WHERE phase='admission' AND json_extract(payload_json,'$.accepted')=1").fetchone()
            payload=json.loads(row['payload_json']);payload['bet_value']='小';payload['planned_legs'][0]['bet_value']='小'
            conn.execute('UPDATE execution_observation_events SET payload_json=? WHERE id=?',(json.dumps(payload),row['id']))
        result=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(result['status'],'different',result)
        self.assertEqual(result['first_difference']['issue_no'],'1001')
        self.assertIn('bet_value',result['first_difference']['fields'])

    def test_unsettled_final_candidate_is_incomplete(self):
        session=self.create_pair();self.activate_business()
        self.repo.create_signal_record(source_id=self.signal_source['id'],lottery_type='pc28',issue_no='1001',
            bet_type='big_small',bet_value='大',published_at=stamp(self.opened+timedelta(seconds=30)))
        self.worker.tick(now=stamp(self.now))
        run_auto_trigger_cycle(self.repo,user_id=self.uid,rule_id=self.rid,now=self.now,draw_clock=self.clock())
        self.fixture.draw(1001,self.opened+timedelta(seconds=210))
        self.opened+=timedelta(seconds=210);self.now=self.opened+timedelta(seconds=30)
        self.end_capture_before_latest_draw_available(session)
        result=self.request(PREFIX+'/'+session['id'])['body']['comparison']
        self.assertEqual(result['status'],'incomplete',result)
        self.assertGreater(result['unsettled_count'],0)
        self.assertIn('unsettled_at_window_end',result['incomplete_reasons'])

    def test_export_detects_evidence_deleted_while_streaming(self):
        from pc28touzhu.services.execution_observation_service import ExecutionObservationService
        session=self.create_pair();self.activate_business();self.observe_period()
        stream=iter(ExecutionObservationService(self.service).export(self.uid,session['id']))
        self.assertEqual(json.loads(next(stream))['kind'],'metadata')
        with self.store._connect(write=True) as conn:conn.execute('DELETE FROM execution_observation_events WHERE session_id=?',(session['id'],))
        end=json.loads(list(stream)[-1])
        self.assertEqual(end['comparison']['status'],'incomplete')
        self.assertIn('export_evidence_missing',end['comparison']['incomplete_reasons'])

    def test_one_side_recovers_collection_but_comparison_remains_incomplete(self):
        session=self.create_pair()
        with self.store._connect(write=True) as conn:
            audit.mark_incomplete(conn,session['id'],'capture_storage_error',now=stamp(self.now))
        self.activate_business();self.observe_period()
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertTrue(detail['session']['paired'])
        self.assertTrue(detail['session']['enabled'])
        self.assertEqual(detail['session']['state'],'incomplete')
        self.assertEqual(detail['comparison']['lab_settled'],1)
        self.assertEqual(detail['comparison']['rule_settled'],1)
        self.assertEqual(detail['comparison']['status'],'incomplete')
        self.assertIn('capture_storage_error',detail['comparison']['incomplete_reasons'])
        stopped=self.request(PREFIX+'/'+session['id']+'/stop',{})['body']['session']
        self.assertFalse(stopped['enabled'])
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid)['status'],'active')

    def test_old_failure_does_not_poison_new_session_created_after_failure(self):
        audit._remember_failure()
        self.now+=timedelta(seconds=1)
        self.opened+=timedelta(seconds=1)
        session=self.create_pair();self.activate_business();self.observe_period()
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'equal_so_far',detail)

    def test_configuration_drift_after_storage_gap_still_stops_that_side(self):
        session=self.create_pair()
        with self.repo._connect() as conn:
            audit.mark_incomplete(conn,session['id'],'capture_storage_error',now=stamp(self.now))
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'cooldown_issues':3})
        self.request(PREFIX+'/'+session['id'])
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'cooldown_issues':10})
        self.activate_business();self.observe_period()
        with self.repo._connect() as conn:
            row=audit.get_session(conn,session['id'])
            self.assertIsNotNone(row['stopped_at'])
            self.assertEqual(row['incomplete_reason'],'capture_storage_error')
            self.assertEqual(conn.execute("SELECT count(*) FROM execution_observation_events WHERE session_id=? AND phase='admission'",(session['id'],)).fetchone()[0],0)

    def test_missing_acceptance_is_unknown_evidence_not_a_rejected_bet(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.store._connect(write=True) as conn:
            conn.execute("DELETE FROM execution_observation_events WHERE session_id=? AND phase IN ('admission','settlement')",(session['id'],))
        result=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(result['comparison']['status'],'incomplete')
        self.assertEqual(result['comparison']['difference_count'],0)
        self.assertIsNone(result['items'][0]['lab']['accepted'])
        self.assertIn('admission_evidence_missing',result['items'][0]['incomplete_reasons'])
        self.assertEqual(result['comparison']['evidence_gap_count'],1)

    def test_pending_refusal_and_later_day_stop_are_separate_facts(self):
        session=self.create_pair()
        with self.store._connect(write=True) as lab,self.repo._connect() as rule:
            for conn in (lab,rule):
                audit.append_event(conn,session_id=session['id'],event_key='admission:wait',issue_no='1001',phase='admission',
                    observed_at=stamp(self.now),occurred_at=stamp(self.now),payload=dict(metric='big_small',accepted=False,
                        reason='risk_scope_pending_settlement',decision_at=stamp(self.now),feature_issue_no='1000',
                        risk_day=dict(stat_date='2026-12-02',net_cents=-1900,stop_reason='')))
                audit.append_event(conn,session_id=session['id'],event_key='candidate:daystop',issue_no='1001',phase='candidate',
                    observed_at=stamp(self.now+timedelta(seconds=20)),occurred_at=stamp(self.now+timedelta(seconds=20)),
                    payload=dict(metric='big_small',reason='daily_risk_stopped',condition_evaluated=False,
                        decision_at=stamp(self.now+timedelta(seconds=20)),feature_issue_no='1000',
                        risk_day=dict(stat_date='2026-12-02',net_cents=-2000,stop_reason='day_loss_limit')))
        self.fixture.draw(1001,self.opened+timedelta(seconds=210));self.now=self.opened+timedelta(seconds=250)
        detail=self.request(PREFIX+'/'+session['id'])['body']
        for side in ('lab','rule'):
            fact=detail['items'][0][side]
            self.assertFalse(fact['accepted'])
            self.assertEqual(fact['decision_reason'],'risk_scope_pending_settlement')
            self.assertEqual(fact['decision_risk_day']['net_cents'],-1900)
            self.assertEqual(fact['final_reason'],'daily_risk_stopped')
            self.assertEqual(fact['stop_reason'],'day_loss_limit')
            self.assertEqual(fact['risk_day']['net_cents'],-2000)
        self.assertEqual(detail['comparison']['difference_count'],0)

    def test_latest_status_does_not_overwrite_accepted_decision_or_settlement(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.repo._connect() as conn:
            audit.append_event(conn,session_id=session['id'],event_key='candidate:later-daystop',issue_no='1001',phase='candidate',
                observed_at=stamp(self.now),occurred_at=stamp(self.now),payload=dict(metric='big_small',
                    reason='daily_risk_stopped',condition_evaluated=False,decision_at=stamp(self.now),feature_issue_no='1001',
                    risk_day=dict(stat_date='2026-12-02',net_cents=-2000,stop_reason='day_loss_limit')))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        fact=detail['items'][0]['rule']
        self.assertTrue(fact['accepted']);self.assertEqual(fact['net_cents'],99)
        self.assertEqual(fact['stop_reason'],'')
        self.assertEqual(fact['decision_reason'],'execution_admitted')
        self.assertEqual(fact['final_reason'],'settled')
        self.assertEqual(detail['comparison']['difference_count'],0)

    def test_missing_one_sided_amount_does_not_invent_zero_amount_difference(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.store._connect(write=True) as conn:
            row=conn.execute("SELECT id,payload_json FROM execution_observation_events WHERE phase='admission'").fetchone()
            payload=json.loads(row['payload_json']);payload.pop('stake_cents')
            conn.execute('UPDATE execution_observation_events SET payload_json=? WHERE id=?',(json.dumps(payload),row['id']))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'incomplete')
        self.assertNotIn('stake_cents',detail['items'][0]['differences'])

    def test_actual_opposing_acceptance_is_still_a_business_difference(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.store._connect(write=True) as conn:
            conn.execute("DELETE FROM execution_observation_events WHERE phase='settlement'")
            row=conn.execute("SELECT id,payload_json FROM execution_observation_events WHERE phase='admission'").fetchone()
            payload=json.loads(row['payload_json']);payload.update(accepted=False,reason='day_loss_limit')
            conn.execute('UPDATE execution_observation_events SET payload_json=? WHERE id=?',(json.dumps(payload),row['id']))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['difference_count'],1)
        self.assertIn('accepted',detail['items'][0]['differences'])

    def test_known_financial_difference_survives_unrelated_missing_field(self):
        session=self.create_pair();self.activate_business();self.observe_period()
        with self.store._connect(write=True) as conn:
            row=conn.execute("SELECT id,payload_json FROM execution_observation_events WHERE phase='settlement'").fetchone()
            payload=json.loads(row['payload_json']);payload['net_cents']=98;payload.pop('draw_open_at')
            conn.execute('UPDATE execution_observation_events SET payload_json=? WHERE id=?',(json.dumps(payload),row['id']))
        detail=self.request(PREFIX+'/'+session['id'])['body']
        self.assertEqual(detail['comparison']['status'],'incomplete')
        self.assertEqual(detail['comparison']['difference_count'],1)
        self.assertIn('net_cents',detail['items'][0]['differences'])
        self.assertIn('settlement_fields_missing',detail['items'][0]['incomplete_reasons'])


if __name__=='__main__':
    import unittest
    unittest.main()
