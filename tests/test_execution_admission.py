"""Version-two daily stops and unresolved exposure are checked at actual dispatch."""
import unittest
from unittest.mock import patch
from datetime import timedelta

from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule, resume_auto_trigger_rule_day
from pc28touzhu.services.platform_service import resolve_subscription_progression
from pc28touzhu.services.dispatch_service import dispatch_signal


class ExecutionAdmissionTests(ExecutionRuntimeFixture):
    def test_late_delivered_expired_bet_enters_financial_day_once(self):
        self.v2()
        job=self.start();sent_at=self.now.isoformat()
        self.now+=timedelta(minutes=5)
        self.repo.expire_due_jobs()
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(event['status'],'void')
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',sent_at,{},None)
        self.assertEqual(self.repo.get_progression_event(event['id'])['status'],'placed')
        result=self.settle_draw(opened=(self.now-timedelta(minutes=1)).isoformat())
        self.assertEqual(result['summary']['resolved_count'],1)
        day=self.risk_day(self.day)
        self.assertEqual((day['net_cents'],day['financial_net_cents'],day['financial_miss_count']),(-1000,-1000,1))
        self.assertEqual(day['status'],'stopped')
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',sent_at,{},None)
        self.settle_draw(opened=(self.now-timedelta(minutes=1)).isoformat())
        self.assertEqual(self.risk_day(self.day),day)

    def test_late_group_leg_replaces_prior_financial_result_without_unstopping_day(self):
        self.two_leg(control=dict(enabled=True,loss_limit=1,profit_target=100))
        self.start();sent_at=self.now.isoformat()
        jobs=self.repo.list_execution_jobs(user_id=self.uid)
        events={job['id']:self.repo.get_progression_event(job['progression_event_id']) for job in jobs}
        main=next(job for job in jobs if events[job['id']]['result_context']['leg']['bet_type']=='odd_even')
        aux=next(job for job in jobs if job['id']!=main['id'])
        # Exercise separate acceptance callbacks for a sealed two-leg period.
        with self.repo._connect() as conn:
            conn.execute('UPDATE execution_jobs SET send_with_job_id=NULL WHERE progression_event_id IN (?,?)',
                (main['progression_event_id'],aux['progression_event_id']))
        self.repo.report_job_result(str(aux['id']),'local-audit',1,'delivered','aux-only',sent_at,{},None)
        self.now+=timedelta(minutes=5)
        self.repo.expire_due_jobs()
        opened=(self.now-timedelta(minutes=1)).isoformat()
        self.settle_draw(opened=opened,triplet=(1,2,4))
        before=self.risk_day(self.day)
        self.assertEqual((before['financial_net_cents'],before['financial_miss_count'],before['status']),(-300,1,'stopped'))
        self.repo.report_job_result(str(main['id']),'local-audit',1,'delivered','main-late',sent_at,{},None)
        waiting=self.risk_day(self.day)
        self.assertEqual((waiting['net_cents'],waiting['financial_net_cents'],waiting['financial_miss_count']),(-300,0,0))
        self.assertEqual(waiting['status'],'stopped')
        self.settle_draw(opened=opened,triplet=(1,2,4))
        day=self.risk_day(self.day)
        self.assertEqual((day['net_cents'],day['financial_net_cents'],day['financial_hit_count'],day['financial_miss_count']),
            (393,393,1,0))
        self.assertEqual(day['status'],'stopped')
        self.repo.report_job_result(str(main['id']),'local-audit',1,'delivered','main-late',sent_at,{},None)
        self.settle_draw(opened=opened,triplet=(1,2,4))
        self.assertEqual(self.risk_day(self.day),day)

    def test_late_delivered_bet_preserves_manual_stop(self):
        from pc28touzhu.services.auto_trigger_service import stop_auto_trigger_rule_current_run
        self.v2()
        job=self.start();sent_at=self.now.isoformat()
        self.now+=timedelta(minutes=5);self.repo.expire_due_jobs()
        stop_auto_trigger_rule_current_run(self.repo,user_id=self.uid,rule_id=self.rid)
        run_id=self.repo.get_progression_event(job['progression_event_id'])['auto_trigger_rule_run_id']
        self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','late',sent_at,{},None)
        self.settle_draw(opened=(self.now-timedelta(minutes=1)).isoformat())
        run=self.repo.get_auto_trigger_rule_run(run_id)
        self.assertEqual((run['status'],run['stop_reason']),('stopped','manual_stop'))
        self.assertEqual(self.risk_day(self.day)['financial_miss_count'],1)

    def _assert_one_trigger_per_financial_round(self,mode,triplets):
        self.v2(mode=mode,risk=dict(version=1,mode='round',round=dict(enabled=True,profit_target=20,loss_limit=100),
            day=dict(enabled=False),cooldown_issues=2))
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload={'conditions':[{'type':'always','metric':'big_small'}]})['item']
        entered=[];amounts=[]
        for index,balls in enumerate(triplets):
            if index:self.advance()
            signal=self.signal();entered.append(self.evaluate()['summary']['triggered_count'])
            dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
            jobs=[job for job in self.repo.list_execution_jobs(user_id=self.uid) if job['signal_id']==signal['id']]
            self.assertEqual(len(jobs),1,dict(index=index,entered=entered))
            amounts.append(jobs[0]['stake_plan']['amount'])
            self.accept();self.now+=timedelta(seconds=120)
            self.settle_draw(opened=self.now.isoformat(),triplet=balls)
        self.assertEqual(entered,[1]+[0]*(len(triplets)-1),'A continuing runtime must not refresh entry/cooldown')
        self.advance();signal=self.signal();restarted=self.evaluate()
        self.assertEqual(restarted['summary']['triggered_count'],1,restarted)
        jobs=[job for job in self.repo.list_execution_jobs(user_id=self.uid) if job['signal_id']==signal['id']]
        self.assertEqual(len(jobs),1)
        self.assertEqual(jobs[0]['stake_plan']['amount'],10)
        with self.repo._connect() as c:
            triggers=c.execute("SELECT COUNT(*) FROM auto_trigger_events WHERE rule_id=? AND status='triggered'",(self.rid,)).fetchone()[0]
        self.assertEqual(triggers,2)
        return amounts

    def test_fixed_active_runtime_is_not_retriggered_after_settled_period(self):
        self._assert_one_trigger_per_financial_round('fixed',[(3,6,8)]*3)

    def test_direct_active_runtime_continues_without_another_trigger(self):
        self.v2(risk=dict(version=1,mode='round',round=dict(enabled=False),day=dict(enabled=False),cooldown_issues=0))
        # The editor retains removed routes as inactive audit rows. Construct the
        # valid legacy direct configuration before any execution exists instead.
        with self.repo._connect() as conn:
            conn.execute('DELETE FROM auto_trigger_rule_routes WHERE rule_id=?',(self.rid,))
        first=self.start();self.accept();self.now+=timedelta(seconds=120)
        self.settle_draw(opened=self.now.isoformat(),triplet=(3,6,8))
        self.advance();signal=self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'],0)
        dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        jobs=self.repo.list_execution_jobs(user_id=self.uid,signal_id=signal['id'])
        self.assertEqual(len(jobs),1)
        original=self.repo.get_progression_event(first['progression_event_id'])
        following=self.repo.get_progression_event(jobs[0]['progression_event_id'])
        self.assertEqual(following['auto_trigger_runtime_run_id'],original['auto_trigger_runtime_run_id'])

    def test_martingale_active_runtime_does_not_refresh_cooldown_before_round_closure(self):
        amounts=self._assert_one_trigger_per_financial_round('martingale',[(2,2,2),(3,6,8),(3,6,8),(9,9,9),(3,6,8)])
        self.assertEqual(amounts,[10,20,10,10,10])

    def test_same_trigger_batch_admits_both_subscriptions_and_freezes_batch_proof(self):
        self.v2()
        strategy=self.repo.get_subscription(self.sid)['strategy_v2']
        second=self.repo.create_subscription_record(user_id=self.uid,source_id=self.signal_source['id'],
            strategy=strategy,status='active')
        self.repo.set_subscription_launch_mode(subscription_id=second['id'],user_id=self.uid,mode='automatic')
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload={'subscription_ids':[self.sid,second['id']]})['item']
        self.signal();outcome=self.evaluate()
        self.assertEqual(outcome['summary']['triggered_count'],2,outcome)
        jobs=self.repo.list_execution_jobs(user_id=self.uid)
        events=[self.repo.get_progression_event(job['progression_event_id']) for job in jobs]
        self.assertEqual(len(events),2)
        self.assertTrue(events[0]['execution_snapshot'].get('dispatch_batch_id'))
        self.assertEqual(events[0]['execution_snapshot']['dispatch_batch_id'],events[1]['execution_snapshot']['dispatch_batch_id'])
        self.assertNotEqual(events[0]['auto_trigger_rule_run_id'],events[1]['auto_trigger_rule_run_id'])
        with self.repo._connect() as conn:
            self.assertTrue(self.repo._delivery_still_allowed(conn,[jobs[0]['id']]))
            self.assertTrue(self.repo._delivery_still_allowed(conn,[jobs[1]['id']]))

    def test_same_issue_without_the_original_dispatch_parent_stays_blocked(self):
        self.v2();job=self.start()
        event=self.repo.get_progression_event(job['progression_event_id'])
        verdict=self.repo.execution_admission(user_id=self.uid,rule_id=self.rid,subscription_id=self.sid,
            route_id=self.route_id,issue_no=event['issue_no'],decision_at=self.now)
        self.assertFalse(verdict['allowed'])
        self.assertEqual(verdict['reason'],'risk_scope_pending_settlement')

    def test_explicit_resume_rechecks_new_threshold_and_leaves_closed_run_closed(self):
        self.v2();job=self.before_midnight();self.settle_draw()
        with self.assertRaises(ValueError):
            resume_auto_trigger_rule_day(self.repo,user_id=self.uid,rule_id=self.rid,stat_date='2026-12-02')
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={
            'daily_risk_control':dict(self.rule['daily_risk_control'],loss_limit=1000)})['item']
        result=resume_auto_trigger_rule_day(self.repo,user_id=self.uid,rule_id=self.rid,stat_date='2026-12-02')
        self.assertTrue(result['resumed'])
        self.assertEqual(self.risk_day('2026-12-02')['status'],'active')
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(self.repo.get_auto_trigger_rule_run(event['auto_trigger_rule_run_id'])['status'],'stopped')

    def test_executor_rechecks_today_stop_for_a_queued_yesterday_job(self):
        self.v2(risk=dict(version=1,mode='round',round=dict(enabled=False),day=dict(enabled=True,loss_limit=20),cooldown_issues=0))
        self.now=self.now.replace(hour=15,minute=59)
        job=self.start();event=self.repo.get_progression_event(job['progression_event_id'])
        self.now+=timedelta(minutes=1)
        with self.repo._connect() as conn:
            conn.execute("UPDATE execution_jobs SET status='sending',claim_token='local-token',claim_executor='audit',claim_until='2099-01-01T00:00:00Z',expire_at='2099-01-01T00:00:00Z' WHERE id=?",(job['id'],))
        with patch('pc28touzhu.executor.db_repository.trusted_issue_enabled',return_value=False):
            self.assertTrue(self.repo.validate_execution_claim(job['id'],'audit','local-token')['allowed'])
            # A lower risk threshold can become binding after the claim without
            # a settlement hook first closing the run; the final gate must read it.
            with self.repo._connect() as conn:
                conn.execute('''INSERT INTO auto_trigger_risk_days(user_id,rule_id,route_id,contract_version,stat_date,
                    net_cents,financial_net_cents,created_at,updated_at) VALUES(?,?,0,2,?,-2000,-2000,?,?)''',
                    (self.uid,self.rid,self.day,self.now.isoformat(),self.now.isoformat()))
            self.assertFalse(self.repo.validate_execution_claim(job['id'],'audit','local-token')['allowed'])
        after=self.repo.get_progression_event(event['id'])
        self.assertEqual(after['admission_stat_date'],'2026-12-02')
        self.assertEqual(after['execution_permission']['admission_stat_date'],'2026-12-03')

    def test_global_risk_waits_for_previous_issue_in_another_subscription(self):
        self.v2();self.start();self.accept()
        strategy=self.repo.get_subscription(self.sid)['strategy_v2']
        second=self.repo.create_subscription_record(user_id=self.uid,source_id=self.signal_source['id'],
            strategy=strategy,status='active')
        self.repo.set_subscription_launch_mode(subscription_id=second['id'],user_id=self.uid,mode='automatic')
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload={'subscription_ids':[self.sid,second['id']]})['item']
        self.advance();self.signal();outcome=self.evaluate()
        self.assertEqual(outcome['summary']['triggered_count'],0,outcome)
        self.assertFalse(any(job['subscription_id']==second['id'] for job in self.repo.list_execution_jobs(user_id=self.uid)))

    def test_today_stop_blocks_new_round_even_when_old_round_started_yesterday(self):
        self.v2();self.before_midnight();self.settle_draw(opened='2026-12-02T16:00:30Z')
        self.assertEqual(self.risk_day('2026-12-03')['status'],'stopped')
        self.advance();self.signal()
        outcome=self.evaluate()
        self.assertEqual(outcome['summary']['triggered_count'],0,outcome)
        self.assertEqual(len(self.repo.list_execution_jobs(user_id=self.uid)),1)

    def test_route_stop_does_not_stop_the_sibling_route_parent(self):
        self.v2(risk=dict(version=1,mode='round',round=dict(enabled=False),day=dict(enabled=False),cooldown_issues=0))
        target=self.repo.create_delivery_target_record(user_id=self.uid,executor_type='telegram_bot',
            target_key='second-local',target_name='second',status='active')
        routes=[dict(id=self.route_id,delivery_target_id=self.target['id'],route_risk_mode='override',
                     route_risk_control=dict(enabled=True,loss_limit=1),subscription_risk_mode='disabled'),
                dict(delivery_target_id=target['id'],route_risk_mode='disabled',subscription_risk_mode='disabled')]
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'routes':routes})['item']
        self.now=self.now.replace(hour=15,minute=55);self.start();self.accept()
        jobs=self.repo.list_execution_jobs(user_id=self.uid)
        first=next(job for job in jobs if job['auto_trigger_route_id']==self.route_id)
        second=next(job for job in jobs if job['auto_trigger_route_id']!=self.route_id)
        event=self.repo.get_progression_event(first['progression_event_id'])
        self.now+=timedelta(minutes=2)
        resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sid,
            payload=dict(progression_event_id=event['id'],observed_at=self.now.isoformat(),
                         draw_context=dict(triplet=[2,4,6],open_time=self.now.isoformat())))
        parent=self.repo.get_auto_trigger_rule_run(event['auto_trigger_rule_run_id'])
        self.assertEqual(parent['status'],'active')
        sibling=self.repo.get_progression_event(second['progression_event_id'])
        with self.repo._connect() as conn:
            state=conn.execute('SELECT status FROM auto_trigger_route_subscription_runtime_runs WHERE id=?',
                               (sibling['auto_trigger_runtime_run_id'],)).fetchone()[0]
        self.assertEqual(state,'active')

    def test_dispatch_seals_all_roll_legs_before_acceptance(self):
        self.two_leg();job=self.start()
        events=[self.repo.get_progression_event(j['progression_event_id']) for j in self.repo.list_execution_jobs(user_id=self.uid)]
        self.assertEqual(len(events),2)
        self.assertTrue(all(event['risk_group_id'] for event in events))
        self.assertEqual(len({event['risk_group_id'] for event in events}),1)

    def test_pending_unsent_event_cannot_be_manually_settled_as_accepted(self):
        self.v2();job=self.start();before=self.repo.get_progression_event(job['progression_event_id'])
        self.now+=timedelta(minutes=1)
        result=resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sid,
            payload=dict(progression_event_id=before['id'],observed_at=self.now.isoformat(),
                         draw_context=dict(triplet=[2,4,6],open_time=self.now.isoformat())))
        self.assertTrue(result['progression'].get('waiting'))
        self.assertEqual(self.repo.get_progression_event(before['id']),before)


if __name__=='__main__':unittest.main()
