"""Version-two daily stops and unresolved exposure are checked at actual dispatch."""
import unittest
from unittest.mock import patch
from datetime import timedelta

from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule, resume_auto_trigger_rule_day
from pc28touzhu.services.platform_service import resolve_subscription_progression


class ExecutionAdmissionTests(ExecutionRuntimeFixture):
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
