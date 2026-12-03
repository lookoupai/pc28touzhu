"""Real version-two settlement must use the draw date before any money writes."""
import copy
import unittest

from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from datetime import timedelta
from pc28touzhu.services.platform_service import resolve_subscription_progression
from tests.test_execution_risk_ledger import ExecutionLedgerFixture


class ExecutionSettlementDateTests(ExecutionRuntimeFixture):
    def test_two_leg_period_does_not_stop_on_temporary_first_leg_profit(self):
        self.two_leg(control=dict(enabled=True,profit_target=5,loss_limit=100))
        self.start();self.accept();self.now+=timedelta(minutes=2)
        events=[self.repo.get_progression_event(job['progression_event_id']) for job in self.repo.list_execution_jobs(user_id=self.uid)]
        self.assertEqual(len(events),2)
        main=next(event for event in events if event['result_context']['leg']['bet_type']=='odd_even')
        aux=next(event for event in events if event['id']!=main['id'])
        # B = 单7 + 大双3. A small odd draw wins the main leg and loses the auxiliary.
        payload=dict(observed_at=self.now.isoformat(),draw_context=dict(triplet=[1,2,4],open_time=self.now.isoformat()))
        resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sid,
            payload=dict(payload,progression_event_id=main['id']))
        self.assertGreater(self.risk_day(self.day)['net_cents'],500)
        self.assertEqual(self.risk_day(self.day)['status'],'active')
        self.assertEqual(self.risk_day(self.day)['financial_settled_count'],0)
        resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sid,
            payload=dict(payload,progression_event_id=aux['id']))
        self.assertLess(self.risk_day(self.day)['net_cents'],500)
        self.assertEqual(self.risk_day(self.day)['status'],'active')
        self.assertEqual(self.risk_day(self.day)['financial_settled_count'],1)

    def test_delayed_processing_posts_and_stops_the_draw_day(self):
        self.v2();job=self.before_midnight()
        result=self.settle_draw()
        self.assertEqual(result['summary']['resolved_count'],1)
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(event['net_delta'],-10)
        self.assertEqual(event['accounting_stat_date'],'2026-12-02')
        self.assertEqual(self.risk_day('2026-12-02')['net_cents'],-1000)
        self.assertEqual(self.risk_day('2026-12-02')['status'],'stopped')
        self.assertEqual(self.risk_day('2026-12-03')['net_cents'],0)
        self.assertEqual(self.repo.get_auto_trigger_rule_daily_stat(user_id=self.uid,rule_id=self.rid,
            stat_date='2026-12-02')['settled_event_count'],0)

    def test_missing_draw_time_keeps_the_accepted_event_and_money_unchanged(self):
        self.v2();job=self.before_midnight()
        before=copy.deepcopy(self.repo.get_progression_event(job['progression_event_id']))
        self.settle_draw(opened=None)
        self.assertEqual(self.repo.get_progression_event(job['progression_event_id']),before)
        self.assertEqual(self.risk_day('2026-12-03')['settled_event_count'],0)

    def test_unavailable_or_naive_draw_time_cannot_post(self):
        self.v2();job=self.before_midnight()
        before=copy.deepcopy(self.repo.get_progression_event(job['progression_event_id']))
        for changes in ({'observed':'2026-12-02T16:02:00Z'}, {'opened':'2026-12-02T23:59:00'}):
            with self.subTest(changes=changes):
                result=self.settle_draw(**changes)
                self.assertEqual(result['summary']['resolved_count'],0)
                self.assertEqual(self.repo.get_progression_event(job['progression_event_id']),before)

    def test_repeated_result_does_not_change_frozen_visibility_or_money(self):
        self.v2();job=self.before_midnight();self.settle_draw()
        before=copy.deepcopy(self.repo.get_progression_event(job['progression_event_id']))
        self.now=self.now.replace(minute=2)
        self.settle_draw()
        self.assertEqual(self.repo.get_progression_event(job['progression_event_id']),before)
        self.assertEqual(self.risk_day('2026-12-02')['financial_miss_count'],1)

    def test_settlement_uses_frozen_event_contract_after_rule_control_edit(self):
        self.v2();job=self.before_midnight()
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule
        control=dict(self.rule['daily_risk_control'],loss_limit=1000)
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'daily_risk_control':control})
        self.settle_draw()
        self.assertEqual(self.risk_day('2026-12-02')['status'],'stopped')
        self.assertEqual(self.repo.get_progression_event(job['progression_event_id'])['accounting_stat_date'],'2026-12-02')


class ExecutionNoRouteSettlementTests(ExecutionLedgerFixture):
    def accepted_event(self):
        self.rule=self.repo.create_auto_trigger_rule_record(user_id=self.uid,name='direct automatic',
            subscription_ids=[self.sub['id']],daily_risk_control=self.control)
        self.rid=self.rule['id']
        self.run=self.repo.ensure_auto_trigger_rule_run(user_id=self.uid,rule_id=self.rid,subscription_id=self.sub['id'],
            stat_date='2026-12-02',started_issue_no='4000000')
        event=self.event(route=False)
        job=self.repo.create_execution_job_record(user_id=self.uid,signal_id=event['signal_id'],
            subscription_id=self.sub['id'],progression_event_id=event['id'],delivery_target_id=self.target['id'],
            executor_type='telegram_group',idempotency_key='local-direct',planned_message_text='大10',stake_plan={},
            execute_after=self.now,expire_at='2026-12-02T15:57:00Z')['job']
        self.repo.report_job_result(str(job['id']),'local',1,'delivered','local-only',self.now,{},None)
        return self.repo.get_progression_event(event['id'])

    def test_no_route_cross_day_uses_original_direct_runtime_and_new_ledger(self):
        event=self.accepted_event();self.now='2026-12-02T16:01:00Z'
        result=resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sub['id'],payload={
            'progression_event_id':event['id'],'observed_at':self.now,
            'draw_context':{'triplet':[2,4,6],'open_time':'2026-12-02T15:59:00Z'}})
        self.assertFalse(result['progression'].get('waiting'))
        self.assertEqual(result['progression']['state']['current_step'],1)
        day=self.repo.get_auto_trigger_risk_day(user_id=self.uid,rule_id=self.rid,stat_date='2026-12-02')
        self.assertEqual(day['net_cents'],-1000)
        with self.repo._connect() as conn:
            runtime=dict(conn.execute('SELECT * FROM subscription_runtime_runs WHERE id=?',(event['auto_trigger_runtime_run_id'],)).fetchone())
        self.assertEqual(runtime['net_profit'],-10)

    def test_late_old_direct_result_does_not_change_new_runtime_balance(self):
        event=self.accepted_event()
        with self.repo._connect() as conn:
            conn.execute("UPDATE subscription_runtime_runs SET status='closed',ended_at=? WHERE id=?",(self.now,event['auto_trigger_runtime_run_id']))
        self.now='2026-12-02T16:01:00Z'
        newer=self.event(issue='4000002',route=False)
        resolve_subscription_progression(self.repo,user_id=self.uid,subscription_id=self.sub['id'],payload={
            'progression_event_id':event['id'],'observed_at':self.now,
            'draw_context':{'triplet':[2,4,6],'open_time':'2026-12-02T15:59:00Z'}})
        with self.repo._connect() as conn:
            runtime=dict(conn.execute('SELECT * FROM subscription_runtime_runs WHERE id=?',(newer['auto_trigger_runtime_run_id'],)).fetchone())
        self.assertNotEqual(runtime['id'],event['auto_trigger_runtime_run_id'])
        self.assertEqual(runtime['net_profit'],0)


if __name__=='__main__':unittest.main()
