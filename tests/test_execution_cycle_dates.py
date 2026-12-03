"""Cycle closure retains the day that actually stopped, distinct from start day."""
import unittest
from datetime import datetime,timedelta,timezone

from tests.execution_runtime_fixture import ExecutionRuntimeFixture
from pc28touzhu.services.dispatch_service import dispatch_signal
from pc28touzhu.services.pc28_auto_settlement_service import _resolve_pending_win_streak_cycles
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule,stop_auto_trigger_rule_current_run


class ExecutionCycleDateTests(ExecutionRuntimeFixture):
    def test_roll_monetary_round_profit_closes_exact_cycle_and_waits_for_new_entry(self):
        self.v2(mode='win_streak_roll',metric='big_small',risk=dict(version=1,mode='round',
            round=dict(enabled=True,profit_target=20,loss_limit=100),day=dict(enabled=False),cooldown_issues=2))
        self.start();self.accept();self.now+=timedelta(seconds=120)
        self.settle_draw(opened=self.now.isoformat(),triplet=(3,6,8));_resolve_pending_win_streak_cycles(self.repo)
        first_run=self.session()['active_run_id']
        self.advance();signal=self.signal()
        dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        self.accept();self.now+=timedelta(seconds=120)
        self.settle_draw(opened=self.now.isoformat(),triplet=(3,6,8));_resolve_pending_win_streak_cycles(self.repo)
        state=self.repo.get_auto_trigger_cycle_state(rule_id=self.rid,subscription_id=self.sid,user_id=self.uid,route_id=self.route_id)
        self.assertEqual((state['status'],state['stop_reason']),('stopped','route_round_profit_target'))
        self.assertEqual(self.session()['status'],'waiting')
        self.advance(2);self.signal();self.assertEqual(self.evaluate()['summary']['triggered_count'],1)
        self.assertNotEqual(self.session()['active_run_id'],first_run)

    def test_route_round_money_stop_keeps_healthy_roll_sibling_running(self):
        self.v2(mode='win_streak_roll',metric='big_small',risk=dict(version=1,mode='round',
            round=dict(enabled=False),day=dict(enabled=False),cooldown_issues=0))
        target=self.repo.create_delivery_target_record(user_id=self.uid,executor_type='telegram_bot',
            target_key='round-sibling',target_name='round sibling',status='active')
        routes=[dict(id=self.route_id,delivery_target_id=self.target['id'],route_risk_mode='disabled',
                     subscription_risk_mode='override',subscription_risk_control=dict(enabled=True,profit_target=1)),
                dict(delivery_target_id=target['id'],route_risk_mode='disabled',subscription_risk_mode='disabled')]
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'routes':routes})['item']
        self.start();self.accept();self.now+=timedelta(seconds=120)
        self.settle_draw(opened=self.now.isoformat(),triplet=(3,6,8));_resolve_pending_win_streak_cycles(self.repo)
        state=self.repo.get_auto_trigger_cycle_state(rule_id=self.rid,subscription_id=self.sid,user_id=self.uid,route_id=self.route_id)
        self.assertEqual(state['stop_reason'],'route_round_profit_target')
        self.assertEqual(self.session()['status'],'running')
        self.advance();signal=self.signal();dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
        jobs=[job for job in self.repo.list_execution_jobs(user_id=self.uid) if job['signal_id']==signal['id']]
        self.assertEqual(len(jobs),1)
        self.assertNotEqual(jobs[0]['auto_trigger_route_id'],self.route_id)

    def test_route_day_stop_keeps_sibling_roll_running_and_dispatchable(self):
        self.v2(mode='win_streak_roll',risk=dict(version=1,mode='round',round=dict(enabled=False),
            day=dict(enabled=False),cooldown_issues=0))
        target=self.repo.create_delivery_target_record(user_id=self.uid,executor_type='telegram_bot',
            target_key='sibling-roll',target_name='sibling',status='active')
        routes=[dict(id=self.route_id,delivery_target_id=self.target['id'],route_risk_mode='override',
                     route_risk_control=dict(enabled=True,profit_target=1),subscription_risk_mode='disabled'),
                dict(delivery_target_id=target['id'],route_risk_mode='disabled',subscription_risk_mode='disabled')]
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'routes':routes})['item']
        self.start();self.accept();self.now+=timedelta(minutes=2)
        self.settle_draw(opened=self.now.isoformat(),triplet=(5,8,2));_resolve_pending_win_streak_cycles(self.repo)
        self.assertEqual(self.risk_day(self.day,route=True)['status'],'stopped')
        self.assertEqual(self.risk_day(self.day)['status'],'active')
        self.assertEqual(self.session()['status'],'running')
        self.advance();signal=self.signal()
        dispatch_signal(self.repo,signal['id'],subscription_id=self.sid,draw_clock=self.clock())
        next_jobs=[job for job in self.repo.list_execution_jobs(user_id=self.uid) if job['issue_no']==str(self.latest+1)]
        self.assertEqual(len(next_jobs),1)
        self.assertNotEqual(next_jobs[0]['auto_trigger_route_id'],self.route_id)

    def test_roll_day_stop_records_draw_day_and_resumes_only_after_that_day(self):
        self.v2(mode='win_streak_roll');self.before_midnight()
        self.settle_draw(opened='2026-12-02T16:00:30Z');_resolve_pending_win_streak_cycles(self.repo)
        session=self.session()
        self.assertEqual(session['status'],'day_closed')
        self.assertEqual(session.get('blocked_stat_date'),'2026-12-03')
        self.assertEqual(session['start_stat_date'],'2026-12-02')
        self.advance();self.signal();self.assertEqual(self.evaluate()['summary']['triggered_count'],0)
        self.now+=timedelta(days=1);self.advance();self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'],1)

    def test_late_yesterday_stop_allows_today_new_cycle_after_old_legs_complete(self):
        self.v2(mode='win_streak_roll');self.before_midnight();self.settle_draw()
        _resolve_pending_win_streak_cycles(self.repo)
        self.assertEqual(self.session().get('blocked_stat_date'),'2026-12-02')
        self.advance(2);self.signal();self.assertEqual(self.evaluate()['summary']['triggered_count'],1)

    def test_target_close_day_uses_completion_date_instead_of_start_date(self):
        self.v2(mode='win_streak_roll',target_streak=1,risk=dict(version=1,mode='round',round=dict(enabled=False),
            day=dict(enabled=False),cooldown_issues=0))
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload={'cycle_policy':dict(mode='rule',max_starts_per_day=3,max_starts_per_window=0,on_target='close_day',on_bust='close_day')})['item']
        self.before_midnight();self.settle_draw(opened='2026-12-02T16:00:30Z',triplet=(5,8,2))
        _resolve_pending_win_streak_cycles(self.repo)
        self.assertEqual(self.session().get('blocked_stat_date'),'2026-12-03')
        self.assertEqual(self.risk_day('2026-12-03')['status'],'stopped')

    def test_manual_stop_is_not_relabelled_or_reopened_by_a_late_result(self):
        self.v2(mode='win_streak_roll');self.now=datetime(2026,12,2,15,55,tzinfo=timezone.utc)
        self.start();self.accept()
        stop_auto_trigger_rule_current_run(self.repo,user_id=self.uid,rule_id=self.rid)
        before=self.session()
        self.now=datetime(2026,12,2,16,1,tzinfo=timezone.utc);self.settle_draw();_resolve_pending_win_streak_cycles(self.repo)
        after=self.session()
        self.assertEqual(after['status'],'blocked')
        self.assertEqual(after['stop_reason'],'manual_stop')
        self.now+=timedelta(days=1);self.advance();self.signal()
        self.assertEqual(self.evaluate()['summary']['triggered_count'],0)


if __name__=='__main__':unittest.main()
