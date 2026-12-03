"""Actual local dispatch and settlement paths for version-two regressions."""
from datetime import datetime, timezone
from unittest.mock import patch

from tests.lab_promotion_fixture import PromotionRuntimeFixture
from tests.test_execution_contract import V2
from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule
from pc28touzhu.services.platform_service import resolve_pending_pc28_progressions_from_draws


class ExecutionRuntimeFixture(PromotionRuntimeFixture):
    def setUp(self):
        super().setUp()
        timer=patch('pc28touzhu.services.platform_service._utc_now_iso',side_effect=lambda:self.now.isoformat())
        timer.start();self.addCleanup(timer.stop)

    def v2(self, *, mode='fixed', metric='big_small', risk=None, amount=10, **kwargs):
        self.promote(mode=mode,metric=metric,amount=amount,
            risk=risk or dict(version=1,mode='round',round=dict(enabled=False),
                              day=dict(enabled=True,loss_limit=1),cooldown_issues=0),**kwargs)
        control=dict(self.rule['daily_risk_control'],**V2)
        gate=dict(control.get('hit_rate_gate') or {})
        if not gate.get('enabled'):gate.pop('basis',None)
        control['hit_rate_gate']=gate
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload={'daily_risk_control':control})['item']
        return self.rule

    def two_leg(self, *, control=None):
        self.v2(mode='win_streak_roll',metric='combo',risk=dict(version=1,mode='round',round=dict(enabled=False),
            day=dict(enabled=False),cooldown_issues=0))
        route=dict(self.rule['routes'][0],staking_mode='override',staking_policy=dict(mode='win_streak_roll',
            structure='B',base_amount=10,main_share=.7,target_streak=3,roll_mode='chain',
            stop_policy=dict(on_target='close_day',on_bust='close_day',max_cycles_per_day=3)),
            subscription_risk_mode='disabled')
        payload={'routes':[route]}
        if control is not None:payload['daily_risk_control']=dict(self.rule['daily_risk_control'],**control)
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload=payload)['item']
        return self.rule

    def accept(self):
        for job in self.repo.list_execution_jobs(user_id=self.uid):
            if job['status']=='pending':
                self.repo.report_job_result(str(job['id']),'local-audit',1,'delivered','local-only',
                    self.now.isoformat(),{},None)

    def settle_draw(self, *, issue=None, opened='2026-12-02T15:59:00Z', observed=None, triplet=(2,4,6)):
        return resolve_pending_pc28_progressions_from_draws(self.repo,user_id=self.uid,
            draw_items=[dict(issue_no=issue or str(self.latest+1),observed_at=observed or self.now.isoformat(),
                draw_context=dict(triplet=list(triplet),open_time=opened))],draw_source='local-test')

    def risk_day(self, day, route=False):
        return self.repo.get_auto_trigger_risk_day(user_id=self.uid,rule_id=self.rid,
            route_id=self.route_id if route else 0,stat_date=day)

    def before_midnight(self):
        self.now=datetime(2026,12,2,15,55,tzinfo=timezone.utc)
        job=self.start();self.accept()
        self.now=datetime(2026,12,2,16,1,tzinfo=timezone.utc)
        return job
