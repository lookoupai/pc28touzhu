"""有限资金的可观察金额路径；不依赖数据库或发送流程。"""
from __future__ import annotations

import copy
import unittest

from pc28touzhu.domain.rule_lab_staking import (
    close_staking_round, initial_staking_runtime, normalize_staking_policy,
    plan_stake, reserve_stake, settle_stake, staking_view,
)
from pc28touzhu.services.dispatch_service import _build_stake_plan
from tests.test_rule_lab_risk import policy as risk_policy


class StakingDomainTests(unittest.TestCase):
    def policy(self, mode='martingale', *, base=1000, metric='big_small', **changes):
        data=dict(version=1,mode=mode,initial_capital=10000,max_stake=500 if metric=='combo' else 1000)
        if mode=='martingale':data.update(multiplier=2,max_steps=5,refund_action='hold',cap_action='stop_round')
        data.update(changes)
        return normalize_staking_policy(data,metric=metric,stake_cents=base,risk_policy=risk_policy())

    def plan(self,p,r,issue=1100,*,base=1000,starting=False,feature=None):
        return plan_stake(p,r,base_stake_cents=base,issue_no=str(issue),
            feature_issue_no=str(issue-1 if feature is None else feature),stat_date='2026-11-26',starting=starting)

    def transact(self,p,r,kind,net,issue=1100,*,base=1000,starting=False):
        plan=self.plan(p,r,issue,base=base,starting=starting)
        self.assertTrue(plan['allowed'],plan)
        held=reserve_stake(p,r,plan,round_no=1)
        return settle_stake(p,held['runtime'],held['context'],dict(status='settled',issue_no=str(issue),
            result_type=kind,net_cents=net,settled_at='2026-11-26T04:00:00Z'))

    def test_legacy_policy_remains_empty_and_new_inputs_are_strict(self):
        for value in (None,{}):
            self.assertEqual(normalize_staking_policy(value,metric='big_small',stake_cents=1,risk_policy={'mode':'legacy'}),{})
        self.assertEqual(initial_staking_runtime({}),{})
        for value in (False,[], '', {'mode':'fixed','initial_capital':1,'multiplier':2},
                      {'mode':'win_streak_roll','initial_capital':100,'roll_mode':'borrow'}, {'mode':'fixed','initial_capital':100,'version':True}):
            with self.subTest(value=value),self.assertRaises(ValueError):
                normalize_staking_policy(value,metric='big_small',stake_cents=100,risk_policy=risk_policy())
        with self.assertRaises(ValueError):normalize_staking_policy({'mode':'fixed','initial_capital':100},metric='big_small',stake_cents=100,risk_policy={'mode':'legacy'})

    def test_base_and_cap_follow_the_selected_play_without_silent_clipping(self):
        for metric,maximum in (('big_small',1000),('odd_even',1000),('combo',500)):
            p=normalize_staking_policy(dict(mode='fixed',initial_capital=10000),metric=metric,stake_cents=100,risk_policy=risk_policy())
            self.assertEqual(p['max_stake'],maximum)
            for base,cap in ((99,maximum),(int(maximum*100)+1,maximum),(100,maximum+.01),(200,1)):
                with self.subTest(metric=metric,base=base,cap=cap),self.assertRaises(ValueError):
                    self.policy('fixed',base=base,metric=metric,max_stake=cap)

    def test_refund_hold_and_reset_leave_money_unchanged(self):
        for action,step in (('hold',2),('reset',1)):
            p=self.policy(refund_action=action);r=initial_staking_runtime(p)
            r=self.transact(p,r,'miss',-1000,starting=True)['runtime']
            balance=r['balance_cents'];r=self.transact(p,r,'refund',0,1101)['runtime']
            self.assertEqual((r['balance_cents'],r['reserved_cents'],r['step']),(balance,0,step))
            self.assertEqual(r['step_counts'][:2],[1,1])

    def test_cap_occurs_only_after_losing_at_the_last_step(self):
        for action,next_step,reason in (('reset',1,''),('hold',2,''),('stop_round',1,'martingale_cap')):
            p=self.policy(max_steps=2,cap_action=action);r=initial_staking_runtime(p)
            r=self.transact(p,r,'miss',-1000,starting=True)['runtime']
            self.assertEqual((r['step'],r['cap_hits']),(2,0))
            result=self.transact(p,r,'miss',-2000,1101);r=result['runtime']
            self.assertEqual((r['step'],r['cap_hits'],r['max_step']),(next_step,1,2))
            self.assertEqual(result['strategy_close_reason'],reason)
            if reason:
                self.assertFalse(self.plan(p,r,1102,starting=True)['allowed'])
                self.assertTrue(self.plan(p,r,1103,starting=True)['allowed'])

    def test_one_step_cap_and_regular_risk_close_are_separate(self):
        p=self.policy(max_steps=1,cap_action='hold');r=initial_staking_runtime(p)
        result=self.transact(p,r,'miss',-1000,starting=True)
        self.assertEqual(result['runtime']['cap_hits'],1)
        r=close_staking_round(p,result['runtime'],round_summary={'settled_count':1,'net_cents':-1000},
            reason='round_loss_limit',issue_no='1100',stat_date='2026-11-26',action='wait_condition')
        self.assertTrue(self.plan(p,r,1101,starting=True)['allowed'],'普通风险闭轮必须保留旧重开语义')

    def test_stake_limit_precedes_funds_and_does_not_record_unplaced_step(self):
        p=self.policy(metric='combo',base=25600,initial_capital=256,max_stake=500,max_steps=20)
        r=self.transact(p,initial_staking_runtime(p),'miss',-25600,base=25600,starting=True)['runtime']
        denied=self.plan(p,r,1101,base=25600)
        self.assertEqual(denied['reason'],'stake_limit')
        self.assertEqual(denied['stake_cents'],0)
        self.assertEqual(denied['next_runtime']['step_counts'][:2],[1,0])
        self.assertEqual(denied['next_runtime']['max_stake_cents'],25600)
        self.assertEqual(denied['next_runtime']['stake_limit_stops'],1)

    def test_large_progression_is_bounded_before_json_money_is_produced(self):
        p=self.policy(max_steps=20,multiplier=10);r=initial_staking_runtime(p)
        r.update(state='active',step=20)
        denied=self.plan(p,r)
        self.assertFalse(denied['allowed']);self.assertEqual(denied['reason'],'stake_limit')
        self.assertEqual(denied['stake_cents'],0)
        self.assertEqual(len(denied['next_runtime']['step_counts']),20)

    def test_money_rounding_matches_real_stake_plan_at_float_boundaries(self):
        for base,multiplier,step in ((100,1.015,2),(101,1.5,2),(100,1.3333,3),(277,1.7,3)):
            p=self.policy(base=base,multiplier=multiplier,max_steps=20)
            r=initial_staking_runtime(p);r.update(state='active',step=step)
            amount=self.plan(p,r,base=base)['stake_cents']
            strategy={'version':2,'staking_policy':dict(mode='martingale',base_stake=base/100,multiplier=multiplier,max_steps=20,refund_action='hold',cap_action='hold')}
            production=_build_stake_plan(strategy,{'normalized_payload':{}},current_step=step)['amount']
            self.assertEqual(amount,round(production*100))
        self.assertEqual(self.plan(self.policy(base=100,multiplier=1.015),dict(initial_staking_runtime(self.policy(base=100,multiplier=1.015)),step=2,state='active'),base=100)['stake_cents'],101)

    def test_pending_blocks_second_reservation_and_skip_restores_its_money(self):
        p=self.policy();before=initial_staking_runtime(p);plan=self.plan(p,before,starting=True)
        held=reserve_stake(p,before,plan,round_no=1)
        self.assertEqual(self.plan(p,held['runtime'],1101)['reason'],'pending_settlement')
        with self.assertRaises(ValueError):reserve_stake(p,held['runtime'],plan,round_no=1)
        result=settle_stake(p,held['runtime'],held['context'],dict(status='skipped',issue_no='1100',result_type=None,net_cents=None))
        self.assertEqual(result['runtime'],before)
        with self.assertRaises(ValueError):settle_stake(p,result['runtime'],held['context'],dict(status='settled',issue_no='1100',result_type='refund',net_cents=0))

    def test_exhausted_state_is_terminal_and_counter_does_not_grow_per_period(self):
        p=self.policy(initial_capital=15);r=self.transact(p,initial_staking_runtime(p),'miss',-1000,starting=True)['runtime']
        stopped=self.plan(p,r,1101)['next_runtime']
        for issue in range(1102,1107):
            out=self.plan(p,stopped,issue,starting=True)
            self.assertFalse(out['allowed']);self.assertEqual(out['next_runtime'],stopped)
        self.assertEqual(stopped['insufficient_base_count'],1)

    def test_drawdown_uses_the_equity_peak_and_unsampled_ratios_are_null(self):
        p=self.policy('fixed',initial_capital=100,base=5000);r=initial_staking_runtime(p)
        view=staking_view(p,r,{'settled_count':0},{})
        self.assertIsNone(view['capital_return_percent']);self.assertEqual(view['balance_cents'],10000)
        r=self.transact(p,r,'hit',10000,base=5000,starting=True)['runtime']
        r=self.transact(p,r,'miss',-5000,1101,base=5000)['runtime']
        view=staking_view(p,r,{'settled_count':2},{})
        self.assertEqual(view['max_drawdown_cents'],5000);self.assertEqual(view['max_drawdown_percent'],25)
        self.assertEqual(view['capital_return_percent'],50)

    def test_pure_calls_leave_all_caller_values_unchanged(self):
        p=self.policy();r=initial_staking_runtime(p);before=copy.deepcopy((p,r))
        planned=self.plan(p,r,starting=True);held=reserve_stake(p,r,planned,round_no=1)
        frozen=copy.deepcopy((planned,held));self.transact(p,r,'refund',0,starting=True)
        self.assertEqual((p,r),before);self.assertEqual((planned,held),frozen)


if __name__=='__main__':unittest.main()
