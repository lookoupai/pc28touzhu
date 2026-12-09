"""Finite chase segments close on profit or the loss cap, with paired fixed stakes."""
import copy
import unittest

from pc28touzhu.domain.rule_lab import settle_bet
from pc28touzhu.domain.rule_lab_staking import (
    normalize_staking_policy,initial_staking_runtime,plan_stake,reserve_stake,
    settle_stake,close_staking_round,staking_view,
)
from pc28touzhu.domain.settlement_rules import build_settlement_snapshot
from pc28touzhu.domain.rule_lab_staking_preview import staking_diagnostics
from tests.test_rule_lab_staking_roll import natural_risk
from tests import test_rule_lab_staking_worker as worker_fixture


def chase_policy(mode='martingale', *, layers=3, metric='big_small', **changes):
    raw=dict(version=2,mode=mode,initial_capital=1000,max_stake=500,
             chase=dict(max_losses=layers),entry=dict(enabled=False))
    if mode=='martingale':raw.update(multiplier=2,max_steps=layers,refund_action='hold',cap_action='stop_round')
    raw.update(changes)
    return normalize_staking_policy(raw,metric=metric,stake_cents=100 if metric=='kill_group' else 300,risk_policy=natural_risk())


class ChaseDomainTests(unittest.TestCase):
    def policy(self,*args,**kwargs):
        try:return chase_policy(*args,**kwargs)
        except ValueError as exc:self.fail('Finite chase policy must be supported: '+str(exc))

    def transact(self,policy,runtime,kind,*,index=0,net=None,metric='big_small',balls=None):
        issue=str(1100+index);base=100 if metric=='kill_group' else 300
        plan=plan_stake(policy,runtime,base_stake_cents=base,issue_no=issue,
            feature_issue_no=str(int(issue)-1),stat_date='2026-11-26',starting=False)
        self.assertTrue(plan['allowed'],plan)
        held=reserve_stake(policy,runtime,plan,round_no=1)
        if metric=='kill_group':
            snapshot=build_settlement_snapshot(rule_source='subscription_fixed',settlement_rule_id='pc28_high_regular',fallback_profit_ratio=1,resolved_from='rule_lab')
            outcome=settle_bet(snapshot,metric,'小双',plan['stake_cents'],balls)
        else:outcome=dict(result_type=kind,net_cents=net if net is not None else -plan['stake_cents'] if kind=='miss' else 0 if kind=='refund' else plan['stake_cents'])
        result=settle_stake(policy,held['runtime'],held['context'],dict(outcome,status='settled',issue_no=issue,settled_at='2026-11-26T04:00:00Z'))
        return result,plan

    def test_single_period_profit_closes_both_fixed_and_martingale_segments(self):
        for mode in ('fixed','martingale'):
            with self.subTest(mode=mode):
                p=self.policy(mode);r=initial_staking_runtime(p)
                for index in range(2):r=self.transact(p,r,'miss',index=index)[0]['runtime']
                result,_=self.transact(p,r,'hit',index=2,net=100)
                self.assertEqual(result['strategy_close_reason'],'chase_profit')
                self.assertEqual(result['after_close_action'],'wait_condition')
                # Closing on this period's profit is explicit, even if the
                # segment as a whole has not recovered its preceding losses.
                self.assertLess(result['runtime']['balance_cents'],100000)

    def test_loss_cap_and_layer_counts_match_between_paired_policies(self):
        for mode,amounts in [('fixed',[300,300,300]),('martingale',[300,600,1200])]:
            with self.subTest(mode=mode):
                p=self.policy(mode);r=initial_staking_runtime(p);placed=[]
                for index in range(3):
                    result,plan=self.transact(p,r,'miss',index=index);r=result['runtime'];placed.append(plan['stake_cents'])
                    self.assertEqual(result['strategy_close_reason'],'' if index<2 else 'chase_loss_cap')
                self.assertEqual(placed,amounts)
                self.assertEqual(r['step_counts'][:4],[1,1,1,0]);self.assertEqual(r['cap_hits'],1)

    def test_refund_holds_layer_and_does_not_consume_loss_cap(self):
        p=self.policy();r=initial_staking_runtime(p)
        r=self.transact(p,r,'miss')[0]['runtime']
        result,_=self.transact(p,r,'refund',index=1)
        self.assertEqual(result['runtime']['step'],2)
        self.assertEqual(result['strategy_close_reason'],'')
        r=result['runtime']
        for index in (2,3):result,_=self.transact(p,r,'miss',index=index);r=result['runtime']
        self.assertEqual(result['strategy_close_reason'],'chase_loss_cap')
        self.assertEqual(r['step_counts'][:3],[1,2,1])

    def test_partial_group_refund_is_a_loss_for_both_amount_modes(self):
        for mode in ('fixed','martingale'):
            p=self.policy(mode,metric='kill_group');r=initial_staking_runtime(p)
            result,_=self.transact(p,r,'miss',metric='kill_group',balls=[1,3,9])
            self.assertEqual(result['runtime']['balance_cents'],99800)
            self.assertEqual(result['runtime']['step'],2)
            self.assertEqual(result['strategy_close_reason'],'')

    def test_profit_close_requires_fresh_evidence_and_counts_once(self):
        p=self.policy();result,_=self.transact(p,initial_staking_runtime(p),'hit')
        r=close_staking_round(p,result['runtime'],round_summary=dict(settled_count=1,net_cents=300),
            reason='chase_profit',issue_no='1100',stat_date='2026-11-26',action='wait_condition')
        self.assertEqual(r['stop_counts'],{'chase_profit':1})
        plan=lambda feature:plan_stake(p,r,base_stake_cents=300,issue_no='1101',feature_issue_no=feature,stat_date='2026-11-26',starting=True)
        self.assertEqual(plan('1100')['reason'],'waiting_new_evidence')
        self.assertTrue(plan('1101')['allowed'])
        view=staking_view(p,r,{'settled_count':1,'stake_cents':300},{})
        self.assertEqual(view['chase'],{'max_losses':3})

    def test_invalid_or_conflicting_chase_policies_are_rejected(self):
        # A successful valid policy prevents an unknown-field rejection from
        # making all negative cases pass accidentally.
        self.policy()
        for changes in (dict(version=1),dict(chase={}),dict(chase={'max_losses':True}),
                        dict(chase={'max_losses':21}),dict(chase={'max_losses':2}),
                        dict(chase={'max_losses':3,'extra':1}),dict(refund_action='reset'),
                        dict(cap_action='hold'),dict(multiplier=2.5)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):chase_policy(**changes)
        with self.assertRaises(ValueError):chase_policy('win_streak_roll')

    def test_fixed_preview_reaches_matching_segment_cap(self):
        p=self.policy('fixed',layers=4)
        snapshot=build_settlement_snapshot(rule_source='subscription_fixed',settlement_rule_id='pc28_high_regular',fallback_profit_ratio=1,resolved_from='rule_lab')
        view=staking_diagnostics(p,risk_policy=natural_risk(),base_stake_cents=300,metric='big_small',snapshot=snapshot)
        self.assertEqual(view['sequence_loss_cents'],1200)
        self.assertEqual(view['requested_stakes_cents'],[300]*4)
        self.assertEqual(view['paths'][0]['stop_reason'],'chase_loss_cap')


class ChaseWorkerTests(unittest.TestCase):
    setUp=worker_fixture.FundedWorkerTests.setUp
    draws=worker_fixture.FundedWorkerTests.draws
    finish=worker_fixture.FundedWorkerTests.finish
    trace=worker_fixture.FundedWorkerTests.trace
    batch=worker_fixture.FundedWorkerTests.batch

    def test_real_replay_pairs_entry_and_exit_periods_with_different_stakes(self):
        self.draws([False,False,True,True,False,False,False,True,True])
        ids=[];results=[]
        for mode in ('fixed','martingale'):
            try:p=chase_policy(mode)
            except ValueError as exc:self.fail('Finite chase policy must be supported: '+str(exc))
            bid=self.batch(funded=p,risk=natural_risk(),base=3);ids.append(bid);results.append(self.finish(bid,page_size=1))
        fixed,martingale=[self.trace(bid) for bid in ids]
        self.assertEqual([(v[0],v[2]) for v in fixed],[(v[0],v[2]) for v in martingale])
        self.assertEqual([v[0] for v in fixed],['1100','1101','1102','1104','1105','1106','1108'])
        self.assertEqual([v[1] for v in martingale],[300,600,1200,300,600,1200,300])
        for result in results:self.assertEqual(result['staking']['stop_counts'],{'chase_profit':2,'chase_loss_cap':1})


if __name__=='__main__':unittest.main()
