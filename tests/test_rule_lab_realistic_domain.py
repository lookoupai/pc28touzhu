"""Finite account v2: independent cash examples and actual execution parity."""
import copy
import unittest
from datetime import datetime, timedelta
from pc28touzhu.domain.rule_lab import normalize_batch_payload,build_experiments
from pc28touzhu.domain.rule_lab_staking import normalize_staking_policy,initial_staking_runtime,plan_stake,prepare_staking_day,reserve_stake,settle_stake
from pc28touzhu.services.dispatch_service import _build_stake_plan
from tests.test_rule_lab_staking_roll import natural_risk,rollover
from tests import test_rule_lab_staking_worker as worker_fixture
from tests.test_rule_lab_source import UTC,stamp

def v2(mode='win_streak_roll',**changes):
    p=dict(version=2,mode=mode,initial_capital=1000,max_stake=1000)
    if mode=='win_streak_roll':p.update(target_streak=3,roll_mode='chain',on_target='wait_condition',on_bust='wait_condition',cycle_funding={'mode':'fixed'},day_transition='carry')
    p.update(changes);return p

class RealisticDomainTests(unittest.TestCase):
    def normalize(self,p,base=1000):
        return normalize_staking_policy(p,metric='big_small',stake_cents=base,risk_policy=natural_risk())

    def test_natural_exit_is_explicitly_scoped_to_funded_version_two(self):
        for mode in ('fixed','martingale','win_streak_roll'):
            self.assertEqual(self.normalize(v2(mode))['version'],2)
        for p in (None,{},dict(mode='fixed',version=1,initial_capital=1000)):
            with self.assertRaises(ValueError):
                normalize_batch_payload(dict(name='old',mode='live',predictor_id=1,metric='big_small',risk_policy=natural_risk(),staking_policy=p),now='2026-11-29T00:00:00Z')

    def test_allocation_is_integer_cents_and_cannot_create_buying_power(self):
        p=self.normalize(v2(cycle_funding=dict(mode='equity_percent',percent=0.01),initial_capital=10))
        planned=plan_stake(p,initial_staking_runtime(p),base_stake_cents=1000,issue_no='1',feature_issue_no='0',stat_date='2026-11-26',starting=True)
        self.assertFalse(planned['allowed']);self.assertEqual(planned['reason'],'insufficient_allocation')
        self.assertEqual(planned['next_runtime']['balance_cents'],1000)
        self.assertEqual(planned['next_runtime']['roll_balance_cents'],0)

    def test_martingale_amounts_match_real_dispatch_rounding(self):
        p=self.normalize(v2('martingale',multiplier=1.6,max_steps=8,cap_action='reset'),base=1011)
        state=initial_staking_runtime(p)
        strategy={'version':2,'staking_policy':{'mode':'martingale','base_stake':10.11,'multiplier':1.6,'max_steps':8,'cap_action':'reset','refund_action':'hold'}}
        for step in range(1,9):
            state['step']=step
            planned=plan_stake(p,state,base_stake_cents=1011,issue_no=str(step+100),feature_issue_no=str(step+99),stat_date='2026-11-26',starting=False)
            actual=_build_stake_plan(strategy,{'bet_type':'big_small','bet_value':'大','normalized_payload':{}},current_step=step)
            self.assertEqual(planned['stake_cents'],round(actual['amount']*100))

    def test_v2_fields_are_strict_and_cannot_change_v1_semantics(self):
        for change in (dict(cycle_funding={'mode':'equity_percent','percent':True}),dict(cycle_funding={'mode':'equity_percent','percent':101}),dict(cycle_funding={'mode':'fixed','percent':10}),dict(day_transition='top_up'),dict(version=True)):
            with self.subTest(change=change),self.assertRaises(ValueError):self.normalize(v2(**change))
        with self.assertRaises(ValueError):self.normalize(dict(rollover(),cycle_funding={'mode':'fixed'}))

    def test_midnight_cannot_discard_a_pending_stake(self):
        p=self.normalize(v2(day_transition='restart'));state=initial_staking_runtime(p)
        state.update(cycle_start_day='2026-11-26',reserved_cents=1000,roll_balance_cents=1000)
        risk={'active_round':{'round_no':1}}
        result=prepare_staking_day(p,state,risk,stat_date='2026-11-27',issue_no='101',at='2026-11-26T16:01:00Z',pending_count=1)
        self.assertIsNone(result['closed_round']);self.assertEqual(result['runtime'],state)
        self.assertEqual(result['runtime']['balance_cents'],100000)

    def test_roll_cash_and_gate_progress_match_actual_execution_kernel(self):
        from pc28touzhu.domain.win_streak_roll import create_cycle_state,build_period_plan,settle_period
        from pc28touzhu.domain.rule_lab import settle_bet
        # The actual execution engine is used with daily closing, so no hidden
        # refill path can enter this isolated per-cycle parity check.
        for roll_mode in ('chain','all_in'):
            for rule in ('pc28_netdisk_regular','pc28_high_regular'):
                p=self.normalize(v2(roll_mode=roll_mode,target_streak=3))
                actual_policy=dict(base_amount=10,target_streak=3,structure='single_play',play_type='big_small',selection_mode='follow',
                    roll_mode=roll_mode,stop_policy=dict(on_target='close_day',on_bust='close_day'))
                actual=create_cycle_state(actual_policy,stat_date='2026-11-26')
                simulated=initial_staking_runtime(p)
                snapshot=next(e['settlement_snapshot'] for e in build_experiments('big_small') if e['settlement_rule_id']==rule)
                signal=dict(lottery_type='pc28',bet_type='big_small',bet_value='大')
                for index,balls in enumerate(((3,6,8),(4,4,8),(2,6,9),(1,2,3))):
                    issue=str(1100+index)
                    planned=plan_stake(p,simulated,base_stake_cents=1000,issue_no=issue,feature_issue_no=str(1099+index),stat_date='2026-11-26',starting=index==0)
                    real_plan=build_period_plan(actual_policy,actual,signal)
                    self.assertEqual(planned['stake_cents'],round(real_plan['stake_total']*100))
                    reserved=reserve_stake(p,simulated,planned,round_no=1)
                    out=settle_bet(snapshot,'big_small','大',planned['stake_cents'],list(balls))
                    simulated=settle_stake(p,reserved['runtime'],reserved['context'],dict(out,status='settled',issue_no=issue))['runtime']
                    real=settle_period(actual_policy,actual,{'triplet':list(balls)},signal=signal,settlement_rule_id=rule);actual=real['state']
                    self.assertEqual(out['net_cents'],round(real['net_pnl']*100))
                    self.assertEqual(simulated['roll_balance_cents'],round(actual['balance']*100))
                    self.assertEqual(simulated['win_streak'],actual['win_streak'])
                    self.assertEqual(simulated['balance_cents']-99000,simulated['roll_balance_cents'])
                    if simulated['roll_close_fact']:break

class RealisticWorkerTests(unittest.TestCase):
    setUp=worker_fixture.FundedWorkerTests.setUp
    batch=worker_fixture.FundedWorkerTests.batch
    draws=worker_fixture.FundedWorkerTests.draws
    finish=worker_fixture.FundedWorkerTests.finish
    trace=worker_fixture.FundedWorkerTests.trace

    def test_equity_percentage_recalculates_only_at_new_round(self):
        self.draws([True,True]);p=v2(target_streak=1,on_target='new_cycle',cycle_funding=dict(mode='equity_percent',percent=10))
        bid=self.batch(funded=p,risk=natural_risk());e=self.finish(bid)
        self.assertEqual([r[1] for r in self.trace(bid)],[10000,10900])
        self.assertEqual(e['staking']['balance_cents'],120858)
        self.assertEqual(e['staking']['roll_success'],2)

    def test_whole_equity_allocation_lost_once_never_refills(self):
        self.draws([False,True,True]);p=v2(on_bust='new_cycle',cycle_funding=dict(mode='equity_percent',percent=100),roll_mode='all_in')
        bid=self.batch(funded=p,risk=natural_risk());e=self.finish(bid)
        self.assertEqual([r[1] for r in self.trace(bid)],[100000])
        self.assertEqual(e['staking']['balance_cents'],0);self.assertEqual(e['staking']['state'],'exhausted')

    def test_no_money_guard_allows_bounded_martingale_cycle_reset(self):
        self.draws([False,False,False,True]);p=v2('martingale',max_steps=3,cap_action='reset')
        bid=self.batch(funded=p,risk=natural_risk());e=self.finish(bid)
        self.assertEqual([r[1] for r in self.trace(bid)],[1000,2000,4000,1000])
        self.assertEqual(e['staking']['balance_cents'],93998)
        self.assertEqual(e['staking']['cap_hits'],1)

    def test_day_restart_closes_existing_round_without_resetting_total_equity(self):
        self.opened=datetime(2026,11,26,15,58,tzinfo=UTC)
        self.draws([True,True,True]);self.now='2026-11-28T00:00:00Z'
        amounts={}
        for transition in ('carry','restart'):
            cfg=normalize_batch_payload(dict(name=transition,mode='backtest',predictor_id=1,metric='big_small',stake_amount=10,start_date='2026-11-26',end_date='2026-11-27',risk_policy=natural_risk(),staking_policy=v2(day_transition=transition)),now=self.now)
            b=self.store.create_batch(1,cfg,'source',build_experiments('big_small')[:1],now=self.now)
            self.store.set_batch_state(1,b['id'],'running',now=self.now);e=self.finish(b['id'],page_size=1)
            amounts[transition]=[r[1] for r in self.trace(b['id'])]
            self.assertEqual(e['staking']['balance_cents'],100000+round(e['net_profit']*100))
            if transition=='restart':self.assertEqual(e['staking']['stop_counts']['calendar_reset'],1)
        self.assertEqual(amounts,dict(carry=[1000,1900,3700],restart=[1000,1000,1900]))

if __name__=='__main__':unittest.main()
