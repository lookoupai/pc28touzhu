"""Single-play rollover uses finite total funds and explicit per-round capital."""
from __future__ import annotations
import copy
import unittest
from pc28touzhu.domain.rule_lab import build_experiments,normalize_batch_payload,settle_bet
from pc28touzhu.domain.rule_lab_risk import normalize_risk_policy
from pc28touzhu.domain.rule_lab_staking import (normalize_staking_policy,initial_staking_runtime,
    plan_stake,reserve_stake,settle_stake,close_staking_round,staking_view)
from tests.test_rule_lab_risk import policy as risk_policy
from tests import test_rule_lab_staking_worker as worker_fixture
from tests import test_rule_lab_staking_api as api_fixture


def rollover(**changes):
    value=dict(version=1,mode='win_streak_roll',initial_capital=100,max_stake=1000,
        target_streak=3,roll_mode='chain',on_target='wait_condition',on_bust='wait_condition')
    value.update(changes);return value


def natural_risk():
    risk=risk_policy();risk['round']['enabled']=False;risk['day']['enabled']=False;return risk


class RolloverDomainTests(unittest.TestCase):
    def policy(self,**changes):
        return normalize_staking_policy(rollover(**changes),metric='big_small',stake_cents=1000,risk_policy=natural_risk())

    def plan(self,p,r,issue=1100,*,starting=False,day='2026-11-26',feature=None):
        return plan_stake(p,r,base_stake_cents=1000,issue_no=str(issue),feature_issue_no=str(issue-1 if feature is None else feature),stat_date=day,starting=starting)

    def bet(self,p,r,issue,balls,*,starting=False,rule=0,round_no=1):
        planned=self.plan(p,r,issue,starting=starting);self.assertTrue(planned['allowed'],planned)
        reserved=reserve_stake(p,r,planned,round_no=round_no)
        out=settle_bet(build_experiments('big_small')[rule]['settlement_snapshot'],'big_small','大',planned['stake_cents'],balls)
        result=settle_stake(p,reserved['runtime'],reserved['context'],dict(out,status='settled',issue_no=str(issue),settled_at='2026-11-26T04:00:00Z'))
        return result,planned['stake_cents']

    def close(self,p,r,*,reason='roll_target',action='wait_condition',net=0,issue='1102',round_no=1):
        return close_staking_round(p,r,round_summary=dict(round_no=round_no,settled_count=3,net_cents=net),reason=reason,issue_no=issue,stat_date='2026-11-26',action=action)

    def test_two_wins_leave_tail_money_and_distinguish_chain_from_round_all_in(self):
        for mode,next_amount in [('chain',3700),('all_in',3800)]:
            p=self.policy(roll_mode=mode);r=initial_staking_runtime(p)
            result,stake=self.bet(p,r,1100,(3,6,8),starting=True);self.assertEqual(stake,1000)
            result,stake=self.bet(p,result['runtime'],1101,(3,6,8));self.assertEqual(stake,1900)
            r=result['runtime'];self.assertEqual(r['balance_cents'],12894);self.assertEqual(r['roll_balance_cents'],3894)
            self.assertEqual(self.plan(p,r,1102)['stake_cents'],next_amount)
            self.assertEqual(r['win_streak'],2);self.assertEqual(r['roll_started'],1)

    def test_refund_does_not_advance_and_goal_is_counted_once_on_close(self):
        p=self.policy(target_streak=2);r=initial_staking_runtime(p)
        for index,balls in enumerate(((3,6,8),(4,4,6),(3,6,8))):
            result,_=self.bet(p,r,1100+index,balls,starting=index==0,rule=1);r=result['runtime']
            self.assertEqual(r['win_streak'],[1,1,2][index])
        self.assertEqual(result['strategy_close_reason'],'roll_target')
        closed=self.close(p,r,net=r['balance_cents']-10000)
        self.assertEqual((closed['roll_completed'],closed['roll_success'],closed['roll_bust']),(1,1,0))
        self.assertEqual(closed['stage_counts'][:2],[1,1]);self.assertEqual(closed['roll_balance_cents'],0)
        self.assertEqual(self.close(p,closed,net=r['balance_cents']-10000),closed)
        self.assertFalse(self.plan(p,closed,1103,starting=True)['allowed'])
        self.assertTrue(self.plan(p,closed,1104,starting=True)['allowed'])

    def test_chain_zero_return_ends_even_if_unbet_tail_can_fund_one_unit(self):
        p=self.policy(target_streak=10);r=initial_staking_runtime(p)
        # Three winning chain bets accumulate 2.87 in unbet tails.
        for i in range(3):
            result,stake=self.bet(p,r,1100+i,(3,6,8),starting=i==0);r=result['runtime']
        result,stake=self.bet(p,r,1103,(1,2,3))
        self.assertEqual(stake,7300)
        self.assertEqual(result['runtime']['roll_balance_cents'],287)
        self.assertEqual(result['strategy_close_reason'],'roll_bust')
        closed=self.close(p,result['runtime'],reason='roll_bust',net=result['runtime']['balance_cents']-10000,issue='1103')
        self.assertEqual(closed['balance_cents'],9287)
        self.assertEqual(closed['roll_balance_cents'],0)

    def test_roll_input_contract_and_natural_exit_are_scoped(self):
        p=self.policy();self.assertEqual(p,rollover())
        with self.assertRaises(ValueError):normalize_risk_policy(natural_risk())
        with self.assertRaises(ValueError):normalize_staking_policy(dict(mode='fixed',initial_capital=100),metric='big_small',stake_cents=1000,risk_policy=natural_risk())
        for changes in (dict(target_streak=0),dict(target_streak=True),dict(target_streak=101),dict(roll_mode='whole_account'),dict(on_bust='refill'),dict(multiplier=2)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):self.policy(**changes)


class RolloverWorkerTests(unittest.TestCase):
    setUp=worker_fixture.FundedWorkerTests.setUp
    batch=worker_fixture.FundedWorkerTests.batch
    draws=worker_fixture.FundedWorkerTests.draws
    finish=worker_fixture.FundedWorkerTests.finish
    trace=worker_fixture.FundedWorkerTests.trace

    def test_bust_new_cycle_uses_remaining_total_and_stops_without_top_up(self):
        self.draws([False,False,False,True]);bid=self.batch(funded=rollover(initial_capital=25,on_bust='new_cycle'),risk=natural_risk())
        e=self.finish(bid);self.assertEqual([x[1] for x in self.trace(bid)],[1000,1000])
        self.assertEqual(e['staking']['balance_cents'],500);self.assertEqual(e['staking']['state'],'exhausted')
        self.assertEqual((e['staking']['roll_started'],e['staking']['roll_bust'],e['staking']['roll_completed']),(2,2,2))
        self.assertEqual(e['staking']['roll_balance_cents'],0)

    def test_goal_new_cycle_skips_cooldown_but_respects_daily_quota(self):
        self.draws([True]*5);risk=natural_risk();risk['cooldown_issues']=50;risk['day'].update(enabled=True,profit_target=0,loss_limit=0,max_bets=0,max_rounds=2)
        bid=self.batch(funded=rollover(target_streak=1,on_target='new_cycle'),risk=risk);e=self.finish(bid)
        self.assertEqual([x[0] for x in self.trace(bid)],['1100','1101'])
        self.assertEqual(e['staking']['roll_success'],2);self.assertEqual(e['staking']['stop_reason'],'day_max_rounds')
        self.assertEqual(e['risk_state']['day_round_count'],2)

    def test_target_and_daily_stop_same_bet_count_success_without_reopening(self):
        self.draws([True]*4);risk=natural_risk();risk['day'].update(enabled=True,profit_target=5,loss_limit=0)
        bid=self.batch(funded=rollover(target_streak=1,on_target='new_cycle'),risk=risk);e=self.finish(bid)
        self.assertEqual(e['settled_count'],1);self.assertEqual(e['staking']['roll_success'],1)
        self.assertEqual(e['staking']['stop_reason'],'day_profit_target');self.assertEqual(e['staking']['state'],'day_stopped')

    def test_midnight_preserves_active_round_and_close_day_only_resets_the_gate(self):
        from datetime import datetime,timedelta
        from tests.test_rule_lab_source import UTC,stamp
        self.opened=datetime(2026,11,26,15,58,tzinfo=UTC)
        for i in range(4):
            at=self.opened+timedelta(seconds=210*i)
            self.fixture.draw(1100+i,at);self.fixture.prediction(1100+i,at)
        cfg=normalize_batch_payload(dict(name='跨午夜',mode='backtest',predictor_id=1,metric='big_small',stake_amount=10,
            start_date='2026-11-26',end_date='2026-11-27',risk_policy=natural_risk(),staking_policy=rollover(target_streak=2,on_target='close_day')),now='2026-11-28T00:00:00Z')
        b=self.store.create_batch(1,cfg,'source',build_experiments('big_small')[:1],now=self.now)
        self.store.set_batch_state(1,b['id'],'running',now=self.now)
        self.now='2026-11-28T00:00:00Z';e=self.finish(b['id'])
        self.assertEqual([x[1] for x in self.trace(b['id'])],[1000,1900])
        self.assertEqual(e['staking']['balance_cents'],12894)
        self.assertEqual(e['staking']['roll_success'],1)
        self.assertEqual(e['staking']['stopped_day'],'2026-11-27')

    def test_round_risk_interrupt_is_other_and_does_not_obey_target_restart(self):
        self.draws([True]*4);risk=natural_risk();risk['round'].update(enabled=True,profit_target=5)
        bid=self.batch(funded=rollover(target_streak=3,on_target='new_cycle'),risk=risk);e=self.finish(bid)
        self.assertEqual([x[0] for x in self.trace(bid)],['1100','1102'])
        self.assertEqual((e['staking']['roll_success'],e['staking']['roll_other']),(0,2))
        self.assertEqual(e['staking']['roll_success_percent'],0)

    def test_direct_continuation_ignores_failed_trigger_after_first_round(self):
        from pc28touzhu.rule_lab_worker import RuleLabWorker
        self.draws([True]*4)
        bid=self.batch(funded=rollover(target_streak=1,on_target='new_cycle'),risk=natural_risk())
        class EntryOnlyOnce(RuleLabWorker):
            @staticmethod
            def _decisions(work,features,prediction,*,decided_at,issue,target_open_at=None):
                # Exercise the actual engine with a condition that is true at
                # entry and false afterwards; continuation must still plan.
                changed=copy.deepcopy(work)
                for e in changed['experiments']:
                    if issue!='1100':e['condition'].update(type='hit_rate',threshold=0,operator='lte',window_size=100)
                return RuleLabWorker._decisions(changed,features,prediction,decided_at=decided_at,issue=issue,target_open_at=target_open_at)
        for _ in range(20):EntryOnlyOnce(self.store,self.source).tick(now=self.now)
        e=self.store.list_experiments(1,bid)[0]
        self.assertEqual(e['settled_count'],4);self.assertEqual(e['staking']['roll_success'],4)

    def test_skipped_first_roll_has_no_money_loss_and_is_an_invalid_round(self):
        from pc28touzhu.rule_lab_worker import RuleLabWorker
        from datetime import timedelta
        from tests.test_rule_lab_source import stamp
        self.fixture.draw(1000,self.opened);self.fixture.prediction(1000,self.opened)
        self.fixture.prediction(1001,self.opened+timedelta(seconds=210),status='pending',created=self.opened+timedelta(seconds=30))
        bid=self.batch(funded=rollover(),risk=natural_risk(),mode='live')
        RuleLabWorker(self.store,self.source).tick(now=stamp(self.opened+timedelta(seconds=60)))
        self.fixture.draw(1001,self.opened+timedelta(seconds=80),(1,2,3))
        RuleLabWorker(self.store,self.source).tick(now=stamp(self.opened+timedelta(seconds=100)))
        e=self.store.list_experiments(1,bid)[0];r=e['staking']
        self.assertEqual((r['balance_cents'],r['reserved_cents'],r['roll_balance_cents']),(10000,0,0))
        self.assertEqual((r['roll_started'],r['roll_completed'],r['roll_invalid']),(1,0,1))
        self.assertEqual(e['settled_count'],0);self.assertEqual(e['skipped_count'],1)

    def test_wait_after_goal_requires_new_evidence_and_keeps_unfinished_separate(self):
        self.draws([True]*5);bid=self.batch(funded=rollover(target_streak=2),risk=natural_risk());e=self.finish(bid)
        self.assertEqual([x[0] for x in self.trace(bid)],['1100','1101','1103','1104'])
        self.assertEqual(e['staking']['roll_completed'],2);self.assertEqual(e['staking']['roll_success'],2)
        self.assertEqual(e['staking']['roll_unfinished'],0)


class RolloverApiTests(unittest.TestCase):
    setUp=api_fixture.StakingApiTests.setUp
    request=api_fixture.StakingApiTests.request
    call=api_fixture.StakingApiTests.call
    create=api_fixture.StakingApiTests.create
    study_input=api_fixture.StakingApiTests.study_input

    def test_natural_roll_create_fork_favorite_and_rankings_remain_usable(self):
        b=self.create(staking_policy=rollover(),risk_policy=natural_risk());e=self.call('/batches/'+str(b['id']))['experiments'][0]
        self.assertEqual(e['staking']['roll_completed'],0)
        info=self.call('/batches/'+str(b['id'])+'/management')
        fork=self.call('/batches/'+str(b['id'])+'/fork',dict(request_id='roll-natural-fork',expected_revision=info['expected_revision'],config=dict(info['config'],name='过关副本')),code=201)
        self.assertEqual(fork['batch']['staking_policy'],rollover())
        fav=self.call('/favorites',dict(request_id='roll-natural-fav',batch_id=b['id'],experiment_id=e['id'],name='过关候选',notes=''),code=201)['favorite']
        self.call('/favorites/'+str(fav['id'])+'/create',dict(request_id='roll-natural-copy',expected_revision=fav['revision'],name='候选新建',start_date='2026-11-25',end_date='2026-11-26'),code=201)
        self.call('/research/rankings',dict(predictor_ids=[7],metric='big_small',condition_key=e['condition_key'],settlement_rule_id=e['settlement_rule_id'],months=1,include_partial=True,end_date='2026-11-26',sort='roi',limit=100,cursor=None))
        self.call('/batches/'+str(b['id'])+'/risk-policy',dict(risk_policy=natural_risk()))
        # A funded flat baseline still requires an explicit exit.
        self.call('/staking-studies/preview',self.study_input(b,e),code=400)
