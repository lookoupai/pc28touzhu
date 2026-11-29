"""Independent counterexamples for timing isolation and comparison honesty."""
import copy
import unittest
from unittest.mock import patch

from pc28touzhu.domain.rule_lab_templates import normalize_condition
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_store import RuleLabError
from tests import test_rule_lab_kill_group_worker as fixture
from tests.test_rule_lab_staking_roll import natural_risk


class KillGroupIsolationTests(unittest.TestCase):
    setUp=fixture.KillGroupWorkerTests.setUp
    batch=fixture.KillGroupWorkerTests.batch
    group_draws=fixture.KillGroupWorkerTests.group_draws
    finish=fixture.KillGroupWorkerTests.finish
    trace=fixture.KillGroupWorkerTests.trace

    def worker(self):
        value=RuleLabWorker(self.store,self.source)
        value._features={};value._cache={};value._archives={}
        return value

    def test_features_cannot_leak_between_two_frozen_input_views(self):
        bid=self.batch()
        work=self.store.get_work_item(bid)
        work['experiments'][0]['condition']=normalize_condition('kill_group',dict(type='hit_streak',operator='gte',threshold=1))
        history=[dict(issue_no='1099',open_at='2026-11-26T03:56:30Z',draw_available_at='2026-11-26T03:56:40Z',
            triplet=[2,6,9],prediction_created_at='2026-11-26T03:54:30Z',prediction_settled_at='2026-11-26T03:56:45Z',prediction_values={'combo':'大单'})]
        revision=copy.deepcopy(history);revision[0]['triplet']=[1,4,7]
        prediction={'created_at':'2026-11-26T03:58:00Z','combo':'大单'};worker=self.worker()
        args=dict(issue='1100',target_open_at='2026-11-26T04:00:00Z')
        with patch.object(worker,'_history',return_value=history):first=worker._group_decisions(work,prediction,**args)[0]
        with patch.object(worker,'_history',return_value=revision):second=worker._group_decisions(work,prediction,**args)[0]
        self.assertEqual(len(first),1)
        self.assertEqual(second,[])

    def test_intentional_direction_filter_is_not_missing_input(self):
        self.group_draws([[2,6,9],[2,6,9]],combos=['大单','小双'])
        bid=self.batch(selection={'mode':'filter','value':'大单'})
        result=self.finish(bid)
        self.assertEqual(result['settled_count'],1)
        self.assertNotIn('selection_filtered',self.store.get_batch(1,bid)['skip_counts'])
        self.assertEqual(result['staking']['entry_block_counts']['selection_filtered'],1)

    def test_store_rejects_decision_clock_or_origin_changed_after_planning(self):
        self.group_draws([[2,6,9]])
        bid=self.batch(selection={'mode':'fixed','value':'小双'})
        prediction=self.source.get_predictions(1,['1100'],observed_at=self.now)['items'][0]
        with self.store._connect(write=True) as c:self.store._cache(c,[],[prediction])
        work=self.store.get_work_item(bid);worker=self.worker()
        decision=worker._group_decisions(work,prediction,issue='1100',target_open_at='2026-11-26T04:00:00Z')[0][0]
        before=self.store.list_experiments(1,bid)
        for key,value in [('decided_at','2026-11-26T03:57:00Z'),('origin_combo','小双')]:
            bad=copy.deepcopy(decision);bad[key]=value
            with self.subTest(key=key),self.assertRaises((ValueError,RuleLabError)):
                self.store.commit_step(bid,work['batch']['revision'],now=self.now,cursor=work['batch']['cursor'],decisions=[bad])
            self.assertEqual(self.store.list_experiments(1,bid),before)
            self.assertEqual(self.store.get_pending_decisions(bid),[])

    def test_actual_funding_study_completes_with_common_inputs(self):
        self.group_draws([[2,6,9],[1,3,9],[2,6,9],[1,4,7]])
        bid=self.batch('win_streak_roll',selection={'mode':'filter','value':'小双'},
            entry=dict(enabled=True,windows=[{'start':'11:00','end':'13:00'}],allow_pre_window_signal=True,max_starts_per_window=1))
        self.store.set_batch_state(1,bid,'paused',now=self.now)
        exp=self.store.list_experiments(1,bid)[0];service=RuleLabService(self.store,self.source)
        raw=dict(source=dict(kind='experiment',batch_id=bid,experiment_id=exp['id']),start_date='2026-11-26',end_date='2026-11-26',
            initial_capital=1000,max_stake=500,policy_version=2,risk_policy=natural_risk(),
            candidates=[dict(label='三关',strategy={'mode':'win_streak_roll'}),dict(label='倍投',strategy={'mode':'martingale'})])
        pv=service.preview_staking_study(1,raw,now=self.now)
        study=service.create_staking_study(1,dict(raw,name='杀组比较',request_id='kill-qa-study',preview_revision=pv['preview_revision'],enqueue=True),now=self.now)['study']
        for _ in range(30):
            RuleLabWorker(self.store,self.source).tick(now=self.now)
            if self.store.get_study(1,study['id'])['status']=='completed':break
        final=self.store.get_study(1,study['id'])
        self.assertEqual(final['status'],'completed')
        self.assertTrue(final['comparable'],final['comparison_reason'])
        self.assertEqual(final['comparison_basis'],'configured_plans')

    def test_inconsistent_three_leg_return_cannot_change_account(self):
        from tests.test_rule_lab_kill_group_domain import policy,planned,snapshot
        from pc28touzhu.domain.rule_lab import settle_bet
        from pc28touzhu.domain.rule_lab_staking import initial_staking_runtime,reserve_stake,settle_stake
        p=policy();state=initial_staking_runtime(p);reserved=reserve_stake(p,state,planned(p,state),round_no=1)
        out=dict(settle_bet(snapshot(),'kill_group','小双',3000,[2,6,9]),issue_no='1100',status='settled')
        for mutation in ('payout','direction','legs'):
            bad=copy.deepcopy(out)
            if mutation=='payout':bad['group_settlement']['legs'][0]['payout_cents']+=100
            elif mutation=='direction':bad['direction_hit']=False
            else:bad['group_settlement']['legs'][1]['bet_value']='小双'
            before=copy.deepcopy(reserved['runtime'])
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                settle_stake(p,reserved['runtime'],reserved['context'],bad)
            self.assertEqual(reserved['runtime'],before)


if __name__=='__main__':unittest.main()
