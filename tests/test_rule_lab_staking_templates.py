import copy
import unittest

from pc28touzhu.domain.rule_lab_templates import normalize_template, staking_candidates
from tests import test_rule_lab_staking_api as fixture


class StakingTemplateTests(unittest.TestCase):
    setUp=fixture.StakingApiTests.setUp
    request=fixture.StakingApiTests.request
    call=fixture.StakingApiTests.call
    create=fixture.StakingApiTests.create
    selected_source=fixture.StakingApiTests.selected_source
    study_input=fixture.StakingApiTests.study_input

    def template_payload(self):
        return dict(request_id='martingale-template-create',kind='staking',name='倍投倍数层数对比',description='同起注与风控',
            definition=dict(metrics=['big_small','kill_group'],multipliers=[2,3,4],max_steps=[2,3,4,5,6],refund_action='hold',cap_action='stop_round'))

    def test_reusable_template_is_scoped_revision_checked_and_frozen_in_study(self):
        raw=self.template_payload();created=self.call('/templates',raw,code=201)['template']
        self.assertEqual(self.call('/templates',raw)['template']['id'],created['id'])
        listing=self.call('/templates',query='kind=staking&metric=kill_group')['templates']
        self.assertEqual([t['id'] for t in listing],[created['id']])
        self.call('/templates/'+str(created['id']),uid=self.other['id'],code=404)
        b,e=self.selected_source();request=self.study_input(b,e)
        request.update(policy_version=2,staking_template=dict(id=created['id'],expected_revision=1),candidates=staking_candidates(created['definition']))
        preview=self.call('/staking-studies/preview',request)
        self.assertEqual(preview['new_experiments'],16)
        self.assertEqual(preview['comparison_basis'],'staking_only')
        saved=self.call('/staking-studies',dict(request,name='十五组倍投',request_id='fifteen-martingales',preview_revision=preview['preview_revision'],enqueue=False),code=201)['study']
        self.assertEqual(len(saved['children']),16)
        before=self.call('/studies/'+str(saved['id']))
        self.assertEqual(before['study']['history']['state'],'pending')
        self.assertFalse(before['study']['comparable'])
        edited=copy.deepcopy(raw);edited.pop('kind');edited.update(request_id='martingale-template-edit',expected_revision=1)
        edited['definition']['multipliers']=[2,3]
        self.call('/templates/'+str(created['id'])+'/edit',edited)
        self.call('/staking-studies/preview',request,code=409)
        self.assertEqual(self.call('/studies/'+str(saved['id'])),before)
        origin=before['study']['origin']
        self.assertEqual(origin['staking_template']['definition']['multipliers'],[2,3,4])
        self.assertEqual(origin['staking_template']['definition']['max_steps'],[2,3,4,5,6])

    def test_invalid_grids_and_candidate_mismatch_are_rejected(self):
        payload=self.template_payload()
        for changes in (dict(multipliers=[True]),dict(multipliers=[1]),dict(multipliers=[1.5]),
                        dict(multipliers=[2.5]),dict(max_steps=[2.5]),
                        dict(multipliers=[2,3,4,5],max_steps=[2,3,4,5]),dict(cap_action='unlimited')):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                normalize_template('staking','x','',{**payload['definition'],**changes})
        template=self.call('/templates',payload,code=201)['template'];b,e=self.selected_source();request=self.study_input(b,e)
        request.update(staking_template=dict(id=template['id'],expected_revision=1))
        self.call('/staking-studies/preview',request,code=400)

    def test_integer_grid_plans_whole_yuan_group_bets_and_respects_cap(self):
        from pc28touzhu.domain.rule_lab_staking import normalize_staking_policy,initial_staking_runtime,plan_stake
        candidates=staking_candidates(self.template_payload()['definition'])
        self.assertEqual({(c['strategy']['multiplier'],c['strategy']['max_steps']) for c in candidates},
                         {(m,s) for m in (2,3,4) for s in range(2,7)})
        for candidate in candidates:
            strategy=candidate['strategy']
            policy=normalize_staking_policy(dict(version=2,initial_capital=1000,max_stake=500,
                play_type='kill_group',selection=dict(mode='follow'),entry=dict(enabled=False),**strategy),
                metric='kill_group',stake_cents=100,risk_policy=fixture.generous_risk())
            for step in range(1,strategy['max_steps']+1):
                with self.subTest(multiplier=strategy['multiplier'],levels=strategy['max_steps'],step=step):
                    runtime=initial_staking_runtime(policy);runtime['step']=step
                    planned=plan_stake(policy,runtime,base_stake_cents=100,issue_no='1100',
                        feature_issue_no='1099',stat_date='2026-11-26',starting=False)
                    per_leg=strategy['multiplier']**(step-1)
                    if per_leg>500:
                        self.assertFalse(planned['allowed'])
                        self.assertEqual(planned['reason'],'stake_limit')
                    else:
                        self.assertTrue(planned['allowed'])
                        self.assertEqual(planned['stake_cents'],per_leg*3*100)
                        self.assertEqual(planned['stake_cents']%300,0)


if __name__=='__main__':unittest.main()
