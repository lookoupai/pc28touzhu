"""Actual WSGI requests prove preview, per-plan persistence and access rules."""
import copy,unittest
from tests import test_rule_lab_staking_api as fixtures
from tests.test_rule_lab_realistic_domain import v2
from tests.test_rule_lab_staking_roll import natural_risk

class RealisticApiTests(unittest.TestCase):
    setUp=fixtures.StakingApiTests.setUp
    request=fixtures.StakingApiTests.request
    call=fixtures.StakingApiTests.call
    create=fixtures.StakingApiTests.create
    selected_source=fixtures.StakingApiTests.selected_source
    study_input=fixtures.StakingApiTests.study_input

    def test_common_and_candidate_settings_freeze_atomically_with_honest_comparison(self):
        b,e=self.selected_source();raw=self.study_input(b,e)
        raw.update(policy_version=2,initial_capital=1000,stake_amount=10,risk_policy=natural_risk())
        raw['candidates']=[dict(label='三关',stake_amount=20,risk_policy=natural_risk(),strategy={k:v for k,v in v2(cycle_funding=dict(mode='equity_percent',percent=10)).items() if k not in ('version','initial_capital','max_stake')}),dict(label='预算均注',stake_amount=5,strategy={'mode':'fixed'})]
        p=self.call('/staking-studies/preview',raw)
        self.assertEqual(p['comparison_basis'],'configured_plans')
        self.assertEqual([v['stake_amount'] for v in p['variants']],[10,20,5])
        payload=dict(raw,name='自定资金',request_id='realistic-create-01',preview_revision=p['preview_revision'],enqueue=False)
        out=self.call('/staking-studies',payload,code=201)
        for child,stake in zip(out['study']['children'],(10,20,5)):
            result=self.call('/batches/'+str(child['batch_id']))
            self.assertEqual(result['batch']['stake_amount'],stake)
            self.assertFalse(result['batch']['risk_policy']['round']['enabled'])
            self.assertEqual(result['batch']['staking_policy']['version'],2)
        self.assertEqual(self.call('/studies/'+str(out['study']['id']))['study']['comparison_basis'],'configured_plans')
        self.assertFalse(self.call('/staking-studies',payload)['created'])
        self.assertEqual(self.call('/batches/'+str(b['id']))['batch']['risk_policy'],b['risk_policy'])

    def test_preview_reports_first_loss_risk_cutoff_without_changing_requested_ladder(self):
        b,e=self.selected_source();raw=self.study_input(b,e);risk=natural_risk();risk['round'].update(enabled=True,loss_limit=10,profit_target=10)
        raw.update(policy_version=2,initial_capital=1000,stake_amount=10,risk_policy=risk)
        p=self.call('/staking-studies/preview',raw);d=p['variants'][1]['diagnostics']
        self.assertEqual(d['requested_stakes_cents'],[1000,2000,4000,8000,16000])
        self.assertEqual(d['sequence_loss_cents'],31000)
        self.assertEqual(d['paths'][0]['rows'][0]['stop_reason'],'round_loss_limit')
        self.assertEqual(d['paths'][0]['reached'],1)
        self.assertTrue(all(len(path['rows'])==1 for path in d['win_recovery']))
        self.assertTrue(any(v['code']=='early_risk_exit' for v in d['warnings']))

    def test_single_preview_frozen_high_odds_shows_real_integer_roll_and_capital(self):
        raw=dict(metric='big_small',stake_amount=10,risk_policy=natural_risk(),staking_policy=v2(),settlement_rule_id='pc28_high_regular')
        p=self.call('/staking-preview',raw)
        d=p['diagnostics'];path=d['paths'][0]
        self.assertEqual([r['stake_cents'] for r in path['rows']],[1000,2800,7900])
        self.assertEqual(path['net_cents'],21598)
        self.assertEqual(path['stop_reason'],'roll_target')
        self.assertIn('accepted_signals',d['assumptions'])
        for uid,code in ((None,401),(self.regular['id'],403)):
            self.call('/staking-preview',raw,uid=uid,code=code)

    def test_unknown_candidate_fields_and_stale_preview_do_not_create(self):
        b,e=self.selected_source();raw=self.study_input(b,e);raw['policy_version']=2
        p=self.call('/staking-studies/preview',raw)
        changed=dict(raw,stake_amount=20,name='bad',request_id='realistic-stale-01',preview_revision=p['preview_revision'],enqueue=False)
        self.call('/staking-studies',changed,code=409)
        bad=copy.deepcopy(raw);bad['candidates'][0]['leverage']=2
        self.call('/staking-studies/preview',bad,code=400)
        bad=copy.deepcopy(raw);bad['policy_version']=True
        self.call('/staking-studies/preview',bad,code=400)

    def test_original_snapshot_preview_keeps_old_odds_and_checks_owner(self):
        b,e=self.selected_source()
        raw=dict(metric='big_small',stake_amount=10,risk_policy=natural_risk(),staking_policy=v2(),source_batch_id=b['id'])
        result=self.call('/staking-preview',raw)
        self.assertEqual(len(result['diagnostics_by_rule']),2)
        self.assertEqual(result['diagnostics_by_rule'][0]['diagnostics']['paths'][0]['rows'][0]['payout_cents'],1998)
        self.call('/staking-preview',raw,uid=self.other['id'],code=404)
        self.call('/staking-preview',dict(raw,metric='combo'),code=400)

    def test_combo_preview_exposes_both_frozen_odds_and_target_risk_conflict(self):
        risk=natural_risk();risk['round'].update(enabled=True,profit_target=10)
        p=self.call('/staking-preview',dict(metric='combo',stake_amount=10,risk_policy=risk,staking_policy=v2(max_stake=500),settlement_rule_id='pc28_high_regular'))['diagnostics']
        self.assertEqual(len(p['paths']),4)
        self.assertTrue(all(x['reached']==1 and x['stop_reason']=='round_profit_target' for x in p['paths']))
        self.assertEqual({x['rows'][0]['payout_cents'] for x in p['paths']},{6330,6780})
        self.assertTrue(any(x['reached']>1 for x in p['natural_paths']))

    def test_unplaceable_layers_do_not_advertise_attainable_recovery_profit(self):
        p=self.call('/staking-preview',dict(metric='combo',stake_amount=100,risk_policy=natural_risk(),
            staking_policy=v2('martingale',max_stake=500,multiplier=10,max_steps=20),settlement_rule_id='pc28_high_regular'))['diagnostics']
        self.assertGreater(len(p['requested_stakes_cents']),1)
        self.assertTrue(all(len(path['rows'])==1 for path in p['win_recovery']))
        self.assertTrue(all(row['stake_cents']<=50000 for path in p['win_recovery'] for row in path['rows']))

if __name__=='__main__':unittest.main()
