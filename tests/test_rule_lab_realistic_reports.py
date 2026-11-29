"""Actual v2 settings and exposure remain coherent across research surfaces."""
import csv,io,json,unittest
from tests import test_rule_lab_staking_api as fixtures
from tests.test_rule_lab_realistic_domain import v2
from tests.test_rule_lab_staking_roll import natural_risk

class RealisticReportsTests(unittest.TestCase):
    setUp=fixtures.StakingApiTests.setUp
    request=fixtures.StakingApiTests.request
    call=fixtures.StakingApiTests.call
    create=fixtures.StakingApiTests.create

    def test_natural_funded_fixed_survives_fork_favorite_risk_edit_rank_and_csv(self):
        b=self.create(staking_policy=v2('fixed'),risk_policy=natural_risk())
        e=self.call('/batches/'+str(b['id']))['experiments'][0]
        management=self.call('/batches/'+str(b['id'])+'/management')
        fork=self.call('/batches/'+str(b['id'])+'/fork',dict(request_id='realistic-fixed-fork',expected_revision=management['expected_revision'],config=dict(management['config'],name='新自然退出均注')),code=201)['batch']
        self.assertEqual(fork['staking_policy']['version'],2)
        f=self.call('/favorites',dict(request_id='realistic-fav',batch_id=b['id'],experiment_id=e['id'],name='真实资金',notes=''),code=201)['favorite']
        copied=self.call('/favorites/'+str(f['id'])+'/create',dict(request_id='realistic-fav-copy',expected_revision=f['revision'],name='重跑资金',start_date='2026-11-25',end_date='2026-11-26'),code=201)['batch']
        self.assertEqual(copied['staking_policy'],b['staking_policy'])
        self.call('/batches/'+str(b['id'])+'/risk-policy',dict(risk_policy=natural_risk()))
        self.call('/research/rankings',dict(predictor_ids=[7],metric='big_small',condition_key=e['condition_key'],settlement_rule_id=e['settlement_rule_id'],months=1,include_partial=True,end_date='2026-11-26',sort='roi',limit=100,cursor=None))
        data=self.call('/batches/'+str(b['id'])+'/export.csv')['body'].decode('utf-8-sig')
        row=next(csv.DictReader(io.StringIO(data)));self.assertEqual(row['initial_capital'],'1000.0')
        self.assertIn('average_stake',row);self.assertIn('max_stake_percent_initial',row)
        self.assertIn('execution_assumptions',row)

    def test_percentage_and_day_policy_copy_without_changing_original(self):
        p=v2(cycle_funding=dict(mode='equity_percent',percent=12.5),day_transition='restart')
        b=self.create(staking_policy=p,risk_policy=natural_risk())
        info=self.call('/batches/'+str(b['id'])+'/management');self.assertEqual(info['config']['staking_policy'],p)
        child=self.call('/batches/'+str(b['id'])+'/fork',dict(request_id='realistic-roll-fork',expected_revision=info['expected_revision'],config=dict(info['config'],name='余额比例副本')),code=201)['batch']
        self.assertEqual(child['staking_policy'],p)
        self.assertEqual(self.call('/batches/'+str(b['id']))['batch']['staking_policy'],p)

if __name__=='__main__':unittest.main()
