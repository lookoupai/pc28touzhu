"""All authoring paths retain the frozen opening policy for single plays."""
import copy
import csv
import io
import json
import unittest

from tests import test_rule_lab_staking_api as fixture
from tests.test_rule_lab_staking_roll import natural_risk


def funds():
    return dict(version=2, mode='win_streak_roll', initial_capital=1000, max_stake=500,
        entry=dict(enabled=True, windows=[dict(start='09:00', end='10:00')],
                   allow_pre_window_signal=True, max_starts_per_day=2))


class AllPlayEntryApiTests(unittest.TestCase):
    setUp = fixture.StakingApiTests.setUp
    request = fixture.StakingApiTests.request
    call = fixture.StakingApiTests.call

    def create(self, metric='combo'):
        return self.call('/batches', dict(name='普通玩法时段', mode='backtest', predictor_id=7,
            metric=metric, stake_amount=9, start_date='2026-11-25', end_date='2026-11-26',
            settlement_rule_ids=['pc28_high_regular'], risk_policy=natural_risk(), staking_policy=funds()), code=201)['batch']

    def test_options_advertise_entry_for_all_plays(self):
        entry = self.call('/options')['staking'].get('entry', {})
        self.assertEqual(set(entry.get('metrics', [])), {'big_small','odd_even','combo','kill_group'})
        self.assertEqual(entry.get('policy_version'), 2)
        self.assertEqual(entry.get('default'), {'enabled': False})

    def test_funding_comparisons_inherit_entry_for_every_candidate(self):
        for metric in ('big_small','odd_even','combo'):
            batch = self.create(metric)
            exp = self.call('/batches/'+str(batch['id']))['experiments'][0]
            raw = dict(source=dict(kind='experiment', batch_id=batch['id'], experiment_id=exp['id']),
                start_date='2026-11-25', end_date='2026-11-26', initial_capital=1000,
                policy_version=2, candidates=[dict(label='三关',strategy=dict(mode='win_streak_roll'))])
            preview = self.call('/staking-studies/preview',raw)
            for variant in preview['variants']:
                self.assertEqual(variant['staking_policy'].get('entry'),batch['staking_policy']['entry'])
            study = self.call('/staking-studies',dict(raw,name='同开轮口径',request_id='entry-compare-'+metric,
                preview_revision=preview['preview_revision'],enqueue=False),code=201)['study']
            for child in study['children']:
                saved = self.call('/batches/'+str(child['batch_id']))['batch']
                self.assertEqual(saved['staking_policy']['entry'],batch['staking_policy']['entry'])
            self.call('/staking-studies/preview',dict(raw,policy_version=1),code=400)
            invalid = copy.deepcopy(raw)
            invalid['candidates'][0]['strategy']['entry'] = {'enabled':False}
            self.call('/staking-studies/preview',invalid,code=400)

    def test_edit_copy_favorite_risk_comparison_and_csv_preserve_entry(self):
        batch = self.create();bid=batch['id']
        exp = self.call('/batches/'+str(bid))['experiments'][0]
        info = self.call('/batches/'+str(bid)+'/management')
        fork = self.call('/batches/'+str(bid)+'/fork',dict(request_id='entry-copy',expected_revision=info['expected_revision'],
            config=dict(info['config'],name='普通玩法时段副本')),code=201)['batch']
        self.assertEqual(fork['staking_policy'],batch['staking_policy'])
        favorite = self.call('/favorites',dict(request_id='entry-favorite',batch_id=bid,experiment_id=exp['id'],name='时段收藏',notes=''),code=201)['favorite']
        restored = self.call('/favorites/'+str(favorite['id'])+'/create',dict(request_id='entry-restore',expected_revision=favorite['revision'],
            name='时段重跑',start_date='2026-11-25',end_date='2026-11-26'),code=201)['batch']
        self.assertEqual(restored['staking_policy'],batch['staking_policy'])
        risk = natural_risk();risk['round'].update(enabled=True, max_bets=2)
        raw = dict(source_batch_id=bid,condition_keys=[exp['condition_key']],settlement_rule_ids=[exp['settlement_rule_id']],
            candidates=[dict(kind='policy',label='两期一轮',policy=risk)])
        preview = self.call('/studies/preview',raw)
        study = self.call('/studies',dict(raw,name='时段风控',request_id='entry-risk',preview_revision=preview['preview_revision'],enqueue=False),code=201)['study']
        for child in study['children']:
            self.assertEqual(self.call('/batches/'+str(child['batch_id']))['batch']['staking_policy'],batch['staking_policy'])
        exported = self.call('/batches/'+str(bid)+'/export.csv')['body'].decode('utf-8-sig')
        row = next(csv.DictReader(io.StringIO(exported)))
        self.assertEqual(json.loads(row['entry_policy']),batch['staking_policy']['entry'])
        self.assertIn('抓取可用时间',row['execution_assumptions'])
        self.assertNotIn('三笔',row['execution_assumptions'])


if __name__ == '__main__':
    unittest.main()
