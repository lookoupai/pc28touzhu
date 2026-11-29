"""Explicit odds choices and immutable copies across all experiment plays."""
import unittest

from tests import test_rule_lab_staking_api as fixture
from tests.test_rule_lab_staking_roll import natural_risk
from tests.test_rule_lab_kill_group_api import funding

OK = ['pc28_netdisk_regular', 'pc28_high_regular']
FULLPAY = ['pc28_fullpay_netdisk_regular', 'pc28_fullpay_2_8_regular']


class OddsSelectionTests(unittest.TestCase):
    setUp = fixture.StakingApiTests.setUp
    request = fixture.StakingApiTests.request
    call = fixture.StakingApiTests.call

    def bulk(self, metric, rules=None):
        t = next(t for t in self.call('/templates')['templates']
                 if t['ref'] == {'kind': 'builtin', 'key': 'basic_v2', 'metric': metric})
        item = dict(metric=metric,
                    condition_selection=dict(template_ref=t['ref'], expected_revision=t['revision'],
                                             condition_keys=[t['definition']['conditions'][0]['condition_key']]),
                    risk_selection={'policy': natural_risk()})
        if rules is not None:
            item['settlement_rule_ids'] = rules
        policy = funding() if metric == 'kill_group' else dict(version=2, mode='fixed', initial_capital=1000, max_stake=500)
        return dict(mode='backtest', sources=[7], start_date='2026-11-25', end_date='2026-11-26',
                    stake_amount=10, staking_policy=policy, metric_configs=[item])

    def create(self, raw, token):
        preview = self.call('/batches/preview', raw)
        out = self.call('/batches/bulk', dict(raw, request_id=token, preview_revision=preview['preview_revision'], enqueue=False), code=201)
        return self.call('/batches/' + str(out['batches'][0]['id']))

    def test_every_play_defaults_to_ok_in_options_preview_and_saved_experiments(self):
        options = self.call('/options')
        self.assertEqual(options.get('default_settlement_rule_ids'), OK)
        self.assertEqual(options['staking']['group_plays']['kill_group']['default_settlement_rule_ids'], OK)
        for metric in ('big_small', 'odd_even', 'combo', 'kill_group'):
            with self.subTest(metric=metric):
                saved = self.create(self.bulk(metric), 'odds-default-' + metric)
                self.assertEqual({e['settlement_rule_id'] for e in saved['experiments']}, set(OK))

    def test_each_play_can_freeze_a_single_nondefault_rule(self):
        for metric in ('big_small', 'odd_even', 'combo', 'kill_group'):
            with self.subTest(metric=metric):
                raw = self.bulk(metric, [FULLPAY[1]])
                preview = self.call('/batches/preview', raw)
                self.assertEqual(preview['new_experiments'], 1)
                self.assertEqual([r['id'] for r in preview['batches'][0].get('settlement_rules', [])], [FULLPAY[1]])
                saved = self.create(raw, 'odds-one-' + metric)
                self.assertEqual([e['settlement_rule_id'] for e in saved['experiments']], [FULLPAY[1]])
                self.assertEqual(saved['experiments'][0]['settlement_odds']['big_small'], 2.84)

    def test_management_exposes_frozen_choices_and_fork_keeps_original_snapshot(self):
        saved = self.create(self.bulk('odd_even', FULLPAY), 'odds-frozen-create')
        bid = saved['batch']['id']
        with self.store._connect(write=True) as c:
            import json
            for row in c.execute('SELECT id,settlement_snapshot_json FROM lab_experiments WHERE batch_id=?', (bid,)).fetchall():
                snapshot = json.loads(row['settlement_snapshot_json'])
                snapshot['resolved_odds']['odd_even'] = 2.1234
                c.execute('UPDATE lab_experiments SET settlement_snapshot_json=? WHERE id=?', (json.dumps(snapshot), row['id']))
        info = self.call('/batches/' + str(bid) + '/management')
        self.assertEqual({r['id'] for r in info.get('settlement_rules', [])}, set(FULLPAY))
        config = dict(info['config'], name='保留一套冻结赔率', settlement_rule_ids=[FULLPAY[1]])
        fork = self.call('/batches/' + str(bid) + '/fork', dict(config=config, expected_revision=info['expected_revision'], request_id='odds-frozen-fork'), code=201)
        result = self.call('/batches/' + str(fork['batch']['id']))
        self.assertEqual(len(result['experiments']), 1)
        self.assertEqual(result['experiments'][0]['settlement_odds']['odd_even'], 2.1234)
        self.assertEqual(len(self.call('/batches/' + str(bid))['experiments']), 2)

    def test_funding_preview_uses_selected_rules_and_validates_frozen_subset(self):
        raw = dict(metric='odd_even', stake_amount=10, risk_policy=natural_risk(),
                   staking_policy=dict(version=2, mode='fixed', initial_capital=1000, max_stake=500),
                   settlement_rule_ids=FULLPAY)
        preview = self.call('/staking-preview', raw)
        self.assertEqual({r['settlement_rule_id'] for r in preview['diagnostics_by_rule']}, set(FULLPAY))
        saved = self.create(self.bulk('odd_even', FULLPAY), 'odds-preview-create')
        raw.update(source_batch_id=saved['batch']['id'], settlement_rule_ids=[FULLPAY[1]])
        self.assertEqual([r['settlement_rule_id'] for r in self.call('/staking-preview', raw)['diagnostics_by_rule']], [FULLPAY[1]])
        raw['settlement_rule_ids'] = [OK[0]]
        self.call('/staking-preview', raw, code=400)
        raw.pop('source_batch_id')
        for invalid in ([], OK + FULLPAY[:1], [OK[0], OK[0]], ['unknown']):
            self.call('/staking-preview', dict(raw, settlement_rule_ids=invalid), code=400)


if __name__ == '__main__':
    unittest.main()
