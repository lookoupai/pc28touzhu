"""Kill-group authoring through the real WSGI routes and SQLite receipts."""
import copy
import csv
import io
import json
import unittest

from tests import test_rule_lab_staking_api as fixture
from tests.test_rule_lab_kill_group_domain import NETDISK, HIGH
from tests.test_rule_lab_staking_roll import natural_risk


def funding(mode='fixed', **changes):
    value=dict(version=2,mode=mode,initial_capital=1000,max_stake=500,
               selection={'mode':'fixed','value':'小双'},
               entry=dict(enabled=True,windows=[dict(start='00:00',end='00:59')],
                          allow_pre_window_signal=True,max_starts_per_window=1,max_starts_per_day=1))
    value.update(changes)
    return value


class KillGroupApiTests(unittest.TestCase):
    setUp=fixture.StakingApiTests.setUp
    request=fixture.StakingApiTests.request
    call=fixture.StakingApiTests.call

    def create(self,**changes):
        raw=dict(name='杀组API',mode='backtest',predictor_id=7,metric='kill_group',stake_amount=10,
                 start_date='2026-11-25',end_date='2026-11-26',risk_policy=natural_risk(),staking_policy=funding())
        raw.update(changes)
        return self.call('/batches',raw,code=201)['batch']

    def test_options_expose_accurate_group_units_and_actual_frozen_odds(self):
        options=self.call('/options')
        self.assertIn('kill_group',[row['id'] for row in options['metrics']])
        rules={row['id']:row for row in options['settlement_rules']}
        self.assertEqual(rules[NETDISK]['big_small_odds'],1.99)
        self.assertEqual(rules[HIGH]['big_small_odds'],2.84)
        self.assertEqual(rules[HIGH]['small_odd_big_even_odds'],6.79)
        group=options['staking']['group_plays']['kill_group']
        self.assertEqual(group['unit_count'],3)
        self.assertEqual(group['roll_minimum'],3)
        self.assertEqual(group['max_per_combo'],500)

    def test_creation_can_select_one_actual_or_ok_odds_without_unrequested_versions(self):
        batch=self.create(settlement_rule_ids=['pc28_high_regular'])
        rows=self.call('/batches/'+str(batch['id']))['experiments']
        self.assertEqual({row['settlement_rule_id'] for row in rows},{'pc28_high_regular'})
        self.assertEqual(batch['staking_policy']['selection'],funding()['selection'])
        default=self.create()
        self.assertEqual({r['settlement_rule_id'] for r in self.call('/batches/'+str(default['id']))['experiments']},{'pc28_netdisk_regular','pc28_high_regular'})

    def test_bulk_real_preview_create_and_receipt_preserve_group_settings(self):
        chosen=next(t for t in self.call('/templates')['templates'] if t['kind']=='condition' and t['ref'].get('metric')=='kill_group' and t['ref'].get('key')=='basic_v2')
        raw=dict(mode='backtest',sources=[7],start_date='2026-11-25',end_date='2026-11-26',stake_amount=10,
            staking_policy=funding('win_streak_roll'),metric_configs=[dict(metric='kill_group',settlement_rule_ids=[NETDISK],
                condition_selection=dict(template_ref=chosen['ref'],expected_revision=chosen['revision'],condition_keys=[chosen['definition']['conditions'][0]['condition_key']]),
                risk_selection={'policy':natural_risk()})])
        pv=self.call('/batches/preview',raw)
        self.assertEqual(pv['new_experiments'],1)
        self.assertEqual(pv['batches'][0]['staking_diagnostics'][0]['diagnostics']['unit_count'],3)
        request=dict(raw,request_id='kill-bulk-01',preview_revision=pv['preview_revision'],enqueue=False)
        out=self.call('/batches/bulk',request,code=201)
        self.assertFalse(self.call('/batches/bulk',request)['created'])
        saved=self.call('/batches/'+str(out['batches'][0]['id']))
        self.assertEqual(saved['batch']['staking_policy']['entry']['max_starts_per_window'],1)
        self.assertEqual(saved['experiments'][0]['settlement_rule_id'],NETDISK)
        changed=copy.deepcopy(request);changed['staking_policy']['entry']['max_starts_per_day']=2
        self.call('/batches/bulk',changed,code=409)

    def test_funding_comparison_keeps_direction_window_and_distinguishes_amount_basis(self):
        batch=self.create(staking_policy=funding('win_streak_roll'))
        exp=self.call('/batches/'+str(batch['id']))['experiments'][0]
        raw=dict(source=dict(kind='experiment',batch_id=batch['id'],experiment_id=exp['id']),
            start_date='2026-11-25',end_date='2026-11-26',initial_capital=1000,max_stake=500,policy_version=2,
            candidates=[dict(label='三关',strategy=dict(mode='win_streak_roll',target_streak=3)),
                        dict(label='倍投',strategy=dict(mode='martingale',max_steps=3))])
        pv=self.call('/staking-studies/preview',raw)
        self.assertEqual(pv['comparison_basis'],'configured_plans')
        for variant in pv['variants']:
            self.assertEqual(variant['staking_policy']['selection'],batch['staking_policy']['selection'])
            self.assertEqual(variant['staking_policy']['entry'],batch['staking_policy']['entry'])
        study=self.call('/staking-studies',dict(raw,name='杀组资金比较',request_id='kill-study-01',preview_revision=pv['preview_revision'],enqueue=False),code=201)['study']
        self.assertEqual(len(study['children']),3)
        for child in study['children']:
            saved=self.call('/batches/'+str(child['batch_id']))['batch']
            self.assertEqual(saved['staking_policy']['entry'],batch['staking_policy']['entry'])

    def test_fork_favorite_ranking_and_csv_keep_financial_identity(self):
        batch=self.create();bid=batch['id'];exp=self.call('/batches/'+str(bid))['experiments'][0]
        info=self.call('/batches/'+str(bid)+'/management')
        fork=self.call('/batches/'+str(bid)+'/fork',dict(request_id='kill-fork-01',expected_revision=info['expected_revision'],config=dict(info['config'],name='杀组副本')),code=201)['batch']
        self.assertEqual(fork['staking_policy'],batch['staking_policy'])
        favorite=self.call('/favorites',dict(request_id='kill-fav-01',batch_id=bid,experiment_id=exp['id'],name='杀组收藏',notes=''),code=201)['favorite']
        restored=self.call('/favorites/'+str(favorite['id'])+'/create',dict(request_id='kill-fav-copy',expected_revision=favorite['revision'],name='杀组重跑',start_date='2026-11-25',end_date='2026-11-26'),code=201)['batch']
        self.assertEqual(restored['staking_policy'],batch['staking_policy'])
        self.call('/research/rankings',dict(predictor_ids=[7],metric='kill_group',condition_key=exp['condition_key'],settlement_rule_id=exp['settlement_rule_id'],months=1,include_partial=True,end_date='2026-11-26',sort='roi',limit=100,cursor=None))
        csv_text=self.call('/batches/'+str(bid)+'/export.csv')['body'].decode('utf-8-sig')
        row=next(csv.DictReader(io.StringIO(csv_text)))
        self.assertEqual(row['stake_unit_count'],'3')
        self.assertEqual(row['amount_basis'],'per_combo')
        self.assertEqual(json.loads(row['entry_policy'])['max_starts_per_day'],1)

    def test_group_preview_proves_partial_refund_and_owner_boundaries(self):
        batch=self.create(settlement_rule_ids=[NETDISK,HIGH]);raw=dict(metric='kill_group',stake_amount=10,risk_policy=natural_risk(),staking_policy=funding(),source_batch_id=batch['id'])
        pv=self.call('/staking-preview',raw)
        self.assertEqual({d['settlement_rule_id'] for d in pv['diagnostics_by_rule']},{NETDISK,HIGH})
        high=next(d['diagnostics'] for d in pv['diagnostics_by_rule'] if d['settlement_rule_id']==HIGH)
        partial=next(d for d in high['group_examples'] if d['scenario']=='特殊13')
        self.assertEqual((partial['stake_cents'],partial['net_cents'],partial['direction_hit']),(3000,-2000,True))
        for uid,code in ((None,401),(self.regular['id'],403),(self.other['id'],404)):
            self.call('/staking-preview',raw,uid=uid,code=code)

    def test_invalid_group_policy_does_not_create_partial_records(self):
        for invalid in (dict(version=1,mode='fixed',initial_capital=1000),funding(initial_capital=20),
                        funding(entry={'enabled':True,'windows':[{'start':'23:00','end':'01:00'}]})):
            raw=dict(name='bad',mode='live',predictor_id=7,metric='kill_group',stake_amount=10,
                     risk_policy=natural_risk(),staking_policy=invalid)
            self.call('/batches',raw,code=400)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0],0)

    def test_risk_comparison_opens_for_natural_exit_and_creates_frozen_custom_candidate(self):
        batch=self.create(staking_policy=funding('win_streak_roll'))
        bid=batch['id'];source=self.call('/batches/'+str(bid))
        preview=self.call('/batches/'+str(bid)+'/comparison-preview')
        self.assertEqual(len(preview['conditions']),39)
        self.assertEqual({r['id'] for r in preview['settlement_rules']},{'pc28_netdisk_regular','pc28_high_regular'})
        self.assertEqual([v['key'] for v in preview['variants'] if v['available']],['baseline'])
        candidate=copy.deepcopy(batch['risk_policy']);candidate['round'].update(enabled=True,max_bets=2)
        exp=source['experiments'][0]
        raw=dict(source_batch_id=bid,condition_keys=[exp['condition_key']],settlement_rule_ids=[exp['settlement_rule_id']],
                 candidates=[dict(kind='policy',label='每轮最多两期',policy=candidate)])
        selected=self.call('/studies/preview',raw)
        self.assertEqual(selected['new_experiments'],2)
        request=dict(raw,name='杀组风控对照',request_id='kill-risk-custom',preview_revision=selected['preview_revision'],enqueue=False)
        result=self.call('/studies',request,code=201)
        self.assertFalse(self.call('/studies',request)['created'])
        for child in result['study']['children']:
            saved=self.call('/batches/'+str(child['batch_id']))
            self.assertEqual(saved['batch']['staking_policy'],batch['staking_policy'])
            self.assertEqual(len(saved['experiments']),1)
            self.assertEqual(saved['experiments'][0]['settlement_odds'],exp['settlement_odds'])
            self.assertEqual(saved['experiments'][0]['condition'],exp['condition'])
        self.assertEqual(self.call('/batches/'+str(bid)),source)

    def test_risk_shortcut_candidates_support_group_play(self):
        risk=natural_risk();risk['round'].update(enabled=True,loss_limit=10)
        batch=self.create(risk_policy=risk)
        preview=self.call('/batches/'+str(batch['id'])+'/comparison-preview')
        variant=next(v for v in preview['variants'] if v['key']=='round_sl_half')
        self.assertTrue(variant['available'])
        self.assertEqual(variant['policy']['round']['loss_limit'],5)
        exp=self.call('/batches/'+str(batch['id']))['experiments'][0]
        raw=dict(source_batch_id=batch['id'],condition_keys=[exp['condition_key']],settlement_rule_ids=[exp['settlement_rule_id']],
                 candidates=[dict(kind='preset',key='round_sl_half')])
        self.assertEqual(self.call('/studies/preview',raw)['candidate_count'],2)


if __name__=='__main__':unittest.main()
