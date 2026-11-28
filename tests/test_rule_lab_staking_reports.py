"""资金定义贯穿收藏、同口径排名、月表和真实导出。"""
from __future__ import annotations

import csv
import io
import json
import unittest
from unittest.mock import patch

from tests import test_rule_lab_research_qa as research
from tests import test_rule_lab_staking_api as staking_api
from tests.test_rule_lab_staking_worker import funding
from pc28touzhu.services.rule_lab_staking import write_initial_staking


class StakingReportTests(unittest.TestCase):
    setUp=staking_api.StakingApiTests.setUp
    request=staking_api.StakingApiTests.request
    call=staking_api.StakingApiTests.call
    create=staking_api.StakingApiTests.create
    selected_source=staking_api.StakingApiTests.selected_source
    study_input=staking_api.StakingApiTests.study_input

    def test_favorite_rebuild_keeps_funding_and_frozen_odds_after_origin_deleted(self):
        b=self.create();e=self.call('/batches/'+str(b['id']))['experiments'][0]
        favorite=self.call('/favorites',dict(request_id='funded-favorite-1',batch_id=b['id'],experiment_id=e['id'],name='资金候选',notes=''),code=201)['favorite']
        self.assertEqual(favorite['snapshot']['staking_policy'],funding())
        self.assertEqual(favorite['saved_result']['staking']['balance_cents'],10000)
        view=self.call('/batches/'+str(b['id'])+'/delete-preview')
        self.call('/batches/'+str(b['id'])+'/delete',dict(request_id='funded-origin-delete',expected_revision=view['expected_revision'],confirm_name=b['name']),code=202)
        for _ in range(30):self.store.management_maintenance(now='2026-11-28T04:00:00Z')
        saved=self.call('/favorites')['items'][0];self.assertFalse(saved['source']['available'])
        rebuilt=self.call('/favorites/'+str(saved['id'])+'/create',dict(request_id='funded-favorite-copy',expected_revision=saved['revision'],name='冻结资金副本',start_date='2026-11-25',end_date='2026-11-26'),code=201)['batch']
        self.assertEqual(rebuilt['staking_policy'],funding())
        detail=self.call('/batches/'+str(rebuilt['id']))
        self.assertEqual(detail['experiments'][0]['settlement_odds'],e['settlement_odds'])
        self.assertEqual(detail['experiments'][0]['staking']['balance_cents'],10000)
        raw=self.study_input(b,e);raw['source']=dict(kind='favorite',favorite_id=saved['id'],expected_revision=saved['revision'])
        preview=self.call('/staking-studies/preview',raw)
        self.assertTrue(preview['available'])

    def test_monthly_and_csv_are_actual_funding_and_amount_replay_is_not_a_projection(self):
        b=self.create();e=self.call('/batches/'+str(b['id']))['experiments'][0]
        monthly=self.call('/batches/'+str(b['id'])+'/experiments/'+str(e['id']))['monthly']
        self.assertEqual(monthly['capital']['amount_basis'],'actual')
        self.assertFalse(monthly['capital']['projection_allowed'])
        self.assertEqual(monthly['capital']['initial_capital_cents'],10000)
        response=self.call('/batches/'+str(b['id'])+'/export.csv');row=next(csv.DictReader(io.StringIO(response['body'].decode('utf-8-sig'))))
        self.assertEqual(row['staking_mode'],'martingale');self.assertEqual(row['initial_capital'],'100.0')
        self.assertEqual(json.loads(row['staking_policy']),funding())
        self.call('/batches/'+str(b['id'])+'/experiments/'+str(e['id'])+'/replay',dict(stake_amount=20,risk_amount_mode='scale'),code=409)
        self.assertFalse(self.call('/batches/'+str(b['id'])+'/experiments/'+str(e['id'])+'/replay-preview')['available'])

    def test_existing_risk_edit_cannot_disable_funded_round_contract(self):
        b=self.create();self.call('/batches/'+str(b['id'])+'/risk-policy',dict(risk_policy={'version':1,'mode':'legacy'}),code=400)
        self.assertEqual(self.call('/batches/'+str(b['id']))['batch']['risk_policy']['mode'],'round')

    def test_risk_study_retains_funding_while_changing_only_risk(self):
        b=self.create();result=self.service.create_study(1,dict(source_batch_id=b['id'],name='资金上的风险对照',request_id='funding-risk-study'),now='2026-11-28T04:00:00Z')
        for child in result['study']['children']:
            d=self.call('/batches/'+str(child['batch_id']))
            self.assertEqual(d['batch']['staking_policy'],funding())
            self.assertEqual(d['experiments'][0]['staking']['balance_cents'],10000)


class FundedRankingTests(unittest.TestCase):
    setUp=research.ResearchIndependentQA.setUp
    request=research.ResearchIndependentQA.request
    call=research.ResearchIndependentQA.call
    create_fixture=research.ResearchIndependentQA.create_fixture


def _ranking_test(self):
    b1,e1=self.create_fixture(predictor=7);b2,e2=self.create_fixture(predictor=8)
    p=dict(version=1,mode='fixed',initial_capital=100,max_stake=1000)
    with self.store._connect(write=True) as c:
        for bid in (b1['id'],b2['id']):
            c.execute('UPDATE lab_batches SET staking_policy_json=? WHERE id=?',(json.dumps(p),bid))
        c.execute("UPDATE lab_batches SET start_date='2026-09-01' WHERE id=?",(b2['id'],))
    raw=dict(predictor_ids=[7,8],metric='big_small',condition_key=e1['condition_key'],settlement_rule_id=e1['settlement_rule_id'],months=1,
        include_partial=False,end_date='2026-11-01',sort='net_profit',limit=100,cursor=None)
    result=self.service.research_rankings(1,raw,now='2026-11-28T04:00:00Z')
    self.assertEqual(len(result['groups']),2)
    self.assertTrue(all(g['staking_policy']==p for g in result['groups']))
    with self.store._connect(write=True) as c:c.execute("UPDATE lab_batches SET start_date='2026-10-01' WHERE id=?",(b2['id'],))
    self.assertEqual(len(self.service.research_rankings(1,raw,now='2026-11-28T04:00:00Z')['groups']),1)
    with self.store._connect(write=True) as c:
        p['initial_capital']=101;c.execute('UPDATE lab_batches SET staking_policy_json=? WHERE id=?',(json.dumps(p),b2['id']))
    self.assertEqual(len(self.service.research_rankings(1,raw,now='2026-11-28T04:00:00Z')['groups']),2)

FundedRankingTests.test_funded_ranking_uses_original_start_and_complete_policy=_ranking_test

if __name__=='__main__':unittest.main()
