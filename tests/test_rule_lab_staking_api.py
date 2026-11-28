"""资金配置与对照的真实WSGI/SQLite事务和权限。"""
import copy
import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_rule_lab_api as base
from tests.test_rule_lab_risk import policy
from tests.test_rule_lab_staking_worker import funding,generous_risk


class StakingApiTests(unittest.TestCase):
    setUp=base.RuleLabApiTests.setUp
    request=base.RuleLabApiTests.request

    def call(self,path,payload=None,*,code=200,**kwargs):
        r=self.request(base.PREFIX+path,payload,**kwargs);self.assertEqual(r['status_code'],code,r.get('json',r));return r.get('json',r)

    def create(self,*,funded=True,**changes):
        p=dict(name='资金API',mode='backtest',predictor_id=7,metric='big_small',stake_amount=10,
            start_date='2026-11-25',end_date='2026-11-26',risk_policy=generous_risk())
        if funded:p['staking_policy']=funding()
        p.update(changes);return self.call('/batches',p,code=201)['batch']

    def selected_source(self):
        b=self.create(funded=False);e=self.call('/batches/'+str(b['id']))['experiments'][0]
        return b,e

    def study_input(self,b,e):
        return dict(source=dict(kind='experiment',batch_id=b['id'],experiment_id=e['id']),
            start_date='2026-11-25',end_date='2026-11-26',initial_capital=100,max_stake=1000,
            candidates=[dict(label='两倍',strategy=dict(mode='martingale',multiplier=2,max_steps=5,refund_action='hold',cap_action='stop_round'))])

    def test_create_options_and_detail_show_real_funding_policy(self):
        b=self.create();e=self.call('/batches/'+str(b['id']))['experiments'][0]
        self.assertEqual(b['staking_policy'],funding());self.assertEqual(e['staking']['balance_cents'],10000)
        self.assertEqual({m['id'] for m in self.call('/options')['staking']['modes']},{'fixed','martingale','win_streak_roll'})
        for change in ({'mode':'win_streak_roll','initial_capital':100,'target_streak':0},{'mode':'fixed'}, {'mode':'fixed','initial_capital':True}):
            self.call('/batches',dict(name='bad',mode='live',predictor_id=7,metric='big_small',stake_amount=10,risk_policy=policy(),staking_policy=change),code=400)

    def test_strategy_study_creates_baseline_and_candidates_atomically_and_retries(self):
        b,e=self.selected_source();raw=self.study_input(b,e)
        raw['candidates'].append(dict(label='三倍',strategy=dict(mode='martingale',multiplier=3,max_steps=3)))
        preview=self.call('/staking-studies/preview',raw);self.assertTrue(preview['available']);self.assertEqual(preview['new_experiments'],3)
        request=dict(raw,name='资金对照',request_id='funding-create-01',preview_revision=preview['preview_revision'],enqueue=False)
        result=self.call('/staking-studies',request,code=201);study=result['study']
        self.assertEqual(study['kind'],'staking');self.assertEqual(len(study['children']),3)
        self.assertEqual(study['source_batch_id'],study['children'][0]['batch_id'])
        modes=[]
        for child in study['children']:
            d=self.call('/batches/'+str(child['batch_id']));modes.append(d['batch']['staking_policy']['mode'])
            self.assertEqual(len(d['experiments']),1);self.assertEqual(d['experiments'][0]['staking']['balance_cents'],10000)
        self.assertEqual(modes,['fixed','martingale','martingale'])
        self.assertFalse(self.call('/staking-studies',request)['created'])
        self.call('/staking-studies',dict(request,name='changed'),code=409)

    def test_stale_source_or_capacity_creates_no_partial_group(self):
        b,e=self.selected_source();raw=self.study_input(b,e);preview=self.call('/staking-studies/preview',raw)
        req=dict(raw,name='stale',request_id='funding-stale-01',preview_revision=preview['preview_revision'],enqueue=False)
        with self.store._connect(write=True) as c:
            before=c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0]
            c.execute('UPDATE lab_batches SET stake_cents=1100 WHERE id=?',(b['id'],))
        self.call('/staking-studies',req,code=409)
        with self.store._connect() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0],before)
        raw=self.study_input(b,e)
        with patch('pc28touzhu.services.rule_lab_bulk.capacity',return_value=dict(remaining_saved=1,remaining_batches=80)):
            preview=self.call('/staking-studies/preview',raw);self.assertFalse(preview['available'])

    def test_origin_can_be_deleted_and_whole_study_delete_has_no_self_dependency(self):
        b,e=self.selected_source();raw=self.study_input(b,e);preview=self.call('/staking-studies/preview',raw)
        req=dict(raw,name='独立组',request_id='funding-delete-01',preview_revision=preview['preview_revision'],enqueue=False)
        study=self.call('/staking-studies',req,code=201)['study']
        old=self.call('/batches/'+str(b['id'])+'/delete-preview');self.assertTrue(old['eligible'])
        self.call('/batches/'+str(b['id'])+'/delete',dict(request_id='delete-origin-01',expected_revision=old['expected_revision'],confirm_name=b['name']),code=202)
        for _ in range(20):self.store.management_maintenance(now=base.NOW)
        self.assertFalse(self.call('/staking-studies',req)['created'])
        view=self.call('/studies/'+str(study['id'])+'/delete-preview');self.assertTrue(view['eligible'])
        self.call('/studies/'+str(study['id'])+'/delete',dict(request_id='delete-study-01',expected_revision=view['expected_revision'],confirm_name=study['name']),code=202)
        for _ in range(20):self.store.management_maintenance(now=base.NOW)
        with self.store._connect() as c:self.assertEqual(c.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_bulk_and_selected_risk_study_preserve_funding(self):
        templates=self.call('/templates')['templates']
        chosen=next(t for t in templates if t['kind']=='condition' and t['ref'].get('metric')=='big_small' and t['ref'].get('key')=='basic_v2')
        raw=dict(mode='backtest',sources=[7],start_date='2026-11-25',end_date='2026-11-26',stake_amount=10,staking_policy=funding(),
            metric_configs=[dict(metric='big_small',condition_selection=dict(template_ref=chosen['ref'],expected_revision=chosen['revision'],
                condition_keys=[chosen['definition']['conditions'][0]['condition_key']]),risk_selection=dict(policy=generous_risk()))])
        preview=self.call('/batches/preview',raw)
        b=self.call('/batches/bulk',dict(raw,request_id='funded-bulk-01',preview_revision=preview['preview_revision'],enqueue=False),code=201)['batches'][0]
        self.assertEqual(b['staking_policy'],funding())
        e=self.call('/batches/'+str(b['id']))['experiments'][0]
        cfg=dict(source_batch_id=b['id'],condition_keys=[e['condition_key']],settlement_rule_ids=[e['settlement_rule_id']],candidates=[dict(kind='preset',key='round_sl_half')])
        pv=self.call('/studies/preview',cfg)
        group=self.call('/studies',dict(cfg,name='资金风险比较',request_id='funded-select-risk',preview_revision=pv['preview_revision'],enqueue=False),code=201)['study']
        for child in group['children']:self.assertEqual(self.call('/batches/'+str(child['batch_id']))['batch']['staking_policy'],funding())

    def test_new_routes_enforce_auth_owner_and_strict_payloads(self):
        b,e=self.selected_source();raw=self.study_input(b,e)
        for uid,code in ((None,401),(self.regular['id'],403),(self.other['id'],404)):
            self.call('/staking-studies/preview',raw,uid=uid,code=code)
        self.call('/staking-studies/preview',dict(raw,unexpected=1),code=400)
        self.call('/staking-studies/preview',dict(raw,candidates=raw['candidates']*3),code=400)
        self.call('/staking-studies/preview',raw,query='page=1',code=400)

    def test_funded_draft_edit_can_explicitly_return_to_legacy_and_fork_preserves(self):
        b=self.create();info=self.call('/batches/'+str(b['id'])+'/management')
        self.assertEqual(info['config']['staking_policy'],funding())
        fork=dict(request_id='funding-fork-01',expected_revision=info['expected_revision'],config=dict(info['config'],name='新资金版本'))
        child=self.call('/batches/'+str(b['id'])+'/fork',fork,code=201)['batch'];self.assertEqual(child['staking_policy'],funding())
        config=dict(info['config'],staking_policy={})
        self.call('/batches/'+str(b['id'])+'/edit',dict(request_id='funding-edit-01',expected_revision=info['expected_revision'],config=config))
        changed=self.call('/batches/'+str(b['id']));self.assertFalse(changed['batch'].get('staking_policy'))
        self.assertFalse(changed['experiments'][0].get('staking'))
        with self.store._connect() as c:self.assertEqual(c.execute('SELECT staking_runtime_json FROM lab_experiments WHERE batch_id=? LIMIT 1',(b['id'],)).fetchone()[0],'{}')


if __name__=='__main__':unittest.main()
