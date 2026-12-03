"""Versioned promotion contracts on real temporary laboratory/business stores."""
import copy
import json
import sqlite3

from tests.test_rule_lab_auto_trigger import PromotionFixture, NOW
from tests.test_execution_contract import V2
from pc28touzhu.services.rule_lab_store import RuleLabError
from pc28touzhu.services.platform_service import create_subscription


class ExecutionConversionTests(PromotionFixture):
    def source_v2(self):
        policy=dict(self.batch['risk_policy'],**V2)
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('UPDATE lab_batches SET risk_policy_json=? WHERE id=?',(json.dumps(policy),self.batch['id']))

    def current_preview(self, *, mode='new', subscription_id=None):
        draft=self.ready()['draft']
        draft.update(subscription_mode=mode,subscription_id=subscription_id)
        if mode=='existing':draft.update(subscription_name='',stake_amount=None,round_risk=None)
        try:
            return self.service.preview_auto_trigger(self.uid,dict(origin=self.origin,draft=draft,current_execution_contract=True))
        except RuleLabError as exc:self.fail('Valid versioned preview rejected: '+str(exc))

    def test_v2_source_always_creates_v2_draw_decision_rule(self):
        self.source_v2()
        preview=self.ready()
        self.assertTrue(preview['can_create'],preview['blockers'])
        control=preview['mapped']['rule']['daily_risk_control']
        self.assertEqual({key:control.get(key) for key in V2},V2)
        created=self.create(preview)
        saved=self.repo.get_auto_trigger_rule(created['rule_id'])
        self.assertEqual({key:saved['daily_risk_control'].get(key) for key in V2},V2)
        self.assertEqual(saved['status'],'inactive')
        self.assertEqual(self.counts()['execution_jobs'],0)

    def test_old_full_conversion_cannot_claim_current_contract_parity(self):
        preview=self.current_preview()
        self.assertFalse(preview['can_create'])
        self.assertIn('execution_contract_mismatch',[item['code'] for item in preview['blockers']])

    def test_legacy_client_remains_v1_with_explicit_difference(self):
        preview=self.ready()
        self.assertEqual(preview['mapped']['rule']['daily_risk_control'].get('execution_contract_version',1),1)
        self.assertIn('legacy_execution_contract',[item['code'] for item in preview['differences']])

    def test_conditions_only_may_opt_into_current_without_claiming_full_adoption(self):
        sub=create_subscription(self.repo,dict(user_id=self.uid,source_id=self.signal_source['id'],name='existing',
            strategy_v2=dict(staking_policy=dict(mode='fixed',fixed_amount=1))))['item']
        preview=self.current_preview(mode='existing',subscription_id=sub['id'])
        self.assertTrue(preview['can_create'],preview['blockers'])
        self.assertEqual(preview['mapped']['rule']['daily_risk_control']['execution_contract_version'],2)
        self.assertIn('execution_contract_condition_only',[item['code'] for item in preview['differences']])

    def test_opt_in_is_bound_to_preview_and_idempotency_request(self):
        self.source_v2()
        preview=self.current_preview()
        request=dict(self.request_for(preview),current_execution_contract=True)
        created=self.service.create_auto_trigger(self.uid,request)
        self.assertFalse(self.service.create_auto_trigger(self.uid,request)['created'])
        changed=copy.deepcopy(request);changed['current_execution_contract']=False
        with self.assertRaises(RuleLabError) as caught:self.service.create_auto_trigger(self.uid,changed)
        self.assertEqual(caught.exception.code,'request_conflict')
        changed['request_id']='changed-flag'
        with self.assertRaises(RuleLabError) as caught:self.service.create_auto_trigger(self.uid,changed)
        self.assertEqual(caught.exception.code,'stale_preview')
        self.assertEqual(self.repo.get_auto_trigger_rule(created['rule_id'])['status'],'inactive')

    def test_explicit_new_version_fork_upgrades_copy_and_preserves_original(self):
        preview=self.service.management_preview(self.uid,'batch',self.batch['id'],now=NOW)
        config=dict(preview['config'],name='current copy',current_execution_contract=True)
        payload=dict(request_id='version-fork',expected_revision=preview['expected_revision'],config=config)
        try:created=self.service.fork_batch(self.uid,self.batch['id'],payload,now=NOW)['batch']
        except RuleLabError as exc:self.fail('Explicit new-version fork rejected: '+str(exc))
        self.assertEqual(created['risk_policy']['execution_contract_version'],2)
        self.assertEqual(self.store.get_batch(self.uid,self.batch['id'])['risk_policy'],self.batch['risk_policy'])

    def test_favorite_snapshot_hash_and_recreation_preserve_frozen_version(self):
        self.source_v2()
        favorite=self.service.save_favorite(self.uid,dict(request_id='favorite-version',batch_id=self.batch['id'],
            experiment_id=self.eid,name='frozen version',notes=''),now=NOW)['favorite']
        self.assertEqual(favorite['snapshot']['risk_policy']['execution_contract_version'],2)
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('UPDATE lab_batches SET risk_policy_json=? WHERE id=?',(json.dumps(self.batch['risk_policy']),self.batch['id']))
        current=self.service.list_favorites(self.uid)['items'][0]
        self.assertFalse(current['source']['available'])
        self.assertEqual(current['source']['state'],'definition_changed')
        origin=dict(kind='favorite',favorite_id=favorite['id'],expected_revision=favorite['revision'])
        preview=self.ready(origin=origin)
        self.assertEqual(preview['mapped']['rule']['daily_risk_control']['execution_contract_version'],2)
        copy=self.service.create_from_favorite(self.uid,favorite['id'],dict(request_id='favorite-copy',
            expected_revision=favorite['revision'],name='snapshot copy',start_date='2026-11-01',end_date='2026-11-30'),now=NOW)['batch']
        self.assertEqual(copy['risk_policy'],favorite['snapshot']['risk_policy'])

    def test_risk_template_freezes_version_and_does_not_upgrade_legacy_copy(self):
        policy=dict(self.batch['risk_policy'],**V2)
        template=self.service.save_template(self.uid,dict(request_id='version-template',kind='risk',name='v2 risk',
            description='',definition=dict(metrics=['combo'],policy=policy)),now=NOW)['template']
        created=self.service.create_batch(self.uid,dict(name='template batch',mode='backtest',predictor_id=15,metric='combo',
            start_date='2026-11-01',end_date='2026-11-30',risk_selection=dict(template_ref=template['ref'],expected_revision=template['revision'])),now=NOW)['batch']
        self.assertEqual(created['risk_policy'],policy)
        preview=self.service.management_preview(self.uid,'batch',self.batch['id'],now=NOW)
        fork=self.service.fork_batch(self.uid,self.batch['id'],dict(request_id='legacy-copy',
            expected_revision=preview['expected_revision'],config=dict(preview['config'],name='old copy')),now=NOW)['batch']
        self.assertEqual(fork['risk_policy'],self.batch['risk_policy'])

    def test_real_rule_risk_preset_keeps_current_execution_contract(self):
        self.source_v2();created=self.create(self.ready())
        presets=[item for item in self.service._risk_presets(self.uid) if item['policy']['source']['rule_id']==created['rule_id']]
        self.assertTrue(presets,'A valid current rule must remain available as a risk preset')
        self.assertTrue(all(item['policy']['execution_contract_version']==2 for item in presets))

    def test_ordinary_edit_cannot_request_an_implicit_version_upgrade(self):
        preview=self.service.management_preview(self.uid,'batch',self.batch['id'],now=NOW)
        payload=dict(request_id='locked-edit',expected_revision=preview['expected_revision'],
            config=dict(preview['config'],current_execution_contract=True))
        with self.assertRaises(RuleLabError) as caught:self.service.edit_batch(self.uid,self.batch['id'],payload,now=NOW)
        self.assertEqual(caught.exception.code,'execution_contract_locked')

    def test_visible_bulk_creation_preserves_template_provenance_and_opts_into_current_contract(self):
        template=self.service.save_template(self.uid,dict(request_id='bulk-v1-template',kind='risk',name='original risk',
            description='',definition=dict(metrics=['combo'],policy=self.batch['risk_policy'])),now=NOW)['template']
        payload=dict(mode='backtest',sources=[15],start_date='2026-11-01',end_date='2026-11-30',stake_amount=1,
            current_execution_contract=True,metric_configs=[dict(metric='combo',condition_selection=dict(
                template_ref=dict(kind='builtin',key='basic_v2',metric='combo'),expected_revision=2),
                risk_selection=dict(template_ref=template['ref'],expected_revision=template['revision']))])
        try:preview=self.service.preview_bulk(self.uid,payload,now=NOW)
        except RuleLabError as exc:self.fail('Visible bulk current-contract request rejected: '+str(exc))
        self.assertEqual(preview['batches'][0]['risk_policy']['execution_contract_version'],2)
        self.assertEqual(preview['batches'][0]['risk_template_snapshot']['ref'],template['ref'])
        created=self.service.create_bulk(self.uid,dict(payload,request_id='bulk-current-create',
            preview_revision=preview['preview_revision'],enqueue=False),now=NOW)
        self.assertEqual(created['batches'][0]['risk_policy']['execution_contract_version'],2)
        self.assertNotIn('execution_contract_version',self.service.get_template(self.uid,template['id'])['template']['definition']['policy'])
        for bad in (1,'true',None):
            with self.assertRaises(RuleLabError):self.service.preview_bulk(self.uid,dict(payload,current_execution_contract=bad),now=NOW)

    def test_current_preview_roundtrip_does_not_claim_required_financial_basis_was_edited(self):
        self.source_v2()
        preview=self.current_preview()
        self.assertFalse(any(row['code']=='edited_risk' and row['field']=='day_risk' for row in preview['differences']))
        draft=copy.deepcopy(preview['draft']);draft['day_risk']['loss_limit']=30
        changed=self.service.preview_auto_trigger(self.uid,dict(origin=self.origin,draft=draft,current_execution_contract=True))
        self.assertTrue(any(row['code']=='edited_risk' and row['field']=='day_risk' for row in changed['differences']))

