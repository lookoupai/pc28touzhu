"""Experiment promotion uses real isolated ledgers and never dispatches a bet."""
import copy
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments_from_conditions, normalize_batch_payload
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_store import RuleLabStore, RuleLabError
from pc28touzhu.services.platform_service import create_subscription

NOW = '2026-12-01T03:00:00Z'
BASE = 'http://127.0.0.1:35008'


class PublicSource:
    available = True

    def get_predictor(self, pid):
        return {'id': pid, 'name': '预测来源' + str(pid)} if self.available and pid in (15, 16) else None

    def list_predictors(self):
        return [self.get_predictor(15), self.get_predictor(16)] if self.available else []


class PromotionFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = DatabaseRepository(str(self.root / 'main.db'))
        self.repo.initialize_database()
        self.uid = self.repo.create_user_record(username='owner', role='admin')['id']
        self.other = self.repo.create_user_record(username='other', role='admin')['id']
        self.store = RuleLabStore(self.root / 'lab.db')
        self.source = PublicSource()
        self.service = RuleLabService(self.store, self.source, platform_repository=self.repo)
        self.env = patch.dict(os.environ, {'RULE_LAB_EXPORT_BASE_URL': BASE})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.signal_source = self.repo.create_source_record(owner_user_id=self.uid,
            source_type='ai_trading_simulator_export', name='来源15', status='active',
            config={'fetch': {'url': BASE + '/api/export/predictors/15/signals?view=latest',
                              'headers': {'Authorization': 'SECRET_SENTINEL'}}})
        self.target = self.repo.create_delivery_target_record(user_id=self.uid, telegram_account_id=None,
            executor_type='telegram_bot', target_key='fixture-group', target_name='测试目标', status='active')
        self.batch, self.eid = self.batch_for()
        self.origin = {'kind': 'experiment', 'batch_id': self.batch['id'], 'experiment_id': self.eid}

    def batch_for(self, *, pid=15, condition=None, staking=None):
        risk = {'version': 1, 'mode': 'round', 'round': {'enabled': True, 'profit_target': 10, 'loss_limit': 10},
                'day': {'enabled': True, 'profit_target': 20, 'loss_limit': 20}, 'cooldown_issues': 10}
        raw = dict(name='jnd28一阶转移增强 · 组合', mode='backtest', predictor_id=pid,
                   metric='combo', stake_amount=1, start_date='2026-11-01', end_date='2026-11-30', risk_policy=risk)
        if staking is not None:
            raw['staking_policy'] = staking
        config = normalize_batch_payload(raw, now=NOW)
        condition = condition or {'type': 'hit_rate', 'operator': 'gte', 'threshold': 35, 'window_size': 20}
        experiments = build_experiments_from_conditions('combo', [condition], settlement_rule_ids=['pc28_netdisk_regular'])
        batch = self.store.create_batch(self.uid, config, '预测来源' + str(pid), experiments, now=NOW)
        return batch, self.store.list_experiments(self.uid, batch['id'])[0]['id']

    def preview(self, draft=None, origin=None):
        payload = {'origin': origin or self.origin}
        if draft is not None:
            payload['draft'] = draft
        return self.service.preview_auto_trigger(self.uid, payload)

    def ready(self, *, origin=None, **changes):
        p = self.preview(origin=origin)
        draft = {**p['draft'], 'delivery_target_ids': [self.target['id']], **changes}
        return self.preview(draft, origin)

    def request_for(self, preview, request_id='create-one'):
        return {'origin': preview['origin'], 'draft': preview['draft'],
                'preview_revision': preview['preview_revision'], 'request_id': request_id,
                'acknowledge_differences': True}

    def create(self, preview=None, request_id='create-one'):
        return self.service.create_auto_trigger(self.uid, self.request_for(preview or self.ready(), request_id))

    def counts(self):
        with self.repo._connect() as c:
            return {table: c.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] for table in
                    ('signal_sources', 'user_subscriptions', 'auto_trigger_rules', 'auto_trigger_rule_routes',
                     'execution_jobs', 'auto_trigger_rule_runs', 'auto_trigger_lab_origins')}


class PromotionTests(PromotionFixture):
    def test_new_fixed_rule_keeps_experiment_and_existing_roll_unchanged(self):
        roll = create_subscription(self.repo, {'user_id': self.uid, 'source_id': self.signal_source['id'],
            'name': '已有过关', 'strategy_v2': {'staking_policy': {'mode': 'win_streak_roll', 'structure': 'single_play',
              'play_type': 'combo', 'selection_mode': 'follow', 'base_amount': 10},
              'play_filter': {'mode': 'selected', 'selected_keys': ['combo:大单', 'combo:大双', 'combo:小单', 'combo:小双']}}})['item']
        old = self.repo.get_subscription(roll['id'])
        before = self.store.get_experiment_detail(self.uid, self.batch['id'], self.eid)
        p = self.ready()
        self.assertTrue(p['can_create'], p)
        self.assertEqual(p['mapped']['rule']['conditions'][0]['min_sample_count'], 20)
        self.assertEqual(p['draft']['max_starts_per_day'], 0)
        self.assertFalse(any(x['field'] == 'max_starts_per_day' for x in p['differences']))
        created = self.create(p)
        rule = self.repo.get_auto_trigger_rule(created['rule_id'])
        sub = self.repo.get_subscription(created['subscription_id'])
        self.assertEqual(rule['status'], 'inactive')
        self.assertEqual(sub['status'], 'inactive')
        self.assertEqual(sub['launch_mode'], 'unstarted')
        self.assertEqual(sub['strategy_v2']['staking_policy']['fixed_amount'], 1)
        self.assertEqual(self.repo.get_subscription(roll['id']), old)
        self.assertEqual(self.store.get_experiment_detail(self.uid, self.batch['id'], self.eid), before)
        self.assertEqual(self.counts()['execution_jobs'], 0)
        self.assertEqual(self.counts()['auto_trigger_rule_runs'], 0)

    def test_missing_source_created_without_cloning_credentials(self):
        b, eid = self.batch_for(pid=16)
        p = self.ready(origin={'kind': 'experiment', 'batch_id': b['id'], 'experiment_id': eid})
        self.assertEqual(p['draft']['source_mode'], 'create')
        result = self.create(p)
        source = self.repo.get_source(result['source_id'])
        self.assertTrue(result['created_source'])
        self.assertEqual(source['status'], 'inactive')
        self.assertEqual(source['visibility'], 'private')
        self.assertIn('/predictors/16/signals', source['config']['fetch']['url'])
        self.assertNotIn('SECRET_SENTINEL', json.dumps(p) + json.dumps(result) + json.dumps(source))

    def test_retry_after_origin_deleted_and_conflicting_key(self):
        p = self.ready()
        payload = self.request_for(p)
        first = self.service.create_auto_trigger(self.uid, payload)
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('DELETE FROM lab_experiments WHERE id=?', (self.eid,))
        second = self.service.create_auto_trigger(self.uid, payload)
        self.assertFalse(second['created'])
        self.assertEqual(first['rule_id'], second['rule_id'])
        changed = copy.deepcopy(payload)
        changed['draft']['rule_name'] = '不同请求'
        with self.assertRaises(RuleLabError) as cm:
            self.service.create_auto_trigger(self.uid, changed)
        self.assertEqual(cm.exception.code, 'request_conflict')
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
        detail = rule_origin(self.repo, self.uid, first['rule_id'], store=self.store)['origin']
        self.assertFalse(detail['source_available'])
        self.assertEqual(detail['snapshot']['experiment']['condition']['type'], 'hit_rate')

    def test_final_write_failure_rolls_back_every_created_object(self):
        b, eid = self.batch_for(pid=16)
        p = self.ready(origin={'kind': 'experiment', 'batch_id': b['id'], 'experiment_id': eid})
        before = self.counts()
        with patch.object(DatabaseRepository, 'save_auto_trigger_lab_origin', side_effect=RuntimeError('injected')):
            with self.assertRaises(RuntimeError):
                self.create(p)
        self.assertEqual(self.counts(), before)

    def test_stats_change_does_not_stale_preview_but_definition_does(self):
        p = self.ready()
        with sqlite3.connect(self.store.db_path) as c:
            c.execute("UPDATE lab_batches SET updated_at='2099-01-01',processed_issues=10 WHERE id=?", (self.batch['id'],))
        self.create(p)
        p = self.ready()
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('UPDATE lab_batches SET stake_cents=200 WHERE id=?', (self.batch['id'],))
        with self.assertRaises(RuleLabError) as cm:
            self.create(p, 'second')
        self.assertEqual(cm.exception.code, 'stale_preview')

    def test_existing_reuses_only_conditions_and_keeps_risk_inheritance(self):
        sub = create_subscription(self.repo, {'user_id': self.uid, 'source_id': self.signal_source['id'], 'name': '旧方案',
            'strategy_v2': {'play_filter': {'mode': 'selected', 'selected_keys': ['combo:大单']},
              'staking_policy': {'mode': 'fixed', 'fixed_amount': 9},
              'risk_control': {'enabled': True, 'profit_target': 99}}})['item']
        before = self.repo.get_subscription(sub['id'])
        p = self.ready(subscription_mode='existing', subscription_id=sub['id'], subscription_name='',
                       stake_amount=None, round_risk=None,
                       day_risk={'enabled': False, 'profit_target': 0, 'loss_limit': 0,
                                 'hit_rate_gate': {'enabled': False, 'threshold': 0, 'min_settled_count': 20}})
        result = self.create(p)
        self.assertEqual(result['subscription_id'], sub['id'])
        self.assertFalse(result['created_subscription'])
        self.assertEqual(self.repo.get_subscription(sub['id']), before)
        route = self.repo.get_auto_trigger_rule(result['rule_id'])['routes'][0]
        self.assertEqual(route['subscription_risk_mode'], 'inherit_subscription')
        self.assertEqual(route['staking_mode'], 'inherit')
        from pc28touzhu.services.dispatch_service import _route_effective_strategy
        effective=_route_effective_strategy(before['strategy_v2'],route,{'rule_action':{'play_filter_action':'fixed_metric','fixed_metric':'combo'}})
        self.assertEqual(effective['play_filter']['selected_keys'], ['combo:大单'])
        self.assertEqual(result['origin']['adoption_mode'], 'condition_only')

    def test_cross_account_and_cross_site_sources_rejected(self):
        with self.assertRaises(RuleLabError):
            self.service.preview_auto_trigger(self.other, {'origin': self.origin})
        evil = self.repo.create_source_record(owner_user_id=self.uid, source_type='ai_trading_simulator_export',
          name='同名来源', config={'fetch': {'url': 'https://foreign.example/api/export/predictors/15/signals'}})
        p = self.ready(source_id=evil['id'])
        self.assertFalse(p['can_create'])
        with self.assertRaises(RuleLabError):
            self.create(p)

    def test_requires_acknowledgement_and_preserves_frozen_odds(self):
        p = self.ready(stake_amount=2)
        payload = self.request_for(p)
        payload['acknowledge_differences'] = False
        with self.assertRaises(RuleLabError) as cm:
            self.service.create_auto_trigger(self.uid, payload)
        self.assertEqual(cm.exception.code, 'differences_not_acknowledged')
        with sqlite3.connect(self.store.db_path) as c:
            saved = json.loads(c.execute('SELECT settlement_snapshot_json FROM lab_experiments WHERE id=?', (self.eid,)).fetchone()[0])
            saved['resolved_odds']['combo']['大单'] = 4.2
            c.execute('UPDATE lab_experiments SET settlement_snapshot_json=? WHERE id=?', (json.dumps(saved), self.eid))
        result = self.create(self.ready())
        strategy = self.repo.get_subscription(result['subscription_id'])['strategy_v2']
        self.assertEqual(strategy['settlement_policy']['odds_overrides']['combo']['大单'], 4.2)

    def test_favorite_snapshot_works_after_source_experiment_removed(self):
        f = self.service.save_favorite(self.uid, dict(request_id='favorite-save', batch_id=self.batch['id'],
            experiment_id=self.eid, name='候选', notes=''), now=NOW)['favorite']
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('DELETE FROM lab_experiments WHERE id=?', (self.eid,))
        origin = dict(kind='favorite', favorite_id=f['id'], expected_revision=f['revision'])
        result = self.create(self.ready(origin=origin))
        self.assertEqual(result['origin']['source_favorite_id'], f['id'])
        self.assertEqual(result['origin']['source_experiment_id'], self.eid)

    def test_links_paginate_and_detect_rule_and_subscription_changes(self):
        a, b = self.create(), self.create(request_id='create-two')
        result = self.service.auto_trigger_links(self.uid, {'origin': self.origin, 'limit': 1})
        self.assertEqual(result['items'][0]['rule_id'], b['rule_id'])
        self.assertEqual(result['next_cursor'], b['rule_id'])
        with self.repo._connect() as c:
            c.execute("UPDATE auto_trigger_rules SET cooldown_issues=12 WHERE id=?", (a['rule_id'],))
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
        detail = rule_origin(self.repo, self.uid, a['rule_id'], store=self.store)['origin']
        self.assertFalse(detail['condition_changed'])
        self.assertTrue(detail['execution_changed'])

    def test_source_identity_change_is_a_deviation_without_exposing_credentials(self):
        created=self.create()
        with self.repo._connect() as c:
            c.execute('UPDATE signal_sources SET config_json=? WHERE id=?',
                (json.dumps({'fetch':{'url':BASE+'/api/export/predictors/16/signals','headers':{'Authorization':'SECOND_SECRET'}}}),self.signal_source['id']))
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
        origin=rule_origin(self.repo,self.uid,created['rule_id'],store=self.store)['origin']
        self.assertTrue(origin['execution_changed'])
        self.assertTrue(any(d['field']=='source.identity' for d in origin['differences']))
        self.assertNotIn('SECOND_SECRET',json.dumps(origin))

    def kill_group_preview(self,selection,mode='fixed'):
        funds=dict(version=2,mode=mode,play_type='kill_group',initial_capital=100,max_stake=500,selection=selection)
        if mode=='win_streak_roll':funds.update(target_streak=3,roll_mode='chain')
        raw=dict(name='杀组方向',mode='backtest',predictor_id=15,metric='kill_group',stake_amount=3 if mode=='win_streak_roll' else 1,
                 start_date='2026-11-01',end_date='2026-11-30',risk_policy={'version':1,'mode':'round'},staking_policy=funds)
        config=normalize_batch_payload(raw,now=NOW)
        experiments=build_experiments_from_conditions('kill_group',[{'type':'miss_streak','operator':'gte','threshold':3}],
                                                     settlement_rule_ids=['pc28_fullpay_netdisk_regular'])
        b=self.store.create_batch(self.uid,config,'预测来源15',experiments,now=NOW)
        eid=self.store.list_experiments(self.uid,b['id'])[0]['id']
        return self.ready(origin={'kind':'experiment','batch_id':b['id'],'experiment_id':eid})

    def test_kill_group_filter_keeps_selected_direction_through_effective_route(self):
        p=self.kill_group_preview({'mode':'filter','value':'小单'})
        self.assertTrue(p['can_create'],p)
        from pc28touzhu.services.dispatch_service import _route_effective_strategy
        effective=_route_effective_strategy(p['mapped']['subscription'],p['mapped']['rule']['routes'][0],
                                            {'rule_action':p['mapped']['rule']['action']})
        self.assertEqual(effective['play_filter']['selected_keys'],['kill_group:小单'])

    def test_kill_group_fixed_regular_cannot_silently_become_follow(self):
        p=self.kill_group_preview({'mode':'fixed','value':'小单'})
        self.assertFalse(p['can_create'])
        self.assertTrue(any(x['field']=='staking_policy.selection' for x in p['blockers']))

    def test_kill_group_roll_filter_preserves_policy(self):
        p=self.kill_group_preview({'mode':'filter','value':'小单'},mode='win_streak_roll')
        self.assertTrue(p['can_create'],p)
        self.assertEqual(p['mapped']['subscription']['staking_policy']['selection_mode'],'filter')
        self.assertEqual(p['mapped']['subscription']['staking_policy']['fixed_value'],'小单')

    def test_malformed_unrelated_public_sources_do_not_break_preview(self):
        for config in ({'fetch':[]},{'fetch':[1]},{'fetch':{'url':123}},{'fetch':{'url':{'bad':'url'}}}):
            self.repo.create_source_record(owner_user_id=self.other,source_type='ai_trading_simulator_export',
                name='旧异常公开来源',visibility='public',config=config)
        self.assertTrue(self.ready()['can_create'])

    def test_creation_freezes_effective_catalog_odds_without_overrides(self):
        p=self.ready()
        self.assertEqual(p['mapped']['subscription']['settlement_policy']['odds_overrides'],{})
        created=self.create(p)
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
        saved=rule_origin(self.repo,self.uid,created['rule_id'],store=self.store)['origin']['snapshot']
        self.assertEqual(saved['creation_settlement_snapshot'],p['mapped']['settlement_snapshot'])
        self.assertEqual(saved['creation_settlement_snapshot']['resolved_odds']['combo']['大单'],4.32)
        changed=copy.deepcopy(saved['creation_settlement_snapshot']['rule'])
        changed['implemented_odds']['combo']['大单']=9.99
        with patch('pc28touzhu.domain.subscription_strategy.get_settlement_rule',return_value=changed):
            again=rule_origin(self.repo,self.uid,created['rule_id'],store=self.store)['origin']['snapshot']
        self.assertEqual(again['creation_settlement_snapshot'],saved['creation_settlement_snapshot'])


if __name__ == '__main__':
    unittest.main()
