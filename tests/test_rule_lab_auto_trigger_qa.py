"""Independent promotion attacks against real WSGI and disposable SQLite databases."""
from __future__ import annotations

import copy
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from pc28touzhu.api.app import PlatformApiApplication, build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value
from pc28touzhu.domain.rule_lab import build_experiments_from_conditions, normalize_batch_payload
from pc28touzhu.domain.settlement_rules import SETTLEMENT_RULE_CATALOG
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.auto_trigger_service import delete_auto_trigger_rule
from pc28touzhu.services.platform_service import create_subscription
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabError, RuleLabStore
from tests.test_rule_lab_auto_trigger import BASE, NOW, PromotionFixture
from tests.test_rule_lab_source import SourceFixture


class PromotionIndependentQA(PromotionFixture):
    def setUp(self):
        super().setUp()
        self.upstream = SourceFixture(self.root / 'source.db')
        self.upstream.execute('DELETE FROM predictors')
        for pid in (15, 16):
            self.upstream.execute('INSERT INTO predictors VALUES(?,?,?,?,?,?,?)',
                (pid, '预测来源' + str(pid), 'pc28', 1, 1, 'records', 'UPSTREAM_SECRET_SENTINEL'))
        self.service.source = RuleLabSource(self.upstream.path)
        self.app = PlatformApiApplication(self.repo, 'offline-qa-executor', 'qa-session',
                                          rule_lab_service=self.service)

    def request(self, path, body=None, *, user=None, app=None):
        headers = {'HTTP_COOKIE': '%s=%s' % (SESSION_COOKIE_NAME,
            build_session_cookie_value(self.uid if user is None else user, 'qa-session'))}
        env = build_testing_environ(path, method='GET' if body is None else 'POST',
                                    body=body, headers=headers)
        result = {}
        def start(status, response_headers):
            result.update(status=int(status.split()[0]), headers=dict(response_headers))
        raw = b''.join((app or self.app)(env, start))
        result['json'] = json.loads(raw)
        return result

    def existing(self, **strategy):
        value = {'play_filter': {'mode': 'selected', 'selected_keys': ['combo:大单']},
                 'staking_policy': {'mode': 'fixed', 'fixed_amount': 7}, **strategy}
        return create_subscription(self.repo, {'user_id': self.uid, 'source_id': self.signal_source['id'],
            'name': '独立测试方案', 'strategy_v2': value})['item']

    def existing_preview(self, subscription):
        return self.ready(subscription_mode='existing', subscription_id=subscription['id'],
            subscription_name='', stake_amount=None, round_risk=None,
            day_risk={'enabled': False, 'profit_target': 0, 'loss_limit': 0,
                      'hit_rate_gate': {'enabled': False, 'threshold': 0, 'min_settled_count': 20}})

    def kill_origin(self, mode='fixed', selection=None):
        funding = {'version': 2, 'mode': mode, 'initial_capital': 1000, 'max_stake': 500,
                   'selection': selection or {'mode': 'follow'}}
        config = normalize_batch_payload({
            'name': '杀组冻结配置', 'mode': 'backtest', 'predictor_id': 15, 'metric': 'kill_group',
            'stake_amount': 10, 'start_date': '2026-11-01', 'end_date': '2026-11-30',
            'risk_policy': {'version': 1, 'mode': 'round',
                'round': {'enabled': True, 'profit_target': 100, 'loss_limit': 100},
                'day': {'enabled': False}, 'cooldown_issues': 0},
            'staking_policy': funding}, now=NOW)
        definitions = build_experiments_from_conditions('kill_group', [{'type': 'always'}],
            settlement_rule_ids=['pc28_fullpay_netdisk_regular'])
        batch = self.store.create_batch(self.uid, config, '预测来源15', definitions, now=NOW)
        eid = self.store.list_experiments(self.uid, batch['id'])[0]['id']
        return {'kind': 'experiment', 'batch_id': batch['id'], 'experiment_id': eid}

    def origin_detail(self, rid):
        result = self.request('/api/platform/auto-trigger-rules/%s/lab-origin' % rid)
        self.assertEqual(result['status'], 200, result)
        return result['json']['origin']

    def test_same_id_wrong_site_path_or_performance_cannot_be_selected(self):
        cases = [
            ('https://foreign.example/api/export/predictors/15/signals', None),
            (BASE + '/api/export/predictors/16/signals', None),
            (BASE + '/proxy/api/export/predictors/15/signals', None),
            (BASE + '/api/export/predictors/15/signals-extra', None),
            (BASE + '/api/export/predictors/15/signals', BASE + '/api/export/predictors/16/performance'),
            (BASE + '/api/export/predictors/15/signals', 'https://foreign.example/api/export/predictors/15/performance'),
        ]
        for index, (url, performance) in enumerate(cases):
            fetch = {'url': url}
            if performance:
                fetch['performance_url'] = performance
            source = self.repo.create_source_record(owner_user_id=self.uid,
                source_type='ai_trading_simulator_export', name='来源15', config={'fetch': fetch}, status='active')
            with self.subTest(index=index):
                before = self.counts()
                preview = self.ready(source_id=source['id'])
                self.assertNotIn(source['id'], [s['id'] for s in preview['options']['sources']])
                self.assertFalse(preview['can_create'], preview)
                with self.assertRaises(RuleLabError):
                    self.create(preview, 'qa-wrong-source-' + str(index))
                self.assertEqual(self.counts(), before)

    def test_private_source_and_delivery_target_of_other_admin_not_adopted(self):
        other_source = self.repo.create_source_record(owner_user_id=self.other,
            source_type='ai_trading_simulator_export', name='同名私有来源', status='active', visibility='private',
            config={'fetch': {'url': BASE + '/api/export/predictors/15/signals'}})
        other_target = self.repo.create_delivery_target_record(user_id=self.other,
            executor_type='telegram_bot', target_key='foreign', status='active')
        before = self.counts()
        p = self.ready(source_id=other_source['id'])
        self.assertFalse(p['can_create'])
        self.assertNotIn(other_source['id'], [s['id'] for s in p['options']['sources']])
        with self.assertRaises(RuleLabError):
            self.create(p)
        p = self.ready(delivery_target_ids=[other_target['id']])
        self.assertFalse(p['can_create'])
        with self.assertRaises(RuleLabError):
            self.create(p)
        self.assertEqual(self.counts(), before)

    def test_actual_roll_play_not_only_generic_filter_controls_compatibility(self):
        incompatible = (
            {'play_filter': {'mode': 'selected', 'selected_keys': ['big_small:大']},
             'staking_policy': {'mode': 'fixed', 'fixed_amount': 1}},
            {'staking_policy': {'mode': 'win_streak_roll', 'structure': 'single_play',
                                'play_type': 'big_small', 'selection_mode': 'follow', 'base_amount': 10}},
        )
        for index, strategy in enumerate(incompatible):
            sub = self.existing(**strategy)
            before = self.repo.get_subscription(sub['id'])
            with self.subTest(index=index):
                p = self.existing_preview(sub)
                self.assertFalse(p['can_create'], p)
                self.assertTrue(p['blockers'])
                with self.assertRaises(RuleLabError):
                    self.create(p, 'qa-play-' + str(index))
                self.assertEqual(self.repo.get_subscription(sub['id']), before)

    def test_combo_can_adopt_split_roll_only_with_explicit_composition_difference(self):
        # Scope clarification: a two-leg roll consumes a combo signal, so it is compatible
        # for condition-only adoption; the displayed execution composition must remain explicit.
        sub = self.existing(staking_policy={'mode': 'win_streak_roll', 'structure': 'A', 'base_amount': 10})
        before = self.repo.get_subscription(sub['id'])
        p = self.existing_preview(sub)
        self.assertTrue(p['can_create'], p)
        self.assertEqual(p['mapped']['subscription']['staking_policy']['structure'], 'A')
        messages = ' '.join(item['message'] for item in p['differences'])
        self.assertRegex(messages, '双腿|两腿|主注.*辅注')
        result = self.create(p, 'qa-split-condition-only')
        self.assertEqual(result['origin']['adoption_mode'], 'condition_only')
        self.assertEqual(self.repo.get_subscription(sub['id']), before)

    def test_concurrent_identical_request_commits_one_complete_creation(self):
        payload = self.request_for(self.ready(), 'qa-concurrent')
        barrier = threading.Barrier(3)
        before = self.counts()
        def submit(_):
            local = copy.copy(self.service)
            local.platform_repository = DatabaseRepository(self.repo.db_path, busy_timeout_seconds=5)
            barrier.wait(timeout=5)
            return local.create_auto_trigger(self.uid, copy.deepcopy(payload))
        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(submit, range(3)))
        self.assertEqual(len({r['rule_id'] for r in results}), 1)
        self.assertEqual(sum(r['created'] for r in results), 1)
        after = self.counts()
        for name in ('user_subscriptions', 'auto_trigger_rules', 'auto_trigger_rule_routes', 'auto_trigger_lab_origins'):
            self.assertEqual(after[name] - before[name], 1, name)
        self.assertEqual(after['execution_jobs'], before['execution_jobs'])

    def test_failure_after_rule_insert_rolls_back_new_source_subscription_and_routes(self):
        batch, eid = self.batch_for(pid=16)
        p = self.ready(origin={'kind': 'experiment', 'batch_id': batch['id'], 'experiment_id': eid})
        before = self.counts()
        create_rule = DatabaseRepository.create_auto_trigger_rule_record
        def fail_after_insert(repository, **kwargs):
            create_rule(repository, **kwargs)
            raise RuntimeError('qa-storage-failure-after-rule')
        with patch.object(DatabaseRepository, 'create_auto_trigger_rule_record', fail_after_insert):
            with self.assertRaisesRegex(RuntimeError, 'qa-storage-failure'):
                self.create(p, 'qa-rollback')
        self.assertEqual(self.counts(), before)
        # Same request remains usable after rollback; no half-written receipt owns it.
        created = self.create(p, 'qa-rollback')
        self.assertTrue(created['created'])
        self.assertTrue(created['created_source'])

    def test_changed_subscription_strategy_invalidates_preview_without_writes(self):
        sub = self.existing()
        p = self.existing_preview(sub)
        current = self.repo.get_subscription(sub['id'])
        changed = copy.deepcopy(current['strategy_v2'])
        changed['staking_policy']['fixed_amount'] = 8
        with self.repo._connect() as c:
            c.execute('UPDATE user_subscriptions SET strategy_json=? WHERE id=?', (json.dumps(changed), sub['id']))
        before = self.counts()
        with self.assertRaises(RuleLabError) as cm:
            self.create(p, 'qa-stale-strategy')
        self.assertEqual(cm.exception.code, 'stale_preview')
        self.assertEqual(self.counts(), before)

    def test_revoked_public_predictor_blocks_new_creation_but_not_committed_retry(self):
        p = self.ready()
        payload = self.request_for(p, 'qa-revoked')
        created = self.service.create_auto_trigger(self.uid, payload)
        self.upstream.execute('UPDATE predictors SET share_predictions=0 WHERE id=15')
        before = self.counts()
        retried = self.service.create_auto_trigger(self.uid, payload)
        self.assertEqual(retried['rule_id'], created['rule_id'])
        self.assertFalse(retried['created'])
        with self.assertRaises(RuleLabError):
            self.preview()
        self.assertEqual(self.counts(), before)

    def test_same_catalog_id_with_different_refund_semantics_blocks_full_mapping(self):
        original = SETTLEMENT_RULE_CATALOG['pc28_netdisk_regular']
        changed = copy.deepcopy(original)
        changed['metric_settlement']['combo']['on_hit_refund_sum_values'] = [13, 14]
        before = self.counts()
        with patch.dict(SETTLEMENT_RULE_CATALOG, {'pc28_netdisk_regular': changed}):
            p = self.ready()
            self.assertFalse(p['can_create'], 'Frozen refund semantics must not silently become current catalog semantics')
            self.assertTrue(p['blockers'])
            with self.assertRaises(RuleLabError):
                self.create(p, 'qa-refund')
        self.assertEqual(self.counts(), before)

    def test_deleted_rule_receipt_does_not_resurrect_and_origin_link_is_tombstone(self):
        p = self.ready()
        payload = self.request_for(p, 'qa-deleted-rule')
        created = self.service.create_auto_trigger(self.uid, payload)
        self.repo.update_auto_trigger_rule_status(rule_id=created['rule_id'], user_id=self.uid, status='archived')
        self.assertTrue(delete_auto_trigger_rule(self.repo, rule_id=created['rule_id'], user_id=self.uid)['deleted'])
        before = self.counts()
        result = self.service.create_auto_trigger(self.uid, payload)
        self.assertFalse(result['created'])
        self.assertTrue(result['rule_deleted'])
        self.assertEqual(result['status'], 'deleted')
        self.assertIsNone(result['rule_url'])
        self.assertEqual(self.counts(), before)
        link = self.service.auto_trigger_links(self.uid, {'origin': self.origin})['items'][0]
        self.assertEqual(link['rule_status'], 'deleted')
        self.assertFalse(link['rule_url'])

    def test_definition_drift_distinguishes_names_conditions_actions_and_subscriptions(self):
        created = self.create(request_id='qa-drift')
        rid = created['rule_id']
        initial = self.origin_detail(rid)
        self.assertFalse(initial['condition_changed'])
        self.assertFalse(initial['execution_changed'])
        with self.repo._connect() as c:
            c.execute('UPDATE auto_trigger_rules SET name=? WHERE id=?', ('仅改显示名', rid))
        renamed = self.origin_detail(rid)
        self.assertFalse(renamed['condition_changed'])
        self.assertFalse(renamed['execution_changed'])
        rule = self.repo.get_auto_trigger_rule(rid)
        condition = copy.deepcopy(rule['conditions'])
        condition[0]['threshold'] = 36
        action = {**rule['action'], 'dispatch_latest_signal': False}
        with self.repo._connect() as c:
            c.execute('UPDATE auto_trigger_rules SET conditions_json=?,action_json=? WHERE id=?',
                      (json.dumps(condition), json.dumps(action), rid))
        modified = self.origin_detail(rid)
        self.assertTrue(modified['condition_changed'])
        self.assertTrue(modified['execution_changed'])
        self.assertEqual(modified['original_condition']['threshold'], 35)
        self.assertEqual(modified['snapshot']['experiment']['condition']['threshold'], 35)
        self.assertTrue(modified['differences'])

    def test_origin_http_get_never_initializes_or_creates_lab_store(self):
        rid = self.create(request_id='qa-readonly')['rule_id']
        with patch.object(RuleLabStore, 'initialize', side_effect=AssertionError('GET must not initialize ledger')):
            detail = self.origin_detail(rid)
        self.assertEqual(detail['source_available'], True)
        self.assertEqual(detail['source_experiment_id'], self.eid)
        missing = self.root / 'missing-lab-directory'
        app = PlatformApiApplication(self.repo, 'offline', 'qa-session')
        with patch.dict(os.environ, {'RULE_LAB_DATA_DIR': str(missing)}), \
             patch.object(RuleLabStore, 'initialize', side_effect=AssertionError('Lazy origin read must not run DDL')):
            response = self.request('/api/platform/auto-trigger-rules/%s/lab-origin' % rid, app=app)
        self.assertEqual(response['status'], 200, response)
        self.assertIsNone(response['json']['origin']['source_available'])
        self.assertFalse(missing.exists())

    def test_retargeted_source_id_is_visible_as_execution_drift(self):
        created = self.create(request_id='qa-source-drift')
        config = copy.deepcopy(self.signal_source['config'])
        config['fetch']['url'] = BASE + '/api/export/predictors/16/signals?view=latest'
        with self.repo._connect() as c:
            c.execute('UPDATE signal_sources SET config_json=? WHERE id=?',
                      (json.dumps(config), self.signal_source['id']))
        detail = self.origin_detail(created['rule_id'])
        self.assertTrue(detail['execution_changed'], 'Same numeric source ID now serves a different predictor')
        self.assertTrue(any('source' in x['field'] for x in detail['differences']))
        self.assertNotIn('SECRET_SENTINEL', json.dumps(detail))

    def test_favorite_creation_does_not_claim_deleted_experiment_is_available(self):
        favorite = self.service.save_favorite(self.uid, {
            'request_id': 'qa-favorite-origin', 'batch_id': self.batch['id'], 'experiment_id': self.eid,
            'name': '独立快照', 'notes': ''}, now=NOW)['favorite']
        with sqlite3.connect(self.store.db_path) as c:
            c.execute('DELETE FROM lab_experiments WHERE id=?', (self.eid,))
        origin = {'kind': 'favorite', 'favorite_id': favorite['id'], 'expected_revision': favorite['revision']}
        result = self.create(self.ready(origin=origin), 'qa-favorite-no-experiment')
        self.assertIsNot(result['origin']['source_available'], True)
        self.assertIsNone(result['origin']['experiment_url'])
        detail = self.origin_detail(result['rule_id'])
        self.assertFalse(detail['source_available'])
        self.assertEqual(detail['snapshot']['experiment']['condition']['threshold'], 35)

    def test_foreign_origin_lookup_and_client_secret_or_condition_injection_rejected(self):
        rid = self.create(request_id='qa-owned')['rule_id']
        response = self.request('/api/platform/auto-trigger-rules/%s/lab-origin' % rid, user=self.other)
        self.assertIn(response['status'], (403, 404), response)
        p = self.ready()
        before = self.counts()
        for extra in ({'user_id': self.other}, {'condition': {'type': 'always'}},
                      {'fetch_url': 'https://foreign.example/secret'}, {'status': 'active'}):
            body = self.request_for(p, 'qa-injection')
            body.update(extra)
            response = self.request('/api/platform/rule-lab/auto-trigger-create', body)
            self.assertEqual(response['status'], 400, response)
            self.assertEqual(self.counts(), before)
        rendered = json.dumps(p) + json.dumps(self.origin_detail(rid))
        self.assertNotIn('SECRET_SENTINEL', rendered)
        self.assertNotIn('UPSTREAM_SECRET_SENTINEL', rendered)
        self.assertNotIn('Authorization', rendered)

    def test_malformed_origin_kind_is_client_error_not_server_error(self):
        before = self.counts()
        for kind in ([], {}, ['experiment'], {'kind': 'experiment'}, True, 1):
            payload = {'origin': {**self.origin, 'kind': kind}}
            response = self.request('/api/platform/rule-lab/auto-trigger-preview', payload)
            self.assertEqual(response['status'], 400, response)
        self.assertEqual(self.counts(), before)

    def test_json_roundtripped_fullpay_catalog_is_not_a_semantic_change(self):
        p = self.ready(origin=self.kill_origin())
        self.assertTrue(p['can_create'], p['blockers'])
        created = self.create(p, 'qa-kill-fullpay-json')
        sub = self.repo.get_subscription(created['subscription_id'])
        self.assertEqual(sub['strategy_v2']['settlement_policy']['settlement_rule_id'], 'pc28_fullpay_netdisk_regular')
        self.assertEqual(sub['strategy_v2']['staking_policy']['fixed_amount'], 10)

    def test_kill_filter_never_expands_to_every_source_direction(self):
        for mode in ('fixed', 'martingale'):
            with self.subTest(mode=mode):
                p = self.ready(origin=self.kill_origin(mode, {'mode': 'filter', 'value': '小双'}))
                self.assertTrue(p['can_create'], p['blockers'])
                self.assertEqual(p['mapped']['subscription']['play_filter']['selected_keys'], ['kill_group:小双'])
                created = self.create(p, 'qa-kill-filter-' + mode)
                rule = self.repo.get_auto_trigger_rule(created['rule_id'])
                self.assertEqual(rule['routes'][0]['play_filter_mode'], 'keep',
                                 'A route must not widen the deliberately filtered subscription')

    def test_fixed_kill_selection_in_plain_staking_is_blocked_if_not_expressible(self):
        p = self.ready(origin=self.kill_origin('fixed', {'mode': 'fixed', 'value': '小双'}))
        self.assertFalse(p['can_create'], 'A fixed bet direction cannot silently become follow or filter')
        self.assertTrue(any('selection' in item['field'] for item in p['blockers']))

    def test_kill_roll_fixed_and_filter_keep_their_distinct_selection_modes(self):
        for selection in ('fixed', 'filter'):
            with self.subTest(selection=selection):
                p = self.ready(origin=self.kill_origin('win_streak_roll', {'mode': selection, 'value': '小双'}))
                self.assertTrue(p['can_create'], p['blockers'])
                staking = p['mapped']['subscription']['staking_policy']
                self.assertEqual(staking['structure'], 'single_play')
                self.assertEqual(staking['play_type'], 'kill_group')
                self.assertEqual(staking['selection_mode'], selection)
                self.assertEqual(staking['fixed_value'], '小双')


if __name__ == '__main__':
    import unittest
    unittest.main()
