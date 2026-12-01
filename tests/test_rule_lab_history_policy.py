"""Long-term input storage and bounded capture use disposable SQLite only."""
import importlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.services.rule_lab_store import RuleLabStore, RuleLabError
from tests.test_rule_lab_source import SourceFixture, stamp

NOW = '2026-11-28T12:00:00Z'
MIB = 1024 * 1024


class HistoryPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = RuleLabStore(Path(self.tmp.name) / 'lab' / 'lab.db')
        self.store.initialize()

    def module(self):
        self.assertIn('policy', self.store.storage_status(),
                      'Storage must expose the explicit disabled-by-default input policy')
        return importlib.import_module('pc28touzhu.services.rule_lab_history_policy')

    def settings(self):
        return self.store.storage_status()['policy']

    def save(self, enabled, *, request='storage-policy-request-1', revision=None, budget=1024, confirm=False):
        module = self.module()
        payload = dict(request_id=request, expected_revision=revision or self.settings()['revision'],
                       retain_history=enabled, budget_mib=budget, confirm_release=confirm)
        return module.set_policy(self.store, 1, payload, now=NOW), payload

    def batch(self, pid=1, user_id=1, name='source'):
        cfg = normalize_batch_payload(dict(name=name, mode='backtest', predictor_id=pid,
            metric='big_small', start_date='2026-11-26', end_date='2026-11-26'), now=NOW)
        return self.store.create_batch(user_id, cfg, name, build_experiments('big_small')[:1], now=NOW)

    def test_default_disabled_and_constructor_budget_is_not_replaced(self):
        self.module()
        self.assertFalse(self.settings()['retain_history'])
        self.assertEqual(self.settings()['budget_mib'], 1024)
        small = RuleLabStore(Path(self.tmp.name) / 'small' / 'lab.db', budget_bytes=2 * MIB)
        small.initialize()
        self.assertEqual(small.storage_status()['policy']['budget_mib'], 2)
        self.assertGreater(self.store.storage_status()['filesystem_free_bytes'], 0)

    def test_policy_persists_with_revision_and_original_request_receipt(self):
        first, payload = self.save(True, budget=2048)
        self.assertTrue(first['created'])
        self.assertTrue(first['storage']['policy']['retain_history'])
        second = self.module().set_policy(self.store, 1, payload, now=NOW)
        self.assertFalse(second['created'])
        self.assertEqual(second['storage']['policy'], first['storage']['policy'])
        reopened = RuleLabStore(self.store.db_path)
        self.assertEqual(reopened.storage_status()['policy']['budget_mib'], 2048)
        with self.assertRaises(RuleLabError) as caught:
            self.module().set_policy(self.store, 1, dict(payload, budget_mib=1024), now=NOW)
        self.assertEqual(caught.exception.code, 'request_conflict')

    def test_close_requires_confirmation_and_stale_save_is_rejected(self):
        old = self.module().public_policy(None, default_budget_bytes=1024 * MIB)['revision']
        self.save(True)
        with self.assertRaises(RuleLabError) as caught:
            self.save(False, request='close-no-confirmation')
        self.assertEqual(caught.exception.code, 'confirmation_required')
        self.assertTrue(self.settings()['retain_history'])
        with self.assertRaises(RuleLabError) as caught:
            self.save(False, request='close-stale-version', revision=old, confirm=True)
        self.assertEqual(caught.exception.code, 'stale_revision')
        result, _ = self.save(False, request='close-explicitly-confirmed', confirm=True)
        self.assertFalse(result['storage']['policy']['retain_history'])

    def test_budget_validation_is_atomic_and_cannot_overpromise_disk(self):
        self.module()
        original = self.settings()
        for value in (True, 63, 1048577, 64.5, '2048'):
            with self.subTest(value=value), self.assertRaises(RuleLabError):
                self.save(True, request='invalid-budget-value', budget=value)
        module = self.module()
        with patch.object(module.shutil, 'disk_usage', return_value=type('D', (), {'free':128 * MIB})()):
            with self.assertRaises(RuleLabError) as caught:
                self.save(True, request='physical-space-short', budget=1024)
        self.assertEqual(caught.exception.code, 'storage_limit')
        self.assertEqual(self.settings(), original)

    def test_increase_budget_remains_possible_when_old_budget_is_full(self):
        self.module()
        self.store.budget_bytes = 1024
        result, _ = self.save(False, request='budget-control-recovery', budget=2048)
        self.assertEqual(result['storage']['policy']['budget_mib'], 2048)

    def test_long_term_inputs_survive_cleanup_but_closed_rows_do_not(self):
        module = self.module()
        batch = self.batch()
        from pc28touzhu.services.rule_lab_archive import ensure_stream, _save_page
        with self.store._connect(write=True) as c:
            stream = ensure_stream(c, 1, 0, NOW)
            draw = dict(issue_no='1000', open_at='2026-10-01T00:00:00Z', source_created_at=NOW,
                        observed_at=NOW, triplet=[3,6,8], input_hash='test-draw')
            prediction = dict(predictor_id=1, issue_no='1000', created_at=NOW, settled_at=NOW,
                observed_at=NOW, status='settled', big_small='大', odd_even='单', combo='大单', input_hash='test-prediction')
            _save_page(c, stream, [draw], [prediction], [dict(issue_no='1000', **{'class':'present'})], NOW)
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",
                (json.dumps(dict(last_issue_no='2000', replay_complete=True, retention_v1=dict(frontier_verified=True))), batch['id']))
        self.save(True)
        from pc28touzhu.services.rule_lab_retention import maintain
        for _ in range(30): maintain(self.store, now=NOW, limit=100)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_input_versions WHERE issue_key=1000').fetchone()[0], 2)
            self.assertEqual(module.retained_source_ids(c), {1})
        self.save(False, request='release-history-inputs', confirm=True)
        for _ in range(30): maintain(self.store, now='2026-11-28T12:02:00Z', limit=100)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_input_versions WHERE issue_key=1000').fetchone()[0], 0)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_experiments').fetchone()[0], 1)

    def test_status_only_lists_requesters_referenced_sources(self):
        module = self.module()
        self.batch(1, 1, 'my-source')
        self.batch(2, 2, 'private-other-source')
        self.save(True)
        visible = module.history_status(self.store, user_id=1)
        self.assertEqual([r['predictor_id'] for r in visible['sources']], [1])
        self.assertNotIn('private-other-source', json.dumps(visible))
        self.assertEqual(module.history_status(self.store)['sources'], [])
        self.assertEqual(visible['sources'][0]['coverage_state'], 'unverified')


class HistoryCaptureTests(HistoryPolicyTests):
    def source_fixture(self, base=1100):
        fixture = SourceFixture(Path(self.tmp.name) / 'source.db')
        fixture.execute('CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT)')
        start = datetime(2026,11,25,16,tzinfo=timezone.utc)
        for index in range(-100,15):
            opened = start + timedelta(seconds=210 * index)
            fixture.draw(base+index, opened)
            fixture.prediction(base+index, opened)
        from pc28touzhu.services.rule_lab_source import RuleLabSource
        return fixture, RuleLabSource(fixture.path), start

    def test_disabled_capture_does_not_read_source_or_change_schedules(self):
        module = self.module()
        self.batch()
        class NeverRead:
            def __getattr__(self, name): raise AssertionError('Disabled policy read source: ' + name)
        result = module.process_retained_sources(self.store, NeverRead(), now=NOW)
        self.assertEqual(result['processed_periods'], 0)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0], 0)

    def test_capture_is_bounded_and_continues_past_old_unknown_prediction(self):
        module = self.module()
        self.batch()
        fixture, source, start = self.source_fixture()
        fixture.execute("DELETE FROM predictions WHERE issue_no='1000'")
        fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-25')")
        self.save(True)
        for _ in range(35):
            value = module.process_retained_sources(self.store, source, now=NOW, limit=10)
            self.assertLessEqual(value['processed_periods'], 10)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertIsNotNone(read_input(c, 'pc28-upstream', 'prediction', 1, 1114))
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0], 0)
            source_row = c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=1').fetchone()
            self.assertIn(source_row['state'], ('partial','archive_gap'))
        visible = module.history_status(self.store, user_id=1)
        self.assertNotEqual(visible['sources'][0]['coverage_state'], 'complete')

    def test_no_reference_stops_new_capture_without_releasing_existing_history(self):
        module = self.module()
        batch = self.batch()
        fixture, source, start = self.source_fixture()
        self.save(True)
        for _ in range(5): module.process_retained_sources(self.store, source, now=NOW)
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='deleting' WHERE id=?", (batch['id'],))
        opened = start + timedelta(seconds=210*15)
        fixture.draw(1115,opened);fixture.prediction(1115,opened)
        for _ in range(3): module.process_retained_sources(self.store, source, now=NOW)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertIsNone(read_input(c,'pc28-upstream','prediction',1,1115))
            self.assertIn(1,module.retained_source_ids(c))

    def test_pending_prediction_is_refreshed_after_forward_capture_catches_up(self):
        module = self.module()
        self.batch()
        fixture, source, start = self.source_fixture()
        fixture.execute("UPDATE predictions SET status='pending',settled_at=NULL WHERE issue_no='1114'")
        self.save(True)
        for _ in range(4): module.process_retained_sources(self.store, source, now=NOW)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertIsNone(read_input(c,'pc28-upstream','prediction',1,1114)['settled_at'])
        fixture.execute("UPDATE predictions SET status='settled',settled_at='2026-11-26 04:00:00' WHERE issue_no='1114'")
        for _ in range(4): module.process_retained_sources(self.store, source, now='2026-11-28T12:00:20Z')
        with self.store._connect() as c:
            self.assertIsNotNone(read_input(c,'pc28-upstream','prediction',1,1114)['settled_at'])

    def test_new_earlier_experiment_extends_backfill_without_resetting_forward_watermark(self):
        module = self.module()
        self.batch()
        fixture, source, start = self.source_fixture(base=11000)
        self.save(True)
        for _ in range(4): module.process_retained_sources(self.store, source, now=NOW)
        for index in range(-520,-100):
            opened=start+timedelta(seconds=210*index)
            fixture.draw(11000+index,opened);fixture.prediction(11000+index,opened)
        cfg=normalize_batch_payload(dict(name='earlier source',mode='backtest',predictor_id=1,
            metric='big_small',start_date='2026-11-25',end_date='2026-11-26'),now=NOW)
        self.store.create_batch(1,cfg,'source',build_experiments('big_small')[:1],now=NOW)
        for _ in range(10): module.process_retained_sources(self.store, source, now=NOW)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertIsNotNone(read_input(c,'pc28-upstream','prediction',1,10500))
            row=c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=1').fetchone()
            self.assertEqual(row['source_after_issue'],11014)

    def test_recent_unknown_input_is_rechecked_and_success_clears_transient_error(self):
        module=self.module();self.batch()
        fixture,source,start=self.source_fixture()
        fixture.execute("DELETE FROM predictions WHERE issue_no='1114'")
        fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-25')")
        self.save(True)
        for _ in range(4):module.process_retained_sources(self.store,source,now=NOW)
        with self.store._connect() as c:
            initial=dict(c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=1').fetchone())
        self.assertEqual(initial['gap_periods'],1)
        fixture.prediction(1114,start+timedelta(seconds=210*14))
        for _ in range(5):module.process_retained_sources(self.store,source,now='2026-11-28T12:00:20Z')
        with self.store._connect() as c:
            after=dict(c.execute('SELECT * FROM lab_history_sources WHERE predictor_id=1').fetchone())
        self.assertEqual(after['gap_periods'],0)
        self.assertEqual(after['stored_periods'],115)
        self.assertEqual(after['error'],'')
        with patch.object(source,'get_predictor',side_effect=RuleLabError('source_unavailable','temporary outage',503)):
            module.process_retained_sources(self.store,source,now='2026-11-28T12:00:40Z')
        for _ in range(3):module.process_retained_sources(self.store,source,now='2026-11-28T12:01:00Z')
        visible=module.history_status(self.store,user_id=1)
        self.assertEqual(visible['sources'][0]['error'],'')
        self.assertEqual(visible['sources'][0]['stored_periods'],115)

    def test_idle_capture_waits_before_reading_same_source_again(self):
        module=self.module();self.batch()
        fixture,source,start=self.source_fixture()
        self.save(True)
        for _ in range(4):module.process_retained_sources(self.store,source,now=NOW)
        with patch.object(source,'get_predictor',side_effect=AssertionError('caught-up source polled too soon')):
            result=module.process_retained_sources(self.store,source,now=NOW)
        self.assertEqual(result['processed_periods'],0)

    def test_reenable_recollects_inputs_cleaned_while_disabled(self):
        module=self.module();batch=self.batch()
        fixture,source,start=self.source_fixture()
        self.save(True)
        for _ in range(4):module.process_retained_sources(self.store,source,now=NOW)
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",
                (json.dumps(dict(last_issue_no='1114',replay_complete=True,retention_v1=dict(frontier_verified=True))),batch['id']))
        self.save(False,request='disable-before-cleanup',confirm=True)
        from pc28touzhu.services.rule_lab_retention import maintain
        for _ in range(20):maintain(self.store,now='2026-11-28T12:02:00Z',limit=500)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertIsNone(read_input(c,'pc28-upstream','prediction',1,1000))
        visible=module.history_status(self.store,user_id=1)
        self.assertEqual(visible['sources'][0]['stored_periods'],100)
        self.save(True,request='reenable-after-cleanup')
        for _ in range(8):module.process_retained_sources(self.store,source,now='2026-11-28T12:03:00Z')
        with self.store._connect() as c:
            self.assertIsNotNone(read_input(c,'pc28-upstream','prediction',1,1000))
        self.assertEqual(module.history_status(self.store,user_id=1)['sources'][0]['stored_periods'],115)

