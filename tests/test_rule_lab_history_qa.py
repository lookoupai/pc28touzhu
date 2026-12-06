"""Independent attacks on preparation, retention and subsequent continuation.

All sources and ledgers are disposable SQLite files.  The fixtures intentionally
exercise the public service/worker flow rather than mock a ready manifest.
"""
from __future__ import annotations

import json
import sqlite3
import unittest
from datetime import datetime, timedelta

from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_history import process_jobs
from pc28touzhu.services.rule_lab_history_policy import set_policy
from pc28touzhu.services.rule_lab_retention import maintain
from tests import test_rule_lab_history_integration as integration_fixtures
from tests.test_rule_lab_source import UTC, SHANGHAI, stamp

NOW = integration_fixtures.NOW


class HistoryCrossModuleQATests(unittest.TestCase):
    setUp = integration_fixtures.HistoryIntegrationTests.setUp
    create = integration_fixtures.HistoryIntegrationTests.create
    complete_source_day = integration_fixtures.HistoryIntegrationTests.complete_source_day

    def current(self, study):
        return self.store.get_study(1, study['id'])

    def run_until(self, predicate, *, now=NOW, limit=100):
        # Recreate the worker to test persisted progress, not an in-memory cache.
        for _ in range(limit):
            reference=datetime.fromisoformat(now.replace('Z','+00:00'))
            self._worker_clock=max(reference,getattr(self,'_worker_clock',reference))+timedelta(seconds=1)
            result = RuleLabWorker(self.store, self.source, max_tick_seconds=.5).tick(now=stamp(self._worker_clock))
            if predicate():
                return result
        self.fail('workflow did not finish: %r' % result)

    def prepare_only(self, study):
        for _ in range(50):
            process_jobs(self.store, self.source, now=NOW, limit=100)
            current = self.current(study)
            if current['history']['state'] in ('ready', 'error', 'resource_paused'):
                self.assertEqual(current['history']['state'], 'ready', current)
                return current
        self.fail('preparation did not finish')

    def save_policy(self, enabled, request):
        return set_policy(self.store, 1, dict(request_id=request,
            expected_revision=self.store.storage_status()['policy']['revision'],
            retain_history=enabled, budget_mib=1024, confirm_release=not enabled), now=NOW)

    def test_more_than_ninety_calendar_days_finishes_without_a_daily_plan(self):
        start = datetime(2026, 7, 31, 16, tzinfo=UTC)
        count = 95
        draws, predictions = [], []
        # A small deterministic source with 95 distinct natural days proves the
        # requested range is not truncated at the former 90-day creation limit.
        for n in range(-100, count+1):
            opened = start + (timedelta(seconds=210*n) if n < 0 else timedelta(days=n))
            issue = str(1100+n)
            draws.append(('pc28', issue, opened.astimezone(SHANGHAI).strftime('%Y-%m-%d %H:%M:%S'),
                          17, '{"number":"3+6+8"}', (opened+timedelta(seconds=10)).strftime('%Y-%m-%d %H:%M:%S')))
            predictions.append((1, 'pc28', issue, '大', '单', '大单', 'settled',
                                (opened-timedelta(seconds=120)).strftime('%Y-%m-%d %H:%M:%S'),
                                (opened+timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S')))
        with sqlite3.connect(self.fixture.path) as c:
            c.executemany('INSERT INTO lottery_draws(lottery_type,issue_no,open_time,result_number,source_payload,created_at) VALUES(?,?,?,?,?,?)', draws)
            c.executemany('INSERT INTO predictions(predictor_id,lottery_type,issue_no,prediction_big_small,prediction_odd_even,prediction_combo,status,created_at,settled_at) VALUES(?,?,?,?,?,?,?,?,?)', predictions)
        end = (start.astimezone(SHANGHAI).date()+timedelta(days=count-1)).isoformat()
        study = self.create(enqueue=True, dates=dict(start_date='2026-08-01', end_date=end))
        self.run_until(lambda: self.current(study)['status'] in ('completed', 'error', 'resource_paused'))
        current = self.current(study)
        self.assertEqual(current['status'], 'completed', current)
        self.assertTrue(current['comparable'], current)
        self.assertTrue(all(child['processed_issues'] == count for child in current['children']))
        self.assertEqual(current['history']['through_issue'], str(1100+count-1))
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0], 0)

    def test_paused_prepared_group_survives_explicit_retention_release_and_cleanup(self):
        self.complete_source_day()
        study = self.create(enqueue=True)
        self.prepare_only(study)
        self.store.set_study_state(1, study['id'], 'paused', now=NOW)
        self.save_policy(True, 'qa-retain-history-on')
        self.save_policy(False, 'qa-retain-history-off')
        self.fixture.execute('DELETE FROM predictions')
        self.fixture.execute('DELETE FROM lottery_draws')
        # Cross all maintenance phases while the complete group is paused.
        for n in range(60):
            maintain(self.store, now=stamp(datetime(2026,12,1,12,tzinfo=UTC)+timedelta(minutes=n)), limit=500)
        self.assertTrue(all(child['processed_issues'] == 0 for child in self.current(study)['children']))
        with self.store._connect() as c:
            self.assertGreater(c.execute('SELECT COUNT(*) FROM lab_input_versions WHERE issue_key BETWEEN 1000 AND 1511').fetchone()[0], 0)
        self.store.set_study_state(1, study['id'], 'running', now=NOW)
        self.run_until(lambda: self.current(study)['status'] in ('completed', 'error', 'resource_paused'))
        current = self.current(study)
        self.assertEqual(current['status'], 'completed', current)
        self.assertTrue(current['comparable'], current)
        self.assertFalse(self.store.storage_status()['policy']['retain_history'])

    def test_uninitialized_draft_protects_archive_only_warmup_and_end_boundary(self):
        self.complete_source_day()
        from pc28touzhu.services.rule_lab_archive import ensure_stream, _save_page, read_input
        # Long-term collection can leave only versioned input, with no hot cache.
        with self.store._connect(write=True) as c:
            stream = ensure_stream(c, 1, 0, NOW)
        after = 999
        while after < 1512:
            page = self.source.capture_page(1, after_issue=str(after), limit=200, observed_at=NOW)
            with self.store._connect(write=True) as c:
                _save_page(c, stream, page['draws'], page['predictions'], page['coverage'], NOW)
            after = int(page['next_issue'])
        self.save_policy(True, 'qa-draft-retain-on')
        study = self.create(enqueue=False)
        self.assertEqual(self.current(study)['history']['state'], 'pending')
        self.save_policy(False, 'qa-draft-retain-off')
        for n in range(30):
            maintain(self.store, now=stamp(datetime(2026,12,1,12,tzinfo=UTC)+timedelta(minutes=n)), limit=500)
        with self.store._connect() as c:
            self.assertIsNotNone(read_input(c, 'pc28-upstream', 'draw', 0, 1000),
                                 'A saved draft must pin archive-only warmup before preparation initializes')
            self.assertIsNotNone(read_input(c, 'pc28-upstream', 'prediction', 1, 1000))
            self.assertIsNotNone(read_input(c, 'pc28-upstream', 'draw', 0, 1512),
                                 'The following visible draw proves the complete end date')

    def test_other_batch_revised_cache_cannot_contaminate_frozen_group(self):
        self.complete_source_day()
        study = self.create(enqueue=True)
        self.prepare_only(study)
        self.store.set_study_state(1, study['id'], 'paused', now=NOW)
        self.fixture.execute("UPDATE predictions SET prediction_big_small='小' WHERE issue_no>='1100'")
        # The ordinary source batch consumes the revised source into the shared
        # hot cache while the comparison still owns its original frozen inputs.
        self.store.set_batch_state(1, self.batch['id'], 'running', now=NOW)
        self.run_until(lambda: self.store.get_batch(1, self.batch['id'])['status'] in ('completed', 'error'))
        self.assertEqual(self.store.get_batch(1, self.batch['id'])['status'], 'completed')
        self.store.set_study_state(1, study['id'], 'running', now=NOW)
        self.run_until(lambda: self.current(study)['status'] in ('completed', 'error', 'resource_paused'))
        current = self.current(study)
        self.assertEqual(current['status'], 'completed', current)
        self.assertTrue(current['comparable'], current)
        rows = self.store.study_comparison(1, study['id'])['rows']
        self.assertTrue(all(row['net_profit'] > 0 for row in rows), rows)
        self.assertTrue(all(child['processed_issues'] == 412 for child in current['children']))

    def test_finished_new_group_can_append_beyond_its_original_frozen_cutoff(self):
        self.complete_source_day()
        study = self.create(enqueue=True)
        self.run_until(lambda: self.current(study)['status'] in ('completed', 'error', 'resource_paused'))
        self.assertEqual(self.current(study)['status'], 'completed')
        original_cutoff = self.current(study)['history']['through_issue']
        start = datetime(2026,11,25,16,tzinfo=UTC)
        for n in range(413,824):
            opened = start+timedelta(seconds=210*n)
            self.fixture.draw(1100+n, opened)
            self.fixture.prediction(1100+n, opened)
        preview = self.store.continuation_preview(1, 'study', study['id'], now=NOW)
        self.assertTrue(preview['eligible'], preview)
        self.store.set_continuation(1, 'study', study['id'], dict(request_id='qa-group-enable-capture',
            expected_revision=preview['expected_revision'], capture_enabled=True, compute_enabled=False,
            daily_at='00:10', timezone='Asia/Shanghai'), now=NOW)
        preview = self.store.continuation_preview(1, 'study', study['id'], now=NOW)
        self.store.request_append(1, 'study', study['id'], dict(request_id='qa-group-append-next-day',
            expected_revision=preview['expected_revision'], end_date='2026-11-27'), now=NOW)
        def appended():
            value = self.store.continuation_preview(1, 'study', study['id'], now=NOW)['continuation']
            return value['calculated_through_date'] == '2026-11-27' and not value['active_segment_id']
        self.run_until(appended)
        current = self.current(study)
        self.assertEqual(current['status'], 'completed', current)
        self.assertEqual(current['history']['through_issue'], original_cutoff)
        with self.store._connect() as c:
            series = c.execute("SELECT * FROM lab_series WHERE owner_kind='study' AND owner_id=?", (study['id'],)).fetchone()
            self.assertEqual(series['compute_enabled'], 0)
            self.assertTrue(all(int(self.store.get_work_batch(child['batch_id'])['cursor']['last_issue_no']) > int(original_cutoff)
                                for child in current['children']))


if __name__ == '__main__':
    unittest.main()
