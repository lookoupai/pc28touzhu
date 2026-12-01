"""An older continuation consumer repairs missing rows in a newer shared stream."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pc28touzhu.services import rule_lab_archive as archive
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests.test_rule_lab_series import completed_baseline
from tests.test_rule_lab_source import SourceFixture, stamp
from tests import test_rule_lab_continuous_worker as continuous

NOW = '2026-11-28T04:00:00Z'


class CaptureGapTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.store = RuleLabStore(root / 'lab.db')
        self.store.initialize()
        self.batch = completed_baseline(self.store)
        self.fixture = SourceFixture(root / 'source.db')
        self.source = RuleLabSource(self.fixture.path)
        opened = datetime(2026, 11, 26, 15, 59, tzinfo=timezone.utc)
        for issue in range(1101, 1502):
            at = opened + timedelta(seconds=210 * (issue - 1100))
            self.fixture.draw(issue, at, (1, 3, 5))
            self.fixture.prediction(issue, at)
        # A stream already caught up before this older consumer was adopted.
        with self.store._connect(write=True) as c:
            self.stream = archive.ensure_stream(c, 1, 1400, NOW)
        self.capture(1400)
        preview = self.store.continuation_preview(1, 'batch', self.batch['id'], now=NOW)
        self.store.set_continuation(1, 'batch', self.batch['id'], dict(
            request_id='adopt-older-consumer', expected_revision=preview['expected_revision'],
            capture_enabled=True, compute_enabled=True, daily_at='00:10', timezone='Asia/Shanghai'), now=NOW)
        self.even_revision()

    def even_revision(self):
        with self.store._connect(write=True) as c:
            c.execute('UPDATE lab_capture_streams SET revision=revision+revision%2 WHERE id=?', (self.stream['id'],))

    def capture(self, after, limit=200):
        page = self.source.capture_page(1, after_issue=str(after), limit=limit, observed_at=NOW)
        with self.store._connect() as c:
            current = dict(c.execute('SELECT * FROM lab_capture_streams WHERE id=?', (self.stream['id'],)).fetchone())
        return self.store.commit_capture(current['id'], current['revision'], now=NOW,
            **{key: page[key] for key in ('draws', 'predictions', 'coverage', 'next_issue', 'highest_seen_issue', 'source_identity')})

    def task(self):
        return self.store.capture_work_items(now=NOW)[0]

    def test_older_consumer_repairs_unrecorded_prefix_without_rewinding_shared_watermarks(self):
        before = self.store.get_experiment_detail(1, self.batch['id'], self.store.list_experiments(1, self.batch['id'])[0]['id'])
        task = self.task()
        self.assertEqual(task['capture_after_issue'], 1100)
        self.capture(task['capture_after_issue'])
        self.even_revision()
        self.assertEqual(self.task()['capture_after_issue'], 1300)
        self.capture(1300)
        with self.store._connect() as c:
            stream = c.execute('SELECT * FROM lab_capture_streams WHERE id=?', (task['id'],)).fetchone()
            self.assertEqual(stream['after_issue'], 1501)
            self.assertEqual(stream['covered_through_issue'], 1501)
            self.assertEqual(c.execute('SELECT COUNT(DISTINCT issue_key) FROM lab_input_coverage WHERE stream_id=? AND issue_key BETWEEN 1101 AND 1501', (task['id'],)).fetchone()[0], 401)
        self.assertEqual(self.store.get_experiment_detail(1, self.batch['id'], before['experiment']['id']), before)

    def test_interior_gap_is_found_even_when_first_required_row_is_present(self):
        self.capture(1100, limit=1)
        self.capture(1200)
        self.even_revision()
        self.assertEqual(self.task()['capture_after_issue'], 1101)

    def test_study_children_are_required_consumers_and_disabled_capture_is_ignored(self):
        with self.store._connect(write=True) as c:
            c.execute("INSERT INTO lab_studies(id,user_id,request_id,name,source_batch_id,request_hash,created_at,updated_at) VALUES(1,1,'gap-study','older comparison',?,'test',?,?)", (self.batch['id'], NOW, NOW))
            c.execute("INSERT INTO lab_study_batches(study_id,batch_id,variant_key,position,label,change_json) VALUES(1,?,'baseline',0,'baseline','{}')", (self.batch['id'],))
            c.execute("UPDATE lab_series SET owner_kind='study',owner_id=1")
        self.assertEqual(self.task()['capture_after_issue'], 1100)
        with self.store._connect(write=True) as c:
            c.execute('UPDATE lab_series SET capture_enabled=0')
        self.assertEqual(self.store.capture_work_items(now=NOW), [])

    def test_unrecoverable_history_does_not_starve_forward_capture(self):
        task = self.task()
        self.assertEqual(task['capture_after_issue'], 1100)
        # The source can explicitly report a real missing period; never invent a prediction.
        self.store.commit_capture(task['id'], task['revision'], draws=[], predictions=[],
            coverage=[dict(issue_no='1101', **{'class': 'archive_gap'})], next_issue='1101',
            highest_seen_issue='1600', now=NOW)
        self.assertEqual(self.task()['capture_after_issue'], 1501)
        with self.store._connect() as c:
            self.assertIsNone(archive.read_input(c, 'pc28-upstream', 'prediction', 1, 1101))

    def test_consumed_history_is_not_recaptured(self):
        with self.store._connect(write=True) as c:
            row = c.execute('SELECT cursor_json FROM lab_batches WHERE id=?', (self.batch['id'],)).fetchone()
            cursor = json.loads(row[0]); cursor['last_issue_no'] = '1501'
            c.execute('UPDATE lab_batches SET cursor_json=? WHERE id=?', (json.dumps(cursor), self.batch['id']))
        self.assertGreaterEqual(self.task()['capture_after_issue'], 1481)


class StudyGapWorkerTests(unittest.TestCase):
    setUp = continuous.ContinuousWorkerTests.setUp
    make_baseline = continuous.ContinuousWorkerTests.make_baseline
    clock = continuous.ContinuousWorkerTests.clock
    tick_until = continuous.ContinuousWorkerTests.tick_until

    def test_late_study_resumes_all_children_after_missing_input_is_recaptured(self):
        store, batch_id = self.make_baseline('late-study', combo=True)
        study = store.create_study(1, batch_id, 'older group', 'late-study-create', now=self.clock())['study']
        # This is an existing result-only comparison joining an already newer
        # shared stream. New prepared groups establish their own earlier stream
        # and are covered by the history-to-continuation integration tests.
        from tests.test_rule_lab_comparison import existing_legacy_group
        existing_legacy_group(store, study['id'])
        store.set_study_state(1, study['id'], 'running', now=self.clock())
        self.tick_until(store, lambda: store.get_study(1, study['id'])['status'] == 'completed')
        for issue in range(1108, 1161):
            at = datetime(2026, 12, 1, 16, 7, tzinfo=timezone.utc) + timedelta(seconds=210 * (issue - 1108))
            self.fixture.draw(issue, at)
            self.fixture.prediction(issue, at)
        with store._connect(write=True) as c:
            stream = archive.ensure_stream(c, 1, 1140, self.clock())
        page = self.source.capture_page(1, after_issue='1140', observed_at=self.clock())
        store.commit_capture(stream['id'], stream['revision'], now=self.clock(),
            **{key: page[key] for key in ('draws', 'predictions', 'coverage', 'next_issue', 'highest_seen_issue', 'source_identity')})
        preview = store.continuation_preview(1, 'study', study['id'], now=self.clock())
        self.assertTrue(preview['eligible'], preview)
        store.set_continuation(1, 'study', study['id'], dict(
            request_id='late-study-configure', expected_revision=preview['expected_revision'],
            capture_enabled=True, compute_enabled=True, daily_at='00:10', timezone='Asia/Shanghai'), now=self.clock())
        # Study setup may have populated shared cache while running its base
        # histories. Reproduce retention of the now-missing, unconsumed span.
        with store._connect(write=True) as c:
            c.execute('DELETE FROM lab_input_coverage WHERE stream_id=? AND issue_key BETWEEN 1101 AND 1140', (stream['id'],))
            c.execute("DELETE FROM lab_input_versions WHERE kind='prediction' AND issue_key BETWEEN 1101 AND 1140")
            # Draw input is shared across predictors and may still be retained
            # by another source even though this stream has no coverage proof.
            page = self.source.capture_page(1, after_issue='1100', limit=7, observed_at=self.clock())
            archive._save_page(c, stream, page['draws'], [], [], self.clock())
        preview = store.continuation_preview(1, 'study', study['id'], now=self.clock())
        original_schedule = {key: preview['continuation'][key] for key in ('compute_enabled', 'capture_enabled', 'daily_at', 'next_run_at')}
        ids = {e['id'] for child in study['children'] for e in store.list_experiments(1, child['batch_id'])}
        store.request_append(1, 'study', study['id'], dict(
            request_id='late-study-append', expected_revision=preview['expected_revision'], end_date='2026-12-01'), now=self.clock())
        store.prepare_due_appends(now=self.clock())
        self.assertEqual(store.get_study(1, study['id'])['continuation']['state'], 'archive_gap')
        def finished():
            summary = store.get_study(1, study['id'])['continuation']
            return summary['calculated_through_issue'] == '1106' and not summary['active_segment_id']
        self.tick_until(store, finished)
        summary = store.get_study(1, study['id'])['continuation']
        self.assertEqual({key: summary[key] for key in original_schedule}, original_schedule)
        self.assertEqual({e['id'] for child in study['children'] for e in store.list_experiments(1, child['batch_id'])}, ids)
        evidence = []
        for child in study['children']:
            cursor = store.get_work_item(child['batch_id'])['batch']['cursor']
            self.assertEqual(cursor['last_issue_no'], '1106')
            evidence.append(cursor['evidence'])
        self.assertTrue(all(item == evidence[0] for item in evidence))
        self.assertEqual(store.get_batch(1, batch_id)['processed_issues'], 1)


if __name__ == '__main__':
    unittest.main()
