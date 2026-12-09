"""Due capture streams stay quiet across budget exhaustion and worker restarts."""
import json
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker, next_delay
from pc28touzhu.services.rule_lab_archive import ensure_stream
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabError, RuleLabStore
from tests.test_rule_lab_source import SourceFixture, stamp


class CaptureSchedulingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.store = RuleLabStore(root / 'lab.db')
        self.store.initialize()
        self.fixture = SourceFixture(root / 'source.db')
        self.source = RuleLabSource(self.fixture.path)
        self.now = datetime(2026, 12, 6, 4, tzinfo=timezone.utc)
        self.opened = self.now - timedelta(hours=1)
        self.fixture.draw(1000, self.opened)
        self.attempted = []

    def stream(self, predictor_id=1):
        if predictor_id != 1:
            self.fixture.execute("INSERT INTO predictors VALUES(?,'source','pc28',1,1,'records','fixture')", (predictor_id,))
        self.fixture.prediction(1000, self.opened, predictor_id=predictor_id)
        cfg = normalize_batch_payload(dict(name='source-%s' % predictor_id, mode='backtest',
            predictor_id=predictor_id, metric='big_small', start_date='2026-12-06', end_date='2026-12-06'), now=stamp(self.now))
        batch = self.store.create_batch(1, cfg, 'source', build_experiments('big_small')[:1], now=stamp(self.now))
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?", (
                json.dumps(dict(last_issue_no='1000', replay_complete=True, retention_v1=dict(frontier_verified=True))), batch['id']))
            stream = ensure_stream(c, predictor_id, 1000, stamp(self.now))
            c.execute('UPDATE lab_capture_streams SET recheck_after_issue=999 WHERE id=?', (stream['id'],))
            c.execute('''INSERT INTO lab_series(owner_kind,owner_id,user_id,predictor_id,stream_id,
                configuration_hash,capture_enabled,created_at,updated_at)
                VALUES('batch',?,1,?,?,'fixture',1,?,?)''',
                (batch['id'], predictor_id, stream['id'], stamp(self.now), stamp(self.now)))
        return stream['id']

    def capture(self, *, seconds=0, only_one=False, fail=None, page_size=200):
        # Recreate the worker every time: due times and fairness must be durable.
        worker = RuleLabWorker(self.store, self.source, page_size=page_size)
        worker._reference = self.now + timedelta(seconds=seconds)
        worker._now = stamp(worker._reference)
        worker._deadline = time.monotonic() + 10
        worker._cache = {}
        worker._result = dict(captured_periods=0, capture_pending=False, state='idle', message='')
        original = self.source.capture_page
        def page(predictor_id, **kwargs):
            self.attempted.append(predictor_id)
            if only_one:
                worker._deadline = 0
            if predictor_id == fail:
                raise RuleLabError('source_unavailable', 'test source unavailable', 503)
            return original(predictor_id, **kwargs)
        with patch.object(self.source, 'capture_page', side_effect=page), self.store.worker_session():
            worker._capture_inputs()
        return worker._result

    def test_nine_slow_streams_are_each_polled_once_then_sleep_across_restarts(self):
        for predictor_id in range(1, 10):
            self.stream(predictor_id)
        for i in range(9):
            result = self.capture(seconds=i * .5, only_one=True)
        self.assertEqual(self.attempted, list(range(1, 10)))
        self.assertFalse(result['capture_pending'])
        self.capture(seconds=10, only_one=True)
        self.assertEqual(len(self.attempted), 9, 'Already visited streams must remain asleep after a restart')
        self.capture(seconds=15, only_one=True)
        self.assertEqual(self.attempted, [*range(1, 10), 1])

    def test_exactly_full_overlap_page_does_not_count_as_backlog(self):
        self.stream()
        self.capture(page_size=1)
        self.capture(seconds=1, page_size=1)
        self.assertEqual(self.attempted, [1], 'A full page of unchanged overlap is not pending forward input')
        self.capture(seconds=15, page_size=1)
        self.assertEqual(self.attempted, [1, 1])

    def test_forward_backlog_continues_until_latest_issue_without_extra_fast_poll(self):
        self.stream()
        for issue in range(1001, 1007):
            opened = self.opened + timedelta(seconds=210 * (issue - 1000))
            self.fixture.draw(issue, opened)
            self.fixture.prediction(issue, opened)
        for i in range(6):
            self.capture(seconds=i, page_size=2)
        with self.store._connect() as c:
            stream = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
        self.assertEqual(stream['after_issue'], 1006)
        count = len(self.attempted)
        self.capture(seconds=7, page_size=2)
        self.assertEqual(len(self.attempted), count)
        self.assertLess(count, 6)

    def test_failure_backs_off_per_source_and_does_not_delay_healthy_stream(self):
        self.stream(1)
        self.stream(2)
        self.capture(fail=1)
        self.capture(seconds=1, fail=1)
        self.assertEqual(self.attempted, [1, 2])
        self.capture(seconds=15, fail=1)
        self.assertEqual(self.attempted.count(1), 2)
        self.capture(seconds=30, fail=1)
        self.assertEqual(self.attempted.count(1), 2, 'Second failure waits 30 seconds')
        self.assertEqual(self.attempted.count(2), 3)
        self.capture(seconds=45)
        with self.store._connect() as c:
            row = c.execute('SELECT * FROM lab_capture_streams WHERE predictor_id=1').fetchone()
            series = c.execute('SELECT state,error FROM lab_series WHERE predictor_id=1').fetchone()
            self.assertEqual((series['state'],series['error']),('idle',''))
        self.assertEqual(row['poll_failures'], 0)
        self.assertEqual(row['poll_state'], 'waiting')

    def test_status_reports_next_capture_without_marking_not_due_streams_pending(self):
        self.stream()
        self.capture()
        status = self.store.capture_status(now=stamp(self.now + timedelta(seconds=1)))
        self.assertEqual(status['enabled_streams'], 1)
        self.assertEqual(status['due_streams'], 0)
        self.assertEqual(status['next_poll_at'], stamp(self.now + timedelta(seconds=15)))
        self.assertEqual(status['retrying_streams'], 0)

    def test_unavailable_forward_input_backs_off_instead_of_spinning(self):
        self.stream()
        unavailable = dict(draws=[], predictions=[], coverage=[], next_issue='1000',
                           highest_seen_issue='1010', has_more=True)
        with patch.object(self.source, 'capture_page', return_value=unavailable):
            self.capture()
            self.capture(seconds=1)
            self.assertEqual(self.attempted, [1])
            self.capture(seconds=15)
            self.capture(seconds=30)
            self.assertEqual(self.attempted, [1, 1])
        with self.store._connect() as c:
            row = c.execute('SELECT * FROM lab_capture_streams').fetchone()
            self.assertEqual(row['after_issue'], 1000)
            self.assertEqual(row['poll_state'], 'retry')
            self.assertEqual(row['poll_failures'], 2)

    def test_late_prediction_settlement_is_rechecked_after_cooldown(self):
        self.stream()
        self.fixture.execute("UPDATE predictions SET status='pending',settled_at=NULL WHERE issue_no='1000'")
        self.capture()
        self.fixture.execute("UPDATE predictions SET status='settled',settled_at=? WHERE issue_no='1000'",
                             (stamp(self.opened + timedelta(minutes=20)),))
        self.capture(seconds=1)
        self.assertEqual(self.attempted, [1])
        self.capture(seconds=15)
        from pc28touzhu.services.rule_lab_archive import read_input
        with self.store._connect() as c:
            self.assertEqual(read_input(c, 'pc28-upstream', 'prediction', 1, 1000)['status'], 'settled')
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_input_rechecks').fetchone()[0], 0)

    def test_stale_capture_does_not_advance_schedule_or_input(self):
        stream_id = self.stream()
        with self.store._connect() as c:
            before = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
        result = self.store.commit_capture(stream_id, before['revision'] - 1, draws=[], predictions=[],
            coverage=[], next_issue='2000', highest_seen_issue='2000', now=stamp(self.now),
            poll_kind='forward', has_more=True)
        self.assertFalse(result['committed'])
        with self.store._connect() as c:
            self.assertEqual(dict(c.execute('SELECT * FROM lab_capture_streams').fetchone()), before)

    def test_delay_tracks_next_due_source_and_keeps_unproductive_sweeps_quiet(self):
        self.stream()
        result = self.capture()
        self.assertEqual(next_delay(result, now=stamp(self.now)), 15)
        self.assertEqual(next_delay(result, now=stamp(self.now + timedelta(seconds=13))), 2)
        self.assertEqual(next_delay(result, active_backtest=True), .25)
        self.assertEqual(next_delay(dict(maintenance_pending=True, maintenance_rows=0)), 5)
        self.assertEqual(next_delay(dict(maintenance_pending=True, management_pending=True)), .25)
        self.assertEqual(next_delay(dict(maintenance_pending=True, maintenance_rows=1)), .25)

    def test_migration_preserves_schedule_and_results_across_initialization(self):
        self.stream()
        self.capture()
        with self.store._connect() as c:
            stream = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
            results = [tuple(r) for r in c.execute('SELECT * FROM lab_experiments')]
        self.store.initialize()
        with self.store._connect() as c:
            self.assertEqual(dict(c.execute('SELECT * FROM lab_capture_streams').fetchone()), stream)
            self.assertEqual([tuple(r) for r in c.execute('SELECT * FROM lab_experiments')], results)

    def test_old_stream_schema_is_upgraded_without_enabling_capture_or_changing_watermarks(self):
        self.stream()
        with self.store._connect(write=True) as c:
            c.execute('UPDATE lab_series SET capture_enabled=0')
            for column in ('next_poll_at', 'poll_failures', 'poll_state'):
                c.execute('ALTER TABLE lab_capture_streams DROP COLUMN ' + column)
            before = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
        self.store.initialize()
        with self.store._connect() as c:
            after = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
            self.assertEqual({k: after[k] for k in before}, before)
            self.assertIsNone(after['next_poll_at'])
            self.assertEqual(c.execute('SELECT capture_enabled FROM lab_series').fetchone()[0], 0)
        self.assertEqual(self.store.capture_status(now=stamp(self.now))['enabled_streams'], 0)

    def test_newly_enabled_source_is_not_hidden_behind_existing_cooldowns(self):
        self.stream(1)
        self.capture()
        self.stream(2)
        self.capture(seconds=1)
        self.assertEqual(self.attempted, [1, 2])

    def test_error_backoff_is_bounded_at_sixty_seconds(self):
        self.stream()
        for seconds in (0, 15, 45, 105):
            self.capture(seconds=seconds, fail=1)
        with self.store._connect() as c:
            stream = dict(c.execute('SELECT * FROM lab_capture_streams').fetchone())
        self.assertEqual(stream['poll_failures'], 3)
        self.assertEqual(stream['next_poll_at'], stamp(self.now + timedelta(seconds=165)))


if __name__ == '__main__':
    unittest.main()
