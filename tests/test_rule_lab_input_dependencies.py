"""Input capture retains shared and pending facts without per-version risk scans."""
import json
import unittest

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.services.rule_lab_retention import dependencies, input_dependencies, input_required
from tests import test_rule_lab_retention as retention_fixture

NOW = retention_fixture.NOW


class InputDependencyTests(unittest.TestCase):
    setUp = retention_fixture.ResultRetentionTests.setUp
    tearDown = retention_fixture.ResultRetentionTests.tearDown
    legacy_decision = retention_fixture.ResultRetentionTests.legacy_decision

    def completed(self, batch_id, issue, *, verified=True):
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?", (
                json.dumps(dict(last_issue_no=str(issue), replay_complete=True,
                                retention_v1=dict(frontier_verified=verified))), batch_id))

    def test_shared_draws_and_isolated_pending_predictions_keep_exact_protection(self):
        self.completed(self.batch['id'], 500)
        self.legacy_decision(12, 'pending')
        cfg = normalize_batch_payload(dict(name='another source', mode='backtest', predictor_id=2,
            metric='big_small', start_date='2026-11-26', end_date='2026-11-26'), now=NOW)
        other = self.store.create_batch(1, cfg, 'second', build_experiments('big_small')[:1], now=NOW)
        self.completed(other['id'], 1500)
        with self.store._connect() as c:
            full, slim = dependencies(c), input_dependencies(c)
        for key in ('ranges', 'points', 'dates', 'retained_sources'):
            self.assertEqual(slim[key], full[key])
        self.assertTrue(input_required(slim, 'draw', 1, 1500), 'Draws shared with a different source stay protected')
        self.assertFalse(input_required(slim, 'prediction', 1, 1500))
        self.assertTrue(input_required(slim, 'prediction', 1, 12))
        self.assertFalse(input_required(slim, 'prediction', 1, 100))

    def test_unverified_legacy_frontier_protects_last_settlement(self):
        self.completed(self.batch['id'], 500, verified=False)
        with self.store._connect(write=True) as c:
            c.execute('UPDATE lab_experiments SET last_settled_issue=7 WHERE id=?', (self.eid,))
        with self.store._connect() as c:
            slim = input_dependencies(c)
        self.assertTrue(input_required(slim, 'prediction', 1, 7))
        self.assertTrue(input_required(slim, 'draw', 1, 7))

    def test_capture_does_not_decode_risk_runtime_or_read_checkpoints(self):
        self.completed(self.batch['id'], 500)
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_experiments SET risk_runtime_json='invalid JSON' WHERE id=?", (self.eid,))
        statements = []
        with self.store._connect() as c:
            c.set_trace_callback(statements.append)
            slim = input_dependencies(c)
        self.assertTrue(input_required(slim, 'prediction', 1, 500))
        self.assertFalse(any('risk_runtime_json' in s or 'FROM lab_checkpoints' in s for s in statements))

    def test_query_count_does_not_scale_with_experiment_version_count(self):
        self.completed(self.batch['id'], 500)
        def query_count():
            statements = []
            with self.store._connect() as c:
                c.set_trace_callback(statements.append)
                input_dependencies(c)
            return len(statements)
        before = query_count()
        # Expand real experiment rows, not SQL mocks; keep a valid per-batch key.
        with self.store._connect(write=True) as c:
            row = dict(c.execute('SELECT * FROM lab_experiments WHERE id=?', (self.eid,)).fetchone())
            row.pop('id')
            columns = list(row)
            for i in range(300):
                row['condition_key'] = 'large-fixture-%s' % i
                c.execute('INSERT INTO lab_experiments(' + ','.join(columns) + ') VALUES(' + ','.join('?' for _ in columns) + ')',
                          [row[k] for k in columns])
        self.assertLessEqual(query_count(), before + 2)

    def test_new_pending_dependency_is_visible_on_next_transaction(self):
        self.completed(self.batch['id'], 500)
        with self.store.worker_session():
            with self.store._connect() as c:
                old = input_dependencies(c)
            self.legacy_decision(20, 'pending')
            with self.store._connect() as c:
                new = input_dependencies(c)
        self.assertFalse(input_required(old, 'prediction', 1, 20))
        self.assertTrue(input_required(new, 'prediction', 1, 20))


if __name__ == '__main__':
    unittest.main()
