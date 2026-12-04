"""配对观测存储只用临时数据库，验证业务事务与资源边界。"""
import importlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.rule_lab_store import RuleLabStore


NOW = '2026-12-03T04:00:00Z'
END = '2026-12-06T04:00:00Z'
EXPIRES = '2026-12-13T04:00:00Z'


class ObservationStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = DatabaseRepository(str(self.root / 'platform.db'))
        self.repo.initialize_database()
        self.lab = RuleLabStore(self.root / 'lab.db')
        self.lab.initialize()
        self.conn = sqlite3.connect(self.repo.db_path)
        self.conn.row_factory = sqlite3.Row
        self.addCleanup(self.conn.close)
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn('execution_observation_sessions', tables,
                      '初始化必须提供默认关闭的观测会话表')
        self.assertIn('execution_observation_events', tables)
        self.audit = importlib.import_module('pc28touzhu.services.execution_observation')
        self.conn.execute('CREATE TABLE business_probe(value INTEGER)')
        self.conn.commit()

    def prepare(self, index=1, **changes):
        data = dict(session_id='00000000-0000-4000-8000-%012d' % index,
                    user_id=index, batch_id=index, experiment_id=index,
                    rule_id=index, subscription_id=index, route_id=index,
                    metric='big_small', side='rule', request_id='request-%d' % index,
                    request_hash='a' * 64, config_hash='b' * 64, source_hash='c' * 64,
                    config={'metric': 'big_small', 'stake_cents': 100,
                            'execution_contract_version': 2},
                    started_at=NOW, ends_at=END, now=NOW)
        data.update(changes)
        return self.audit.prepare_session(self.conn, **data)

    def activate(self, index=1, **changes):
        row = self.prepare(index, **changes)
        self.audit.activate_session(self.conn, row['id'], now=NOW)
        self.conn.commit()
        return self.audit.get_session(self.conn, row['id'])

    def record(self, row, key='candidate-1001', **changes):
        data = dict(session_id=row['id'], event_key=key, issue_no='1001', phase='candidate',
                    observed_at=NOW, occurred_at=NOW,
                    payload={'metric': 'big_small', 'condition_matched': False,
                             'condition_value': 3, 'feature_issue_no': '1000',
                             'reason': 'condition_unmatched'})
        data.update(changes)
        return self.audit.append_event(self.conn, **data)

    def test_both_initializers_are_additive_idempotent_and_disabled(self):
        for path, initialize in ((self.repo.db_path, self.repo.initialize_database),
                                 (self.lab.db_path, self.lab.initialize)):
            initialize()
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)
        self.assertEqual(self.repo.list_users(), [])

    def test_pending_session_is_not_recording_or_implicitly_activated(self):
        row = self.prepare()
        result = self.record(row)
        self.assertEqual(result['status'], 'skipped')
        self.assertEqual(result['reason'], 'session_not_active')
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['state'], 'pending')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)

    def test_prepare_retry_is_idempotent_and_identity_cannot_change(self):
        row = self.prepare()
        self.assertEqual(self.prepare()['id'], row['id'])
        with self.assertRaises(ValueError):
            self.prepare(rule_id=999)
        with self.assertRaises(ValueError):
            self.prepare(2, user_id=1, request_id='request-1')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0], 1)

    def test_invalid_config_or_times_write_nothing_and_never_store_secrets(self):
        for changes in ({'config': {'token': 'secret-123'}}, {'started_at': '2026-12-03T04:00:00'},
                        {'ends_at': '2026-12-11T04:00:00Z'}, {'side': 'wrong'}, {'user_id': True}):
            with self.subTest(changes=changes), self.assertRaises((ValueError, TypeError)):
                self.prepare(**changes)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0], 0)

    def test_active_capacity_is_global_not_per_owner(self):
        for index in range(1, 5):
            self.prepare(index)
        with self.assertRaisesRegex(ValueError, 'capacity'):
            self.prepare(5)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_sessions').fetchone()[0], 4)

    def test_expired_prepare_cannot_silently_become_active(self):
        row = self.prepare()
        result = self.audit.activate_session(self.conn, row['id'], now='2026-12-03T04:02:00Z')
        self.assertEqual(result['state'], 'incomplete')
        self.assertEqual(result['incomplete_reason'], 'preparation_expired')

    def test_outer_transaction_rollback_removes_business_and_observation(self):
        row = self.activate()
        self.conn.execute('BEGIN IMMEDIATE')
        self.conn.execute('INSERT INTO business_probe VALUES(1)')
        self.assertEqual(self.record(row)['status'], 'inserted')
        self.conn.rollback()
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM business_probe').fetchone()[0], 0)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['row_count'], 0)

    def test_append_never_commits_callers_transaction(self):
        row = self.activate()
        self.record(row)
        self.assertTrue(self.conn.in_transaction)
        with sqlite3.connect(self.repo.db_path) as other:
            self.assertEqual(other.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)
        self.conn.commit()
        with sqlite3.connect(self.repo.db_path) as other:
            self.assertEqual(other.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 1)

    def test_same_event_retry_is_deduplicated_without_changing_first_observed(self):
        row = self.activate()
        first = self.record(row)
        second = self.record(row, observed_at='2026-12-03T04:00:01Z')
        self.assertEqual((first['status'], second['status']), ('inserted', 'duplicate'))
        saved = self.conn.execute('SELECT * FROM execution_observation_events').fetchone()
        self.assertEqual(saved['observed_at'], self.audit.timestamp(NOW))
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['row_count'], 1)
        self.assertEqual(saved['payload_bytes'], len(saved['payload_json'].encode('utf-8')))

    def test_same_event_key_with_different_fact_is_incomplete_not_overwritten(self):
        row = self.activate()
        self.record(row)
        result = self.record(row, payload={'metric': 'big_small', 'condition_matched': True})
        self.assertEqual(result['status'], 'incomplete')
        saved = self.conn.execute('SELECT payload_json FROM execution_observation_events').fetchone()[0]
        self.assertFalse(json.loads(saved)['condition_matched'])
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['incomplete_reason'], 'event_conflict')

    def test_unknown_fields_and_nested_secrets_fail_capture_but_not_business(self):
        for index, payload in enumerate(({'headers': {'Authorization': 'secret-123'}},
                                        {'funds': {'token': 'secret-123'}},
                                        {'reason': 'Authorization: secret-123'},
                                        {'planned_legs': [{'metric': 'big_small', 'bet_value': '大',
                                                           'stake_cents': 100, 'chat_id': 'secret-123'}]}), 1):
            with self.subTest(index=index):
                row = self.activate(index)
                self.conn.execute('INSERT INTO business_probe VALUES(?)', (index,))
                result = self.record(row, payload=payload)
                self.conn.commit()
                self.assertEqual(result['status'], 'incomplete')
                self.assertEqual(self.audit.get_session(self.conn, row['id'])['incomplete_reason'], 'invalid_payload')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM business_probe').fetchone()[0], 4)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)
        for name in ('execution_observation_sessions', 'execution_observation_events'):
            self.assertNotIn('secret-123', str([tuple(r) for r in self.conn.execute('SELECT * FROM ' + name)]))

    def test_database_capture_failure_is_isolated_and_does_not_leak_exception(self):
        row = self.activate()
        self.conn.execute("CREATE TRIGGER fail_audit BEFORE INSERT ON execution_observation_events BEGIN SELECT RAISE(ABORT, 'secret-error-detail'); END")
        self.conn.commit()
        self.conn.execute('INSERT INTO business_probe VALUES(1)')
        result = self.record(row)
        self.conn.execute('INSERT INTO business_probe VALUES(2)')
        self.conn.commit()
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM business_probe').fetchone()[0], 2)
        self.assertEqual(result, {'status': 'incomplete', 'reason': 'capture_storage_error'})
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['incomplete_reason'], 'capture_storage_error')

    def test_global_row_budget_applies_across_sessions_and_keeps_business(self):
        one, two = self.activate(1), self.activate(2)
        with patch.object(self.audit, 'MAX_ROWS', 2):
            self.record(one)
            self.record(two)
            self.conn.execute('INSERT INTO business_probe VALUES(1)')
            result = self.record(two, key='candidate-1002', issue_no='1002')
            self.conn.commit()
        self.assertEqual(result, {'status': 'incomplete', 'reason': 'row_budget_reached'})
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 2)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM business_probe').fetchone()[0], 1)

    def test_global_byte_budget_is_utf8_and_applies_before_insert(self):
        one, two = self.activate(1), self.activate(2)
        self.record(one, payload={'metric': 'big_small', 'bet_value': '大'})
        used = self.audit.get_session(self.conn, one['id'])['byte_count']
        with patch.object(self.audit, 'MAX_BYTES', used + 1):
            result = self.record(two)
        self.assertEqual(result, {'status': 'incomplete', 'reason': 'byte_budget_reached'})
        self.assertEqual(self.audit.get_session(self.conn, two['id'])['row_count'], 0)

    def test_payload_budget_and_nonfinite_numbers_do_not_get_persisted(self):
        one = self.activate(1)
        with patch.object(self.audit, 'MAX_PAYLOAD_BYTES', 16):
            self.assertEqual(self.record(one)['reason'], 'payload_budget_reached')
        two = self.activate(2)
        self.assertEqual(self.record(two, payload={'condition_value': float('nan')})['reason'], 'invalid_payload')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 0)

    def test_full_window_evidence_retains_seven_days_after_end(self):
        row = self.activate(ends_at='2026-12-10T04:00:00Z')
        self.record(row)
        self.assertEqual(row['expires_at'], '2026-12-17T04:00:00.000000Z')
        self.assertEqual(self.conn.execute('SELECT expires_at FROM execution_observation_events').fetchone()[0], row['expires_at'])
        self.audit.prune(self.conn, now='2026-12-10T04:00:01Z', limit=500)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 1)

    def test_pruning_is_bounded_and_counters_follow_retained_rows(self):
        row = self.activate()
        for index in range(3):
            self.record(row, key='candidate-%d' % (1001 + index), issue_no=str(1001 + index))
        result = self.audit.prune(self.conn, now=EXPIRES, limit=1)
        self.assertEqual(result['deleted_events'], 1)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM execution_observation_events').fetchone()[0], 2)
        saved = self.audit.get_session(self.conn, row['id'])
        self.assertEqual(saved['state'], 'incomplete')
        self.assertEqual(saved['incomplete_reason'], 'evidence_expired')
        self.assertEqual(saved['row_count'], 2)
        self.assertEqual(saved['byte_count'], self.conn.execute('SELECT SUM(payload_bytes) FROM execution_observation_events').fetchone()[0])

    def test_metadata_cap_prevents_accumulation_of_stopped_sessions(self):
        with patch.object(self.audit, 'MAX_SESSIONS', 2):
            for index in range(1, 3):
                row = self.prepare(index)
                self.audit.stop_session(self.conn, row['id'], now=NOW)
            with self.assertRaisesRegex(ValueError, 'capacity'):
                self.prepare(3)

    def test_fractional_second_boundaries_use_chronological_order(self):
        row = self.activate()
        result = self.record(row, observed_at='2026-12-03T04:00:00.100000Z',
                             occurred_at='2026-12-03T04:00:00.100000Z')
        self.assertEqual(result['status'], 'inserted')
        result = self.record(row, key='candidate-1002', issue_no='1002',
                             observed_at='2026-12-06T04:00:00.100000Z',
                             occurred_at='2026-12-06T04:00:00.100000Z')
        self.assertEqual(result['reason'], 'session_window_ended')
        pending = self.prepare(2)
        expired = self.audit.activate_session(self.conn, pending['id'], now='2026-12-03T04:01:00.100000Z')
        self.assertEqual(expired['incomplete_reason'], 'preparation_expired')
        self.assertEqual(self.audit.prune(self.conn, now='2026-12-13T04:00:00.100000Z')['deleted_events'], 1)

    def test_fractional_window_before_boundary_and_timezone_are_preserved(self):
        row = self.prepare(started_at='2026-12-03T04:00:00.500000Z', ends_at='2026-12-06T04:00:00.500000Z')
        self.audit.activate_session(self.conn, row['id'], now=NOW)
        self.assertEqual(self.record(row)['reason'], 'session_not_started')
        result = self.record(row, observed_at='2026-12-03T12:00:00.600000+08:00',
                             occurred_at='2026-12-03T12:00:00.600000+08:00')
        self.assertEqual(result['status'], 'inserted')
        self.assertEqual(self.conn.execute('SELECT observed_at FROM execution_observation_events').fetchone()[0],
                         '2026-12-03T04:00:00.600000Z')

    def test_missing_admission_during_active_capture_marks_incomplete(self):
        row = self.activate()
        result = self.record(row, key='settlement-1001', phase='settlement', payload={'net_cents': 100})
        self.assertEqual(result, {'status': 'incomplete', 'reason': 'missing_admission'})
        self.assertEqual(self.audit.get_session(self.conn, row['id'])['state'], 'incomplete')

    def test_recovered_capture_stays_incomplete_and_obeys_manual_stop(self):
        row=self.activate()
        self.audit.mark_incomplete(self.conn,row['id'],'capture_storage_error',now=NOW)
        self.assertEqual(self.record(row)['status'],'inserted')
        self.assertEqual(self.audit.get_session(self.conn,row['id'])['state'],'incomplete')
        self.audit.stop_session(self.conn,row['id'],now=NOW)
        self.assertEqual(self.record(row,key='candidate-1002',issue_no='1002')['status'],'skipped')
        saved=self.audit.get_session(self.conn,row['id'])
        self.assertEqual(saved['incomplete_reason'],'capture_storage_error')
        self.assertEqual(saved['stopped_at'],self.audit.timestamp(NOW))

    def test_recoverable_incomplete_sessions_still_reserve_capacity_and_pair(self):
        for index in range(1,5):
            row=self.activate(index)
            self.audit.mark_incomplete(self.conn,row['id'],'capture_storage_error',now=NOW)
        with self.assertRaisesRegex(ValueError,'capacity'):
            self.prepare(5)
        self.conn.commit()
        self.repo.initialize_database()
        with self.assertRaises(sqlite3.IntegrityError):
            self.conn.execute("UPDATE execution_observation_sessions SET rule_id=1 WHERE rule_id=2")

    def test_recovery_does_not_extend_window_or_bypass_config_failure(self):
        row=self.activate()
        self.audit.mark_incomplete(self.conn,row['id'],'capture_storage_error',now=NOW)
        result=self.record(row,observed_at=END,occurred_at=END)
        self.assertEqual(result['status'],'skipped')
        self.assertEqual(self.audit.get_session(self.conn,row['id'])['incomplete_reason'],'capture_storage_error')
        second=self.activate(2)
        self.audit.mark_incomplete(self.conn,second['id'],'configuration_changed',now=NOW)
        self.assertEqual(self.record(second)['status'],'skipped')

    def test_stop_cannot_be_reactivated_and_can_only_drain_known_admissions(self):
        row = self.activate()
        self.record(row, key='admission-1001', phase='admission', payload={'accepted': True, 'stake_cents': 100})
        self.audit.stop_session(self.conn, row['id'], now=NOW)
        self.assertEqual(self.record(row, key='new-candidate', issue_no='1002')['status'], 'skipped')
        late = self.record(row, key='settlement-1001', phase='settlement',
                           payload={'net_cents': 100, 'late': True})
        self.assertEqual(late['status'], 'inserted')
        unknown = self.record(row, key='settlement-1002', issue_no='1002', phase='settlement', payload={'net_cents': 100})
        self.assertEqual(unknown['reason'], 'unknown_admission')
        self.assertEqual(self.audit.activate_session(self.conn, row['id'], now=NOW)['state'], 'stopped')


if __name__ == '__main__':
    unittest.main()
