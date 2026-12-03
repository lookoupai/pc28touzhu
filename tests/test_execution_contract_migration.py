"""Additive execution metadata preserves the existing financial history."""
import json
import sqlite3
import unittest

from tests.test_execution_risk_ledger import ExecutionLedgerFixture


EVENT_COLUMNS = {'execution_contract_version','admission_stat_date','accounting_stat_date',
                 'draw_open_at','result_available_at','execution_snapshot_json',
                 'risk_accounted_version','risk_group_id'}


class ExecutionContractMigrationTests(ExecutionLedgerFixture):
    def test_initialize_creates_separate_accounting_schema(self):
        with self.repo._connect() as conn:
            columns={row['name'] for row in conn.execute('PRAGMA table_info(subscription_progression_events)')}
            self.assertTrue(EVENT_COLUMNS<=columns, sorted(EVENT_COLUMNS-columns))
            tables={row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertTrue({'auto_trigger_risk_days','auto_trigger_risk_groups'}<=tables)

    def test_legacy_event_and_daily_history_survive_upgrade_and_repeated_initialize(self):
        with self.repo._connect() as conn:
            conn.execute('UPDATE auto_trigger_rules SET daily_risk_control_json=? WHERE id=?',
                         (json.dumps({'enabled':True,'loss_limit':20}),self.rid))
        event=self.event()
        with self.repo._connect() as conn:
            conn.execute("UPDATE subscription_progression_events SET status='settled',net_delta=-10,loss_delta=10,settled_at='2026-12-02T16:01:00Z' WHERE id=?",(event['id'],))
            self.repo.upsert_auto_trigger_rule_daily_stat(conn,rule_id=self.rid,user_id=self.uid,
                stat_date='2026-12-01',profit_delta=0,loss_delta=10,net_delta=-10,result_type='miss',updated_at=self.now)
            before_event=dict(conn.execute('SELECT * FROM subscription_progression_events WHERE id=?',(event['id'],)).fetchone())
            before_day=dict(conn.execute('SELECT * FROM auto_trigger_rule_daily_stats WHERE rule_id=?',(self.rid,)).fetchone())
            columns={row['name'] for row in conn.execute('PRAGMA table_info(subscription_progression_events)')}
            self.assertTrue(EVENT_COLUMNS<=columns, 'Execution metadata has not been added')
        # Remove only the newly added empty structures to represent a pre-v2 database.
        with sqlite3.connect(self.path) as conn:
            for trigger in ('profit_report_settlement_insert','profit_report_settlement_update'):
                conn.execute('DROP TRIGGER IF EXISTS '+trigger)
            for row in conn.execute("SELECT name,sql FROM sqlite_master WHERE type='index' AND tbl_name='subscription_progression_events'").fetchall():
                if row[1] and any(column in row[1] for column in EVENT_COLUMNS):conn.execute('DROP INDEX '+row[0])
            conn.execute('DROP TABLE auto_trigger_risk_groups');conn.execute('DROP TABLE auto_trigger_risk_days')
            for column in sorted(EVENT_COLUMNS):conn.execute('ALTER TABLE subscription_progression_events DROP COLUMN '+column)
        self.repo.initialize_database();self.repo.initialize_database()
        with self.repo._connect() as conn:
            after_event=dict(conn.execute('SELECT * FROM subscription_progression_events WHERE id=?',(event['id'],)).fetchone())
            after_day=dict(conn.execute('SELECT * FROM auto_trigger_rule_daily_stats WHERE rule_id=?',(self.rid,)).fetchone())
            self.assertEqual({k:v for k,v in after_event.items() if k not in EVENT_COLUMNS},
                             {k:v for k,v in before_event.items() if k not in EVENT_COLUMNS})
            self.assertEqual(after_day,before_day)
            self.assertEqual(after_event['execution_contract_version'],1)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM auto_trigger_risk_days').fetchone()[0],0)

    def test_explicit_new_version_query_does_not_return_legacy_money(self):
        with self.repo._connect() as conn:
            self.repo.upsert_auto_trigger_rule_daily_stat(conn,rule_id=self.rid,user_id=self.uid,
                stat_date='2026-12-02',profit_delta=0,loss_delta=10,net_delta=-10,result_type='miss',updated_at=self.now)
        old=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,stat_date='2026-12-02')
        try:
            new=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,
                stat_date='2026-12-02',contract_version=2)
        except TypeError as exc:self.fail('Explicit history version cannot be selected: '+str(exc))
        self.assertEqual(old['net_profit'],-10)
        self.assertEqual(new['net_profit'],0)
        self.assertEqual(new['execution_contract_version'],2)

    def test_archived_rule_delete_removes_risk_rows_and_detaches_event_group(self):
        event=self.event()
        with self.repo.transaction() as unit:
            self.seal(unit,[event]);self.prepare(unit,event);self.settled_fact(unit,event,-1000);self.record(unit,event)
            with unit._connect() as conn:
                conn.execute("UPDATE auto_trigger_route_subscription_runtime_runs SET status='closed' WHERE rule_id=?",(self.rid,))
                conn.execute("UPDATE auto_trigger_rule_runs SET status='closed' WHERE rule_id=?",(self.rid,))
                conn.execute("UPDATE auto_trigger_rules SET status='archived' WHERE id=?",(self.rid,))
        self.assertTrue(self.repo.delete_auto_trigger_rule_record(rule_id=self.rid,user_id=self.uid))
        remaining=self.repo.get_progression_event(event['id'])
        self.assertEqual(remaining['net_delta'],-10)
        self.assertIsNone(remaining['risk_group_id'])
        with self.repo._connect() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM auto_trigger_risk_days').fetchone()[0],0)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM auto_trigger_risk_groups').fetchone()[0],0)
            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_delete_keeps_an_incomplete_group_even_if_event_status_is_void(self):
        event=self.event()
        with self.repo.transaction() as unit:
            self.seal(unit,[event])
            unit.update_progression_event_status(progression_event_id=event['id'],status='void')
            with unit._connect() as conn:
                conn.execute("UPDATE auto_trigger_route_subscription_runtime_runs SET status='closed' WHERE rule_id=?",(self.rid,))
                conn.execute("UPDATE auto_trigger_rule_runs SET status='closed' WHERE rule_id=?",(self.rid,))
                conn.execute("UPDATE auto_trigger_rules SET status='archived' WHERE id=?",(self.rid,))
        with self.assertRaises(ValueError):self.repo.delete_auto_trigger_rule_record(rule_id=self.rid,user_id=self.uid)
        self.assertIsNotNone(self.repo.get_auto_trigger_rule(self.rid))


if __name__ == '__main__':
    unittest.main()
