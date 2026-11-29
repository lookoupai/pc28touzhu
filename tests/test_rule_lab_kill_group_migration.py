"""Schema 9 inputs retain every original cell during repeated upgrades."""
import json
import sqlite3
import unittest

from tests import test_rule_lab_kill_group_worker as fixture
from pc28touzhu.services.rule_lab_store import RuleLabStore


class KillGroupMigrationTests(unittest.TestCase):
    def test_upgrade_adds_timing_without_rewriting_existing_records(self):
        case=fixture.KillGroupWorkerTests()
        case.setUp()
        try:
            case.group_draws([[2,6,9],[1,3,9]])
            draws=case.source.draws_page(observed_at=case.now)['items']
            predictions=case.source.get_predictions(1,['1100','1101'],observed_at=case.now)['items']
            with case.store._connect(write=True) as c:
                RuleLabStore._cache(c,draws,predictions)
                c.execute('ALTER TABLE lab_predictions DROP COLUMN external_fetched_at')
                c.execute('ALTER TABLE lab_predictions DROP COLUMN timing_conflict')
                c.execute('PRAGMA user_version=9')
            def snapshot(columns=None):
                with case.store._connect() as c:
                    if columns is None:
                        columns={r[0]:[v[1] for v in c.execute('PRAGMA table_info("'+r[0]+'")')]
                                 for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()}
                    rows={name:sorted([tuple(r) for r in c.execute('SELECT '+','.join('"'+col+'"' for col in cols)+' FROM "'+name+'"')],key=repr)
                          for name,cols in columns.items()}
                    return columns,rows
            cols,before=snapshot()
            case.store.initialize();case.store.initialize()
            self.assertEqual(snapshot(cols)[1],before)
            with case.store._connect() as c:
                self.assertEqual(c.execute('PRAGMA user_version').fetchone()[0],10)
                self.assertEqual(c.execute('SELECT external_fetched_at,timing_conflict FROM lab_predictions').fetchall()[0][:],(None,0))
                self.assertEqual(c.execute('PRAGMA integrity_check').fetchone()[0],'ok')
                self.assertFalse(c.execute('PRAGMA foreign_key_check').fetchall())
        finally:
            case.doCleanups()

    def test_timing_change_is_frozen_and_does_not_poison_legacy_input_conflict(self):
        case=fixture.KillGroupWorkerTests();case.setUp()
        try:
            case.group_draws([[2,6,9]])
            first=case.source.get_predictions(1,['1100'],observed_at=case.now)['items'][0]
            first['external_fetched_at']='2026-11-26T03:58:00Z'
            changed=dict(first,external_fetched_at='2026-11-26T03:59:50Z')
            with case.store._connect(write=True) as c:
                RuleLabStore._cache(c,[],[first]);RuleLabStore._cache(c,[],[changed])
                row=c.execute('SELECT * FROM lab_predictions').fetchone()
                self.assertEqual(row['external_fetched_at'],first['external_fetched_at'])
                self.assertEqual(row['timing_conflict'],1)
                self.assertEqual(row['conflict'],0)
                self.assertEqual(row['input_hash'],first['input_hash'])
        finally:
            case.doCleanups()


if __name__=='__main__':unittest.main()
