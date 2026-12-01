"""Additive provenance schema and unchanged existing lab ledgers/continuation."""
from __future__ import annotations

import json
import sqlite3

from pc28touzhu.services.auto_trigger_service import create_auto_trigger_rule
from pc28touzhu.services.platform_service import create_subscription
from tests.test_rule_lab_auto_trigger import NOW, PromotionFixture
from tests.test_rule_lab_series import completed_baseline


def contents(path, excluded=()):
    """All values and schema in a disposable fixture, including zero-row tables."""
    with sqlite3.connect('file:' + str(path) + '?mode=ro', uri=True) as c:
        tables = [r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                  if r[0] not in excluded]
        return {
            'version': c.execute('PRAGMA user_version').fetchone()[0],
            'rows': {table: c.execute('SELECT * FROM "' + table + '" ORDER BY rowid').fetchall()
                     for table in tables},
            'schema': [r for r in c.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE type IN ('table','index','trigger') ORDER BY type,name")
                if r[2] not in excluded],
        }


class PromotionMigrationQA(PromotionFixture):
    def test_repeated_additive_initialization_keeps_every_legacy_table_value(self):
        sub = create_subscription(self.repo, {'user_id': self.uid, 'source_id': self.signal_source['id'],
            'name': '迁移前方案', 'strategy_v2': {'staking_policy': {'mode': 'fixed', 'fixed_amount': 7}}})['item']
        create_auto_trigger_rule(self.repo, user_id=self.uid, payload={
            'name': '迁移前规则', 'subscription_ids': [sub['id']],
            'conditions': [{'metric': 'combo', 'type': 'miss_streak', 'operator': 'gte', 'threshold': 7}]})
        # Stabilize unrelated existing initialization hooks before simulating the old schema.
        self.repo.initialize_database()
        self.repo.initialize_database()
        with self.repo._connect() as c:
            c.execute('DROP TABLE auto_trigger_lab_origins')
        old = contents(self.repo.db_path)
        lab = contents(self.store.db_path)
        for _ in range(2):
            self.repo.initialize_database()
            self.assertEqual(contents(self.repo.db_path, excluded=('auto_trigger_lab_origins',)), old)
            self.assertEqual(contents(self.store.db_path), lab)
            with self.repo._connect() as c:
                self.assertEqual(c.execute('SELECT COUNT(*) FROM auto_trigger_lab_origins').fetchone()[0], 0)
                self.assertEqual(c.execute('PRAGMA foreign_key_list(auto_trigger_lab_origins)').fetchall(), [])

    def test_promotion_and_provenance_reads_preserve_full_lab_results_and_enabled_series(self):
        baseline = completed_baseline(self.store, user_id=self.uid)
        p = self.store.continuation_preview(self.uid, 'batch', baseline['id'], now=NOW)
        self.assertTrue(p['eligible'], p)
        self.store.set_continuation(self.uid, 'batch', baseline['id'], {
            'request_id': 'migration-enabled-series', 'expected_revision': p['expected_revision'],
            'capture_enabled': True, 'compute_enabled': True, 'daily_at': '00:10', 'timezone': 'Asia/Shanghai'}, now=NOW)
        with self.store._connect(write=True) as c:
            row = c.execute('SELECT stats_json FROM lab_experiments WHERE id=?', (self.eid,)).fetchone()
            stats = json.loads(row[0])
            stats.update(stake_cents=10000, net_cents=1234, settled_count=100, hit_count=40, miss_count=60)
            c.execute('UPDATE lab_experiments SET stats_json=? WHERE id=?', (json.dumps(stats), self.eid))
            c.execute('''INSERT INTO lab_daily(experiment_id,stat_date,settled_count,stake_cents,net_cents)
                         VALUES(?, '2026-11-25', 100, 10000, 1234)''', (self.eid,))
            c.execute("UPDATE lab_batches SET status='paused',processed_issues=100,cursor_json=? WHERE id=?",
                (json.dumps({'replay_scheduler_version': 2, 'last_issue_no': '1234',
                             'simulation_time': '2026-11-25T15:59:00Z'}), self.batch['id']))
        old = contents(self.store.db_path)
        result = self.create(self.ready(), 'migration-preserve-lab')
        self.service.auto_trigger_links(self.uid, {'origin': self.origin})
        from pc28touzhu.services.rule_lab_auto_trigger import rule_origin
        rule_origin(self.repo, self.uid, result['rule_id'], store=self.store)
        self.assertEqual(contents(self.store.db_path), old)
        with self.store._connect() as c:
            series = c.execute('SELECT capture_enabled,compute_enabled,daily_at FROM lab_series WHERE owner_id=?',
                               (baseline['id'],)).fetchone()
            self.assertEqual(tuple(series), (1, 1, '00:10'))

    def test_origin_query_is_indexed_and_ordinary_rules_do_not_receive_snapshots(self):
        first = self.create(request_id='migration-origin-index')
        unlinked = create_auto_trigger_rule(self.repo, user_id=self.uid, payload={
            'name': '手动原规则', 'subscription_ids': [first['subscription_id']],
            'conditions': [{'metric': 'combo', 'type': 'miss_streak', 'operator': 'gte', 'threshold': 8}]})['item']
        with self.repo._connect() as c:
            plan = c.execute('''EXPLAIN QUERY PLAN SELECT rule_id FROM auto_trigger_lab_origins
                WHERE user_id=? AND source_experiment_id=? ORDER BY rule_id DESC LIMIT 21''',
                (self.uid, self.eid)).fetchall()
            self.assertTrue(any('SEARCH' in str(row[3]) and 'INDEX' in str(row[3]) for row in plan), plan)
        from pc28touzhu.services.rule_lab_auto_trigger import attach_origins
        rules = self.repo.list_auto_trigger_rules(user_id=self.uid)
        # The function augments the result in place or returns the resulting list; both are internal choices.
        returned = attach_origins(self.repo, self.uid, rules)
        if returned is not None:
            rules = returned
        lookup = {r['id']: r for r in rules}
        self.assertIsNone(lookup[unlinked['id']]['lab_origin'])
        self.assertNotIn('snapshot', lookup[first['rule_id']]['lab_origin'])


if __name__ == '__main__':
    import unittest
    unittest.main()
