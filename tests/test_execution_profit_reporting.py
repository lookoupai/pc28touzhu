"""The durable money report uses the same immutable day as the v2 risk ledger."""
import unittest

from tests.execution_runtime_fixture import ExecutionRuntimeFixture


class ExecutionProfitReportingTests(ExecutionRuntimeFixture):
    def report_rows(self):
        with self.repo._connect() as conn:
            return [dict(row) for row in conn.execute('''SELECT stat_date,net_profit,settled_event_count
                FROM profit_report_daily_stats WHERE user_id=? AND rule_id=? ORDER BY stat_date''',(self.uid,self.rid))]

    def test_real_midnight_settlement_and_report_use_same_draw_day(self):
        self.v2();self.before_midnight();self.settle_draw()
        self.assertEqual(self.report_rows(),[dict(stat_date='2026-12-02',net_profit=-10.0,settled_event_count=1)])
        before=self.report_rows();self.repo.initialize_database();self.repo.initialize_database()
        self.assertEqual(self.report_rows(),before)

    def test_explicit_date_correction_moves_one_report_entry(self):
        self.v2();job=self.before_midnight();self.settle_draw()
        with self.repo._connect() as conn:
            conn.execute("UPDATE subscription_progression_events SET accounting_stat_date='2026-12-01' WHERE id=?",(job['progression_event_id'],))
        self.assertEqual(self.report_rows(),[dict(stat_date='2026-12-01',net_profit=-10.0,settled_event_count=1)])

    def test_legacy_settlement_keeps_processing_date_report(self):
        self.promote(metric='big_small',mode='fixed',amount=10)
        self.before_midnight();self.settle_draw()
        self.assertEqual(self.report_rows(),[dict(stat_date='2026-12-03',net_profit=-10.0,settled_event_count=1)])


if __name__=='__main__':unittest.main()
