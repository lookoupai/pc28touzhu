"""Finite route budgets are reconstructed from immutable progression facts."""
import unittest

from tests.lab_promotion_fixture import PromotionRuntimeFixture


class FundedLedgerTests(PromotionRuntimeFixture):
    def test_pending_roll_legs_reserve_the_whole_three_unit_stake_once(self):
        self.promote(metric='kill_group')
        self.start()
        with self.repo.transaction() as unit:
            ledger = unit.get_auto_trigger_execution_funding_ledger(
                user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                route_id=self.route_id, initial_capital_cents=100000)
        self.assertEqual((ledger['settled_net_cents'], ledger['reserved_cents'], ledger['available_cents']),
                         (0, 900, 99100))

    def test_terminal_no_send_void_releases_reservation_but_uncertain_void_does_not(self):
        self.promote(metric='combo', mode='fixed')
        job = self.start()
        event_id = job['progression_event_id']
        with self.repo._connect() as conn:
            conn.execute("UPDATE subscription_progression_events SET status='void' WHERE id=?", (event_id,))
            conn.execute("UPDATE execution_jobs SET status='rejected' WHERE progression_event_id=?", (event_id,))
        with self.repo.transaction() as unit:
            no_send = unit.get_auto_trigger_execution_funding_ledger(
                user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                route_id=self.route_id, initial_capital_cents=10000)
        self.assertEqual(no_send['reserved_cents'], 0)

        # An unconfirmed send remains reserved even after an event is marked void.
        first = self.repo.list_execution_jobs(user_id=self.uid)[0]
        self.repo.report_job_result(str(first['id']), 'offline-audit', 1, 'unconfirmed', None,
            self.now.isoformat(), {}, 'outcome unknown')
        with self.repo._connect() as conn:
            conn.execute("UPDATE subscription_progression_events SET status='void' WHERE id=?", (event_id,))
        with self.repo.transaction() as unit:
            uncertain = unit.get_auto_trigger_execution_funding_ledger(
                user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                route_id=self.route_id, initial_capital_cents=10000)
        self.assertEqual(uncertain['reserved_cents'], 1000)

    def test_settled_losses_reduce_budget_and_route_scope_isolated(self):
        self.promote(metric='combo', mode='fixed')
        job = self.start()
        self.settle((1,4,7))
        with self.repo.transaction() as unit:
            ledger = unit.get_auto_trigger_execution_funding_ledger(
                user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                route_id=self.route_id, initial_capital_cents=10000)
        event = self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(ledger['settled_net_cents'], round(event['net_delta'] * 100))
        self.assertEqual(ledger['available_cents'], 10000 + round(event['net_delta'] * 100))
        self.assertEqual(ledger['reserved_cents'], 0)

    def test_budget_read_must_be_inside_transaction_and_owned_route(self):
        created = self.promote(metric='combo', mode='fixed')
        with self.assertRaises(ValueError):
            self.repo.get_auto_trigger_execution_funding_ledger(
                user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                route_id=self.route_id, initial_capital_cents=10000)
        with self.assertRaises(ValueError):
            with self.repo.transaction() as unit:
                unit.get_auto_trigger_execution_funding_ledger(
                    user_id=self.uid, rule_id=self.rid, subscription_id=self.sid,
                    route_id=self.route_id + 999, initial_capital_cents=10000)


if __name__ == '__main__':
    unittest.main()
