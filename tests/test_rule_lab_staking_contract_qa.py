"""Independent product examples: finite funds, real payout and bounded progression."""
from __future__ import annotations

import copy
import unittest

from pc28touzhu.domain.rule_lab import build_experiments, settle_bet
from pc28touzhu.domain.rule_lab_staking import (
    initial_staking_runtime,
    normalize_staking_policy,
    plan_stake,
    reserve_stake,
    settle_stake,
)
from tests.test_rule_lab_risk import policy as risk_policy


class StakingContractQaTests(unittest.TestCase):
    """Amounts are business examples, not values derived from the implementation."""

    def make_policy(self, *, mode='martingale', capital=100, base=10, **changes):
        risk = risk_policy()
        risk['round'].update(profit_target=10000, loss_limit=10000, max_bets=100)
        value = dict(version=1, mode=mode, initial_capital=capital, max_stake=1000)
        if mode == 'martingale':
            value.update(multiplier=2, max_steps=5, refund_action='hold', cap_action='stop_round')
        value.update(changes)
        return normalize_staking_policy(value, metric='big_small', stake_cents=base * 100,
                                        risk_policy=risk)

    def plan(self, policy, runtime, issue, *, base=1000, starting=False):
        return plan_stake(policy, runtime, base_stake_cents=base,
                          issue_no=str(issue), feature_issue_no=str(issue - 1),
                          stat_date='2026-11-26', starting=starting)

    def reserve(self, policy, runtime, issue, *, base=1000, starting=False):
        planned = self.plan(policy, runtime, issue, base=base, starting=starting)
        self.assertTrue(planned['allowed'], planned)
        reserved = reserve_stake(policy, runtime, planned, round_no=1)
        return reserved['runtime'], reserved['context'], planned['stake_cents']

    def settle(self, policy, runtime, context, issue, *, kind, net):
        return settle_stake(policy, runtime, context, dict(
            status='settled', issue_no=str(issue), result_type=kind, net_cents=net,
            settled_at='2026-11-26T04:00:00Z'))['runtime']

    def test_martingale_losing_twice_then_real_payout_has_exact_finite_balance(self):
        policy = self.make_policy()
        runtime = initial_staking_runtime(policy)
        snapshot = build_experiments('big_small')[0]['settlement_snapshot']
        actual_amounts = []
        for index, balls in enumerate(((1, 2, 3), (1, 2, 3), (3, 6, 8))):
            runtime, context, stake = self.reserve(policy, runtime, 1100 + index,
                                                  starting=index == 0)
            actual_amounts.append(stake)
            outcome = settle_bet(snapshot, 'big_small', '大', stake, balls)
            runtime = self.settle(policy, runtime, context, 1100 + index,
                                  kind=outcome['result_type'], net=outcome['net_cents'])
        self.assertEqual(actual_amounts, [1000, 2000, 4000])
        self.assertEqual(runtime['balance_cents'], 10992)
        self.assertEqual(runtime['reserved_cents'], 0)
        self.assertEqual(runtime['step'], 1)

    def test_reservation_and_refund_cannot_change_equity(self):
        policy = self.make_policy()
        original = initial_staking_runtime(policy)
        before = copy.deepcopy(original)
        runtime, context, stake = self.reserve(policy, original, 1100, starting=True)
        self.assertEqual(original, before, 'A pure operation mutated its caller input')
        self.assertEqual(stake, 1000)
        self.assertEqual(runtime['balance_cents'], 10000)
        self.assertEqual(runtime['reserved_cents'], 1000)
        self.assertEqual(runtime['balance_cents'] - runtime['reserved_cents'], 9000)
        result = self.settle(policy, runtime, context, 1100, kind='refund', net=0)
        self.assertEqual((result['balance_cents'], result['reserved_cents']), (10000, 0))

    def test_insufficient_next_bet_preserves_fifteen_and_does_not_shrink(self):
        policy = self.make_policy(capital=25)
        runtime, context, _ = self.reserve(policy, initial_staking_runtime(policy),
                                           1100, starting=True)
        runtime = self.settle(policy, runtime, context, 1100, kind='miss', net=-1000)
        denied = self.plan(policy, runtime, 1101)
        self.assertFalse(denied['allowed'])
        self.assertEqual(denied['reason'], 'insufficient_next_stake')
        self.assertEqual(denied['next_runtime']['balance_cents'], 1500)
        self.assertEqual(denied['next_runtime']['reserved_cents'], 0)
        self.assertEqual(denied['next_runtime']['state'], 'exhausted')

    def test_remaining_five_is_distinct_from_insufficient_progressed_bet(self):
        policy = self.make_policy(capital=15)
        runtime, context, _ = self.reserve(policy, initial_staking_runtime(policy),
                                           1100, starting=True)
        runtime = self.settle(policy, runtime, context, 1100, kind='miss', net=-1000)
        denied = self.plan(policy, runtime, 1101)
        self.assertFalse(denied['allowed'])
        self.assertEqual(denied['reason'], 'insufficient_base')
        self.assertEqual(denied['next_runtime']['balance_cents'], 500)

    def test_exact_funds_allow_the_next_bet_but_one_cent_less_does_not(self):
        for capital, allowed in ((30, True), (29.99, False)):
            with self.subTest(capital=capital):
                policy = self.make_policy(capital=capital)
                runtime, context, _ = self.reserve(policy, initial_staking_runtime(policy),
                                                   1100, starting=True)
                runtime = self.settle(policy, runtime, context, 1100, kind='miss', net=-1000)
                self.assertEqual(self.plan(policy, runtime, 1101)['allowed'], allowed)

    def test_funding_parameters_reject_boolean_nonfinite_and_precision_loss(self):
        for value in (True, 0, -1, float('inf'), float('nan'), 10.001):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.make_policy(capital=value)
        for change in (dict(max_steps=True), dict(max_steps=21), dict(multiplier=1),
                       dict(multiplier=10.0001), dict(cap_action='refill'),
                       dict(refund_action='win'), dict(target_streak=3)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.make_policy(**change)

    def test_skipped_first_decision_releases_reservation_without_a_fake_bet(self):
        policy = self.make_policy()
        original = initial_staking_runtime(policy)
        runtime, context, _ = self.reserve(policy, original, 1100, starting=True)
        skipped = settle_stake(policy, runtime, context, dict(
            status='skipped', issue_no='1100', result_type=None, net_cents=None,
            settled_at='2026-11-26T04:00:00Z', skip_reason='late_decision'))['runtime']
        self.assertEqual(skipped, original)

    def test_pending_funds_do_not_allow_another_progression_decision(self):
        policy = self.make_policy(capital=1000)
        runtime, _, _ = self.reserve(policy, initial_staking_runtime(policy),
                                     1100, starting=True)
        planned = self.plan(policy, runtime, 1101)
        self.assertFalse(planned['allowed'])
        self.assertEqual(runtime['reserved_cents'], 1000)

    def test_exhausted_funds_do_not_reset_on_the_following_day(self):
        policy = self.make_policy(capital=25)
        runtime, context, _ = self.reserve(policy, initial_staking_runtime(policy),
                                           1100, starting=True)
        runtime = self.settle(policy, runtime, context, 1100, kind='miss', net=-1000)
        exhausted = self.plan(policy, runtime, 1101)['next_runtime']
        following = plan_stake(policy, exhausted, base_stake_cents=1000,
                               issue_no='1500', feature_issue_no='1499',
                               stat_date='2026-11-27', starting=True)
        self.assertFalse(following['allowed'])
        self.assertEqual(following['next_runtime']['balance_cents'], 1500)
        self.assertEqual(following['next_runtime']['insufficient_next_count'], 1)


if __name__ == '__main__':
    unittest.main()
