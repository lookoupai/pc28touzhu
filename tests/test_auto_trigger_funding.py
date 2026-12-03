"""Optional execution-limit and outcome-basis contracts for automatic routes."""
import unittest

from pc28touzhu.domain.subscription_strategy import normalize_subscription_strategy_input
from pc28touzhu.domain.auto_trigger_funding import evaluate_execution_limits, normalize_execution_limits
from pc28touzhu.domain.subscription_strategy import hit_rate_gate_stop_reason


def strategy(staking=None, gate=None):
    return {
        'play_filter': {'mode': 'all'},
        'staking_policy': staking or {'mode': 'fixed', 'fixed_amount': 1},
        'settlement_policy': {'rule_source': 'follow_signal'},
        'risk_control': {'enabled': False, 'hit_rate_gate': gate or {}},
        'dispatch': {'delivery_target_ids': []},
    }


class ExecutionLimitContractTests(unittest.TestCase):
    def test_old_subscription_has_no_injected_optional_execution_fields(self):
        normalized = normalize_subscription_strategy_input(strategy())
        self.assertNotIn('execution_limits', normalized['staking_policy'])
        self.assertNotIn('basis', normalized['risk_control']['hit_rate_gate'])

    def test_basis_values_round_trip_and_invalid_basis_is_rejected(self):
        for basis in ('prediction',):
            normalized = normalize_subscription_strategy_input(strategy(gate={
                'enabled': True, 'threshold': 20, 'min_settled_count': 20, 'basis': basis}))
            self.assertEqual(normalized['risk_control']['hit_rate_gate']['basis'], basis)
        with self.assertRaises(ValueError):
            normalize_subscription_strategy_input(strategy(gate={'basis': 'wins'}))
        with self.assertRaisesRegex(ValueError, 'basis=financial'):
            normalize_subscription_strategy_input(strategy(gate={
                'enabled': True, 'threshold': 20, 'min_settled_count': 20, 'basis': 'financial'}))

    def test_financial_gate_uses_money_outcome_instead_of_direction_coverage(self):
        control = {'hit_rate_gate': {'enabled': True, 'threshold': 50,
            'min_settled_count': 1, 'basis': 'financial'}}
        self.assertEqual(hit_rate_gate_stop_reason(control, hit_count=1, miss_count=0,
            financial_hit_count=0, financial_miss_count=1), 'daily_hit_rate_low')

    def test_limits_round_trip_for_fixed_martingale_and_roll(self):
        limits = {'version': 1, 'initial_capital': 1000, 'max_stake': 500, 'day_transition': 'carry'}
        policies = [
            {'mode': 'fixed', 'fixed_amount': 1, 'execution_limits': limits},
            {'mode': 'martingale', 'base_stake': 1, 'multiplier': 2, 'max_steps': 4,
             'execution_limits': limits},
            {'mode': 'win_streak_roll', 'base_amount': 10, 'target_streak': 3,
             'execution_limits': limits},
        ]
        for policy in policies:
            with self.subTest(mode=policy['mode']):
                self.assertEqual(normalize_subscription_strategy_input(strategy(policy))['staking_policy']['execution_limits'], limits)

    def test_invalid_money_shape_and_unsupported_transition_are_rejected(self):
        base = {'version': 1, 'initial_capital': 1000, 'max_stake': 500, 'day_transition': 'carry'}
        for change in ({'initial_capital': True}, {'initial_capital': float('inf')},
                       {'max_stake': 1.001}, {'version': True}, {'extra': 1}, {'day_transition': 'restart'}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                normalize_execution_limits({**base, **change})

    def test_kill_group_limit_uses_three_units_and_requires_full_roll_base(self):
        limits = normalize_execution_limits({'version': 1, 'initial_capital': 10,
            'max_stake': 500, 'day_transition': 'carry'})
        self.assertEqual(evaluate_execution_limits(limits, available_cents=10000,
            base_amount_cents=1000, planned_amount_cents=900, stake_units=3, starting=True)['reason'], '')
        denied = evaluate_execution_limits(limits, available_cents=900,
            base_amount_cents=1000, planned_amount_cents=900, stake_units=3, starting=True)
        self.assertEqual(denied['reason'], 'insufficient_base')
        capped = evaluate_execution_limits(normalize_execution_limits({'version': 1,
            'initial_capital': 10, 'max_stake': 2, 'day_transition': 'carry'}), available_cents=10000,
            base_amount_cents=1000, planned_amount_cents=900, stake_units=3, starting=True)
        self.assertEqual(capped['reason'], 'stake_limit')

    def test_negative_available_balance_is_denied_without_raising(self):
        limits = normalize_execution_limits({'version': 1, 'initial_capital': 10,
            'max_stake': 5, 'day_transition': 'carry'})
        verdict = evaluate_execution_limits(limits, available_cents=-1,
            base_amount_cents=0, planned_amount_cents=100, stake_units=1)
        self.assertEqual((verdict['allowed'], verdict['reason']), (False, 'insufficient_next_stake'))


if __name__ == '__main__':
    unittest.main()
