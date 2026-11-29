"""Three-leg money examples, independently checked against the real kernel."""
import copy
import unittest
from datetime import datetime, timedelta, timezone

from pc28touzhu.domain.rule_lab import (
    build_experiments, build_features, normalize_batch_payload, settle_bet,
)
from pc28touzhu.domain.rule_lab_staking import (
    normalize_staking_policy, initial_staking_runtime, plan_stake,
    reserve_stake, settle_stake,
)
from pc28touzhu.domain.rule_lab_templates import normalize_condition
from pc28touzhu.domain.settlement_rules import build_settlement_snapshot
from tests.test_rule_lab_staking_roll import natural_risk


NETDISK = 'pc28_fullpay_netdisk_regular'
HIGH = 'pc28_fullpay_2_8_regular'


def snapshot(rule_id=NETDISK):
    return build_settlement_snapshot(rule_source='subscription_fixed', settlement_rule_id=rule_id,
                                    fallback_profit_ratio=1, resolved_from='rule_lab')


def policy(mode='fixed', base=1000, **changes):
    value = dict(version=2, mode=mode, initial_capital=1000, max_stake=500)
    value.update(changes)
    return normalize_staking_policy(value, metric='kill_group', stake_cents=base, risk_policy=natural_risk())


def planned(p, state, base=1000, index=0, starting=True):
    return plan_stake(p, state, base_stake_cents=base, issue_no=str(1100+index),
                      feature_issue_no=str(1099+index), stat_date='2026-11-26', starting=starting)


class KillGroupDomainTests(unittest.TestCase):
    def test_group_defaults_match_ok_single_play_defaults(self):
        definitions = build_experiments('kill_group')
        self.assertEqual({e['settlement_rule_id'] for e in definitions}, {'pc28_netdisk_regular', 'pc28_high_regular'})
        self.assertLessEqual(len(definitions), 100)
        for metric in ('big_small', 'odd_even', 'combo'):
            self.assertEqual({e['settlement_rule_id'] for e in build_experiments(metric)},
                             {'pc28_netdisk_regular', 'pc28_high_regular'})

    def test_finite_group_policy_is_explicit_and_strict(self):
        p = policy()
        self.assertEqual(p['play_type'], 'kill_group')
        self.assertEqual(p['selection'], {'mode': 'follow'})
        self.assertEqual(p['entry'], {'enabled': False})
        for changes in ({'version': 1}, {'selection': {'mode': 'fixed', 'value': '大'}},
                        {'selection': {'mode': 'follow', 'value': '大单'}}, {'play_type': 'combo'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                policy(**changes)
        with self.assertRaises(ValueError):
            normalize_staking_policy(p, metric='combo', stake_cents=1000, risk_policy=natural_risk())
        for raw in (None, {}):
            with self.assertRaises(ValueError):
                normalize_batch_payload(dict(name='杀组', mode='live', predictor_id=1, metric='kill_group',
                    stake_amount=10, staking_policy=raw, risk_policy=natural_risk()), now='2026-11-29T00:00:00Z')

    def test_fixed_and_martingale_reserve_three_individually_rounded_legs(self):
        from pc28touzhu.services.dispatch_service import _build_stake_plan
        p = policy('martingale', base=1011, multiplier=1.6, max_steps=8)
        state = initial_staking_runtime(p)
        actual_policy = {'version': 2, 'staking_policy': {'mode': 'martingale', 'base_stake': 10.11,
            'multiplier': 1.6, 'max_steps': 8, 'cap_action': 'reset', 'refund_action': 'hold'}}
        signal = {'bet_type': 'kill_group', 'bet_value': '小双', 'normalized_payload': {}}
        for step in range(1, 9):
            state['step'] = step
            candidate = planned(p, state, base=1011, index=step, starting=False)
            expected = _build_stake_plan(actual_policy, signal, current_step=step)
            self.assertTrue(candidate['allowed'])
            self.assertEqual(candidate['stake_cents'], round(expected['amount']*100))
            self.assertEqual(candidate['stake_cents'] % 3, 0)
        fixed = policy()
        self.assertEqual(planned(fixed, initial_staking_runtime(fixed))['stake_cents'], 3000)

    def test_cap_is_per_combo_and_never_silently_trims_a_leg(self):
        p = policy('martingale', base=40000, initial_capital=1200)
        state = initial_staking_runtime(p)
        state['balance_cents'] = 100000
        first = planned(p, state, base=40000)
        self.assertFalse(first['allowed'])  # 3 x 400 exceeds the finite 1000 account.
        p = policy('martingale', base=40000, initial_capital=10000)
        state = initial_staking_runtime(p)
        self.assertEqual(planned(p, state, base=40000)['stake_cents'], 120000)
        state['step'] = 2
        next_plan = planned(p, state, base=40000, starting=False)
        self.assertFalse(next_plan['allowed'])
        self.assertEqual(next_plan['reason'], 'stake_limit')
        self.assertEqual(next_plan['next_runtime']['balance_cents'], 1000000)

    def test_base_account_requires_all_three_legs(self):
        with self.assertRaises(ValueError):
            policy(initial_capital=29.99)
        p = policy('martingale', initial_capital=75)
        state = initial_staking_runtime(p)
        first = planned(p, state)
        reserved = reserve_stake(p, state, first, round_no=1)
        loss = settle_bet(snapshot(), 'kill_group', '小双', 3000, [1, 4, 7])
        state = settle_stake(p, reserved['runtime'], reserved['context'],
                            dict(loss, status='settled', issue_no='1100'))['runtime']
        next_plan = planned(p, state, index=1, starting=False)
        self.assertFalse(next_plan['allowed'])
        self.assertEqual(next_plan['reason'], 'insufficient_next_stake')
        self.assertEqual(next_plan['next_runtime']['balance_cents'], 4500)

    def test_three_leg_settlement_separates_coverage_and_financial_loss(self):
        normal = settle_bet(snapshot(), 'kill_group', '小双', 3000, [2, 6, 9])
        self.assertEqual((normal['result_type'], normal['net_cents'], normal['direction_hit']), ('hit', 1320, True))
        partial = settle_bet(snapshot(HIGH), 'kill_group', '小双', 3000, [1, 3, 9])
        self.assertEqual((partial['result_type'], partial['net_cents'], partial['direction_hit']), ('miss', -2000, True))
        self.assertEqual(len(partial['group_settlement']['legs']), 3)
        excluded = settle_bet(snapshot(), 'kill_group', '小双', 3000, [1, 4, 7])
        self.assertEqual((excluded['net_cents'], excluded['direction_hit']), (-3000, False))
        with self.assertRaises(ValueError):
            settle_bet(snapshot(), 'kill_group', '小双', 1000, [2, 6, 9])

    def test_partial_loss_advances_one_martingale_step_and_preserves_return(self):
        p = policy('martingale')
        state = initial_staking_runtime(p)
        first = planned(p, state)
        reserved = reserve_stake(p, state, first, round_no=1)
        out = dict(settle_bet(snapshot(HIGH), 'kill_group', '小双', 3000, [1, 3, 9]),
                   issue_no='1100', status='settled')
        result = settle_stake(p, reserved['runtime'], reserved['context'], out)
        self.assertEqual(result['runtime']['step'], 2)
        self.assertEqual(result['runtime']['balance_cents'], 98000)
        self.assertEqual(result['runtime']['reserved_cents'], 0)
        self.assertEqual(result['runtime']['max_step'], 1)

    def test_roll_integer_legs_keep_tail_and_continue_after_partial_loss(self):
        p = policy('win_streak_roll', base=3000)
        state = initial_staking_runtime(p)
        first = planned(p, state, base=3000)
        reserved = reserve_stake(p, state, first, round_no=1)
        out = dict(settle_bet(snapshot(HIGH), 'kill_group', '小双', 3000, [1, 3, 9]),
                   issue_no='1100', status='settled')
        settled = settle_stake(p, reserved['runtime'], reserved['context'], out)
        self.assertEqual(settled['runtime']['win_streak'], 0)
        self.assertEqual(settled['strategy_close_reason'], '')
        self.assertEqual(planned(p, settled['runtime'], base=3000, index=1, starting=False)['stake_cents'], 900)
        p = policy('win_streak_roll')
        first = planned(p, initial_staking_runtime(p))
        self.assertEqual(first['stake_cents'], 900)
        self.assertEqual(first['next_runtime']['roll_balance_cents'], 1000)

    def test_roll_requires_three_whole_units_and_percentage_never_tops_up(self):
        with self.assertRaises(ValueError):
            policy('win_streak_roll', base=299)
        p = policy('win_streak_roll', initial_capital=100, cycle_funding={'mode': 'equity_percent', 'percent': 2})
        first = planned(p, initial_staking_runtime(p))
        self.assertFalse(first['allowed'])
        self.assertEqual(first['reason'], 'insufficient_allocation')
        self.assertEqual(first['next_runtime']['balance_cents'], 10000)

    def test_roll_matches_actual_kernel_for_both_odds_and_roll_modes(self):
        from pc28touzhu.domain.win_streak_roll import create_cycle_state, build_period_plan, settle_period
        for rid in (NETDISK, HIGH):
            for mode in ('chain', 'all_in'):
                with self.subTest(rule=rid, mode=mode):
                    p = policy('win_streak_roll', roll_mode=mode, target_streak=10)
                    real_policy = dict(base_amount=10, target_streak=10, structure='single_play',
                        play_type='kill_group', selection_mode='follow', roll_mode=mode,
                        stop_policy=dict(on_target='close_day', on_bust='close_day'))
                    real = create_cycle_state(real_policy, stat_date='2026-11-26')
                    state = initial_staking_runtime(p)
                    signal = dict(lottery_type='pc28', bet_type='kill_group', bet_value='小双')
                    for index, balls in enumerate(([2, 6, 9], [3, 6, 8], [1, 3, 9], [2, 6, 9], [1, 4, 7])):
                        next_plan = planned(p, state, index=index, starting=index == 0)
                        real_plan = build_period_plan(real_policy, real, signal)
                        self.assertTrue(next_plan['allowed'])
                        self.assertEqual(next_plan['stake_cents'], round(real_plan['stake_total']*100))
                        reserved = reserve_stake(p, state, next_plan, round_no=1)
                        out = dict(settle_bet(snapshot(rid), 'kill_group', '小双', next_plan['stake_cents'], balls),
                                   issue_no=str(1100+index), status='settled')
                        simulated = settle_stake(p, reserved['runtime'], reserved['context'], out)
                        real_result = settle_period(real_policy, real, {'triplet': balls},
                            signal=signal, settlement_rule_id=rid)
                        real = real_result['state']
                        state = simulated['runtime']
                        self.assertEqual(state['roll_balance_cents'], round(real['balance']*100))
                        self.assertEqual(state['win_streak'], real['win_streak'])
                        self.assertEqual(out['net_cents'], round(real_result['net_pnl']*100))
                        self.assertEqual(state['balance_cents']-99000, state['roll_balance_cents'])
                        if simulated['strategy_close_reason']:
                            break

    def test_kill_features_measure_coverage_instead_of_raw_combo_accuracy(self):
        begin = datetime(2026, 11, 26, tzinfo=timezone.utc)
        history = []
        for index, balls in enumerate(([1, 3, 9], [2, 6, 9], [1, 4, 7])):
            at = begin+timedelta(seconds=210*index)
            history.append(dict(issue_no=str(100+index), triplet=balls, open_at=at.isoformat(),
                draw_available_at=at.isoformat(), prediction_created_at=(at-timedelta(seconds=60)).isoformat(),
                prediction_settled_at=at.isoformat(), prediction_values={'combo': '大单'}))
        f = build_features('kill_group', history[:2], decision_at=(begin+timedelta(seconds=420)).isoformat())
        self.assertEqual(f['hit_streak'], 2)
        self.assertEqual(f['draw_streaks']['小双'], 2)
        self.assertEqual(f['draw_absences']['大单'], 1)
        f = build_features('kill_group', history, decision_at=(begin+timedelta(seconds=630)).isoformat())
        self.assertEqual(f['miss_streak'], 1)
        self.assertEqual(f['draw_absences']['小双'], 1)
        condition = normalize_condition('kill_group', {'type': 'draw_absence', 'operator': 'gte', 'threshold': 3, 'bet_value': '小双'})
        self.assertEqual(condition['type'], 'draw_absence')
        self.assertIn('杀小双', condition['name'])

    def test_skip_restores_funds_without_counting_a_loss(self):
        p = policy('win_streak_roll')
        state = initial_staking_runtime(p)
        reserved = reserve_stake(p, state, planned(p, state), round_no=1)
        result = settle_stake(p, reserved['runtime'], reserved['context'],
                             dict(issue_no='1100', status='skipped', result_type=None, net_cents=None))
        self.assertEqual(result['runtime'], state)

    def test_preview_uses_total_investment_and_each_covered_odds_direction(self):
        from pc28touzhu.domain.rule_lab_staking_preview import staking_diagnostics
        mg = policy('martingale', max_steps=3)
        data = staking_diagnostics(mg, risk_policy=natural_risk(), base_stake_cents=1000,
                                   metric='kill_group', snapshot=snapshot(HIGH))
        self.assertEqual(data['requested_stakes_cents'], [3000, 6000, 12000])
        self.assertEqual(data['sequence_loss_cents'], 21000)
        self.assertEqual(len(data['win_recovery']), 12)
        self.assertTrue(any(case['net_cents'] < 0 and case['direction_hit']
                            for case in data['group_examples']))
        roll = policy('win_streak_roll')
        data = staking_diagnostics(roll, risk_policy=natural_risk(), base_stake_cents=1000,
                                   metric='kill_group', snapshot=snapshot())
        self.assertEqual(len(data['paths']), 12)
        big_odd = next(path for path in data['paths'] if path['excluded_combo'] == '小双' and path['winning_combo'] == '大单')
        self.assertEqual([r['stake_cents'] for r in big_odd['rows']], [900, 1200, 1500])
        self.assertEqual(big_odd['net_cents'], 1584)


if __name__ == '__main__':
    unittest.main()
