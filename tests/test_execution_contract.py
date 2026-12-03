"""Explicit execution versions preserve legacy policy shapes and dates."""
import copy
import unittest
from datetime import datetime, timezone

from pc28touzhu.domain.execution_calendar import contract_version, resolve_execution_dates, shanghai_day
from pc28touzhu.domain.execution_risk import daily_stop_reason
from pc28touzhu.domain.rule_lab_risk import normalize_risk_policy
from pc28touzhu.services.auto_trigger_service import _normalize_daily_risk_control


V2 = {
    'execution_contract_version': 2,
    'stat_date_basis': 'draw',
    'admission_date_basis': 'decision',
}


def lab_policy(**changes):
    value = {
        'version': 1, 'mode': 'round',
        'round': {'enabled': True, 'profit_target': 10, 'loss_limit': 10},
        'day': {'enabled': True, 'profit_target': 20, 'loss_limit': 20},
    }
    value.update(changes)
    return value


class ExecutionPolicyTests(unittest.TestCase):
    def normalized(self, normalizer, value):
        try:
            return normalizer(value)
        except ValueError as exc:
            self.fail('A valid execution contract was rejected: %s' % exc)

    def test_live_policy_preserves_the_explicit_calendar_contract(self):
        raw = dict(V2, enabled=True, loss_limit=20)
        before = copy.deepcopy(raw)
        actual = self.normalized(_normalize_daily_risk_control, raw)
        self.assertEqual({key: actual.get(key) for key in V2}, V2)
        self.assertEqual(raw, before)

    def test_lab_policy_preserves_the_explicit_calendar_contract(self):
        raw = lab_policy(**V2)
        before = copy.deepcopy(raw)
        actual = self.normalized(normalize_risk_policy, raw)
        self.assertEqual({key: actual.get(key) for key in V2}, V2)
        self.assertEqual(actual['version'], 1)
        self.assertEqual(raw, before)

    def test_version_two_fills_only_its_fixed_calendar_defaults(self):
        for normalizer, raw in (
            (_normalize_daily_risk_control, {'execution_contract_version': 2}),
            (normalize_risk_policy, lab_policy(execution_contract_version=2)),
        ):
            with self.subTest(normalizer=normalizer.__name__):
                actual = self.normalized(normalizer, raw)
                self.assertEqual({key: actual.get(key) for key in V2}, V2)

    def test_explicit_version_one_survives_without_acquiring_new_bases(self):
        for normalizer, raw in (
            (_normalize_daily_risk_control, {'execution_contract_version': 1}),
            (normalize_risk_policy, lab_policy(execution_contract_version=1)),
        ):
            with self.subTest(normalizer=normalizer.__name__):
                actual = self.normalized(normalizer, raw)
                self.assertEqual(actual.get('execution_contract_version'), 1)
                self.assertNotIn('admission_date_basis', actual)
                self.assertNotIn('stat_date_basis', actual)

    def test_legacy_mode_can_preserve_calendar_metadata_without_round_controls(self):
        actual = self.normalized(normalize_risk_policy, {'version': 1, 'mode': 'legacy', **V2})
        self.assertEqual(actual, {'version': 1, 'mode': 'legacy', **V2})

    def test_unknown_or_noninteger_contract_versions_are_rejected(self):
        for value in (True, False, 0, 3, 2.0, '2', None, [], {}):
            for normalizer, raw in (
                (_normalize_daily_risk_control, {'execution_contract_version': value}),
                (normalize_risk_policy, lab_policy(execution_contract_version=value)),
            ):
                with self.subTest(value=value, normalizer=normalizer.__name__):
                    with self.assertRaises(ValueError):
                        normalizer(raw)

    def test_version_two_rejects_explicit_conflicting_date_bases(self):
        for changes in (
            {'stat_date_basis': 'trigger'}, {'stat_date_basis': 'settlement'},
            {'stat_date_basis': None}, {'admission_date_basis': 'draw'},
            {'admission_date_basis': None}, {'admission_date_basis': []},
        ):
            for normalizer, raw in (
                (_normalize_daily_risk_control, {'execution_contract_version': 2, **changes}),
                (normalize_risk_policy, lab_policy(execution_contract_version=2, **changes)),
            ):
                with self.subTest(changes=changes, normalizer=normalizer.__name__):
                    with self.assertRaises(ValueError):
                        normalizer(raw)

    def test_draw_or_decision_basis_without_version_two_is_rejected(self):
        for changes in ({'stat_date_basis': 'draw'}, {'admission_date_basis': 'decision'}):
            for normalizer, raw in (
                (_normalize_daily_risk_control, changes),
                (normalize_risk_policy, lab_policy(**changes)),
            ):
                with self.subTest(changes=changes, normalizer=normalizer.__name__):
                    with self.assertRaises(ValueError):
                        normalizer(raw)

    def test_absent_version_keeps_live_policy_shape_and_old_settlement_basis(self):
        expected = {
            'enabled': True, 'profit_target': 20.0, 'loss_limit': 10.0,
            'hit_rate_gate': {'enabled': False, 'threshold': 0.0, 'min_settled_count': 20},
            'timezone': 'Asia/Shanghai', 'cancel_pending_jobs': True,
        }
        self.assertEqual(_normalize_daily_risk_control({
            'enabled': True, 'profit_target': 20, 'loss_limit': 10}), expected)
        self.assertEqual(_normalize_daily_risk_control({
            'enabled': True, 'profit_target': 20, 'loss_limit': 10,
            'stat_date_basis': 'settlement'}), {**expected, 'stat_date_basis': 'settlement'})

    def test_absent_version_keeps_lab_policy_shape(self):
        self.assertEqual(normalize_risk_policy(None), {'version': 1, 'mode': 'legacy'})
        self.assertEqual(normalize_risk_policy(lab_policy()), {
            'version': 1, 'mode': 'round',
            'round': {'enabled': True, 'profit_target': 10.0, 'loss_limit': 10.0, 'max_bets': 0},
            'day': {'enabled': True, 'profit_target': 20.0, 'loss_limit': 20.0,
                    'max_bets': 0, 'max_rounds': 0,
                    'hit_rate_gate': {'enabled': False, 'threshold': 0.0, 'min_settled_count': 20}},
            'additional_day_guards': [], 'cooldown_issues': 0, 'source': {},
        })

    def test_version_two_rejects_lossy_or_nonfinite_money(self):
        for value in (True, -1, float('inf'), float('-inf'), float('nan'), 0.001, '10'):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _normalize_daily_risk_control(dict(V2, loss_limit=value))

    def test_version_two_rejects_noninteger_gate_sample_sizes(self):
        for value in (True, 2.5, '2', -1, 0):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _normalize_daily_risk_control(dict(V2, hit_rate_gate={
                        'enabled': True, 'threshold': 50, 'min_settled_count': value}))


class ExecutionCalendarTests(unittest.TestCase):
    def test_contract_version_is_explicit_and_strict(self):
        self.assertEqual(contract_version({}), 1)
        self.assertEqual(contract_version(V2), 2)
        for value in (None, [], {'execution_contract_version': True}, {'execution_contract_version': 2.0}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                contract_version(value)

    def test_shanghai_midnight_and_offsets_produce_the_same_calendar_date(self):
        self.assertEqual(shanghai_day('2026-12-02T15:59:59Z'), '2026-12-02')
        self.assertEqual(shanghai_day('2026-12-02T16:00:00Z'), '2026-12-03')
        self.assertEqual(shanghai_day('2026-12-03T00:00:00+08:00'), '2026-12-03')
        self.assertEqual(shanghai_day(datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)), '2026-12-03')

    def test_naive_or_invalid_time_cannot_acquire_an_implicit_timezone(self):
        for value in ('2026-12-03', '2026-12-03T00:00:00', '', 'not-a-time',
                      datetime(2026, 12, 3), None, True, 123):
            with self.subTest(value=value), self.assertRaises(ValueError):
                shanghai_day(value)

    def test_late_processing_keeps_accounting_on_draw_day(self):
        actual = resolve_execution_dates(V2, decision_at='2026-12-02T23:55:00+08:00',
            start_day='2026-12-01', draw_open_at='2026-12-02T23:59:00+08:00',
            result_available_at='2026-12-03T00:01:00+08:00', processed_at='2026-12-03T00:01:05+08:00')
        self.assertEqual(actual, {
            'admission_day': '2026-12-02', 'start_day': '2026-12-01',
            'accounting_day': '2026-12-02', 'draw_open_at': '2026-12-02T15:59:00Z',
            'result_available_at': '2026-12-02T16:01:00Z', 'reason': '',
        })

    def test_next_day_draw_does_not_advance_admission_or_start_day(self):
        actual = resolve_execution_dates(V2, decision_at='2026-12-02T15:59:00Z',
            draw_open_at='2026-12-02T16:02:00Z', result_available_at='2026-12-02T16:02:03Z',
            processed_at='2026-12-02T16:02:03Z')
        self.assertEqual((actual['admission_day'], actual['start_day'], actual['accounting_day']),
                         ('2026-12-02', '2026-12-02', '2026-12-03'))

    def test_missing_draw_time_waits_without_falling_back_to_processing_date(self):
        actual = resolve_execution_dates(V2, decision_at='2026-12-02T15:55:00Z',
            result_available_at='2026-12-02T16:01:00Z', processed_at='2026-12-02T16:01:00Z')
        self.assertEqual(actual['reason'], 'waiting_draw_time')
        self.assertIsNone(actual['accounting_day'])
        self.assertIsNone(actual['draw_open_at'])
        self.assertEqual(actual['admission_day'], '2026-12-02')

    def test_missing_availability_time_is_not_fabricated_for_settlement(self):
        actual = resolve_execution_dates(V2, decision_at='2026-12-02T15:55:00Z',
            draw_open_at='2026-12-02T15:59:00Z', processed_at='2026-12-02T16:01:00Z')
        self.assertEqual(actual['reason'], 'waiting_result_time')
        self.assertEqual(actual['accounting_day'], '2026-12-02')
        self.assertIsNone(actual['result_available_at'])

    def test_availability_cannot_precede_draw_or_exceed_processing_time(self):
        base = dict(decision_at='2026-12-02T15:55:00Z', draw_open_at='2026-12-02T15:59:00Z',
                    processed_at='2026-12-02T16:01:00Z')
        for available in ('2026-12-02T15:58:59Z', '2026-12-02T16:01:01Z'):
            with self.subTest(available=available), self.assertRaises(ValueError):
                resolve_execution_dates(V2, result_available_at=available, **base)

    def test_corrupt_chronology_or_start_date_is_rejected(self):
        base = dict(decision_at='2026-12-02T15:55:00Z')
        for change in (
            {'processed_at': '2026-12-02T15:54:00Z'},
            {'draw_open_at': '2026-12-02T15:54:00Z'},
            {'draw_open_at': '2026-12-02T16:02:00Z', 'processed_at': '2026-12-02T16:01:00Z'},
            {'start_day': '2026-12-03'}, {'start_day': '20261202'}, {'trigger_day': '2026-12-03'},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                resolve_execution_dates(V2, **base, **change)

    def test_legacy_date_bases_remain_explicit_and_different(self):
        times = dict(decision_at='2026-12-02T15:55:00Z', trigger_day='2026-12-01',
                     draw_open_at='2026-12-02T15:59:00Z', processed_at='2026-12-02T16:01:00Z')
        self.assertEqual(resolve_execution_dates({}, **times)['accounting_day'], '2026-12-01')
        self.assertEqual(resolve_execution_dates({'stat_date_basis': 'settlement'}, **times)['accounting_day'],
                         '2026-12-03')
        waiting = resolve_execution_dates({'stat_date_basis': 'settlement'}, decision_at=times['decision_at'])
        self.assertIsNone(waiting['accounting_day'])
        self.assertEqual(waiting['reason'], 'waiting_processing_time')


class DailyExecutionRiskTests(unittest.TestCase):
    def reason(self, control=None, **changes):
        values = dict(net_cents=0, hit_count=0, miss_count=0)
        values.update(changes)
        return daily_stop_reason({'enabled': True} if control is None else control, **values)

    def test_amount_thresholds_use_exact_cents_and_preserve_overshoot(self):
        control = {'enabled': True, 'profit_target': .29, 'loss_limit': .31}
        self.assertEqual(self.reason(control, net_cents=28), '')
        self.assertEqual(self.reason(control, net_cents=29), 'day_profit_target')
        self.assertEqual(self.reason(control, net_cents=-30), '')
        self.assertEqual(self.reason(control, net_cents=-35), 'day_loss_limit')

    def test_refunds_do_not_satisfy_gate_sample_minimum(self):
        control = {'enabled': True, 'hit_rate_gate': {'enabled': True, 'threshold': 50, 'min_settled_count': 2}}
        self.assertEqual(self.reason(control, hit_count=0, miss_count=1, settled_count=20), '')
        self.assertEqual(self.reason(control, hit_count=0, miss_count=2, settled_count=21), 'daily_hit_rate_low')
        self.assertEqual(self.reason(control, hit_count=1, miss_count=1), '')

    def test_financial_gate_uses_financial_outcomes_not_prediction_coverage(self):
        control = {'enabled': True, 'hit_rate_gate': {
            'enabled': True, 'basis': 'financial', 'threshold': 50, 'min_settled_count': 2}}
        self.assertEqual(self.reason(control, hit_count=2, miss_count=0,
            financial_hit_count=0, financial_miss_count=2), 'daily_hit_rate_low')
        self.assertEqual(self.reason(control, hit_count=0, miss_count=2,
            financial_hit_count=1, financial_miss_count=1), '')

    def test_financial_gate_requires_both_financial_counts(self):
        control = {'enabled': True, 'hit_rate_gate': {
            'enabled': True, 'basis': 'financial', 'threshold': 50, 'min_settled_count': 2}}
        for changes in ({}, {'financial_hit_count': 1}, {'financial_miss_count': 1}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, '金融'):
                self.reason(control, hit_count=2, miss_count=0, **changes)

    def test_percentage_threshold_comparison_does_not_round_the_observed_rate(self):
        control = {'enabled': True, 'hit_rate_gate': {'enabled': True, 'threshold': 33.33, 'min_settled_count': 3}}
        self.assertEqual(self.reason(control, hit_count=1, miss_count=2), '')
        control['hit_rate_gate']['threshold'] = 33.34
        self.assertEqual(self.reason(control, hit_count=1, miss_count=2), 'daily_hit_rate_low')

    def test_daily_bet_reservations_count_without_resetting_round_progress(self):
        control = {'enabled': True, 'max_bets': 3}
        self.assertEqual(self.reason(control, settled_count=1, pending_count=1), '')
        self.assertEqual(self.reason(control, settled_count=2, pending_count=1), 'day_max_bets')

    def test_round_quota_only_blocks_starting_a_new_round(self):
        control = {'enabled': True, 'max_rounds': 1}
        self.assertEqual(self.reason(control, starts_count=1, starting=False), '')
        self.assertEqual(self.reason(control, starts_count=1, starting=True), 'day_max_rounds')

    def test_existing_daily_stop_stays_stopped_until_explicit_resume(self):
        self.assertEqual(self.reason({'enabled': False}, stopped_reason='daily_hit_rate_low'), 'daily_hit_rate_low')
        self.assertEqual(self.reason({'enabled': False, 'loss_limit': 1}, net_cents=-500), '')

    def test_money_and_counts_reject_ambiguous_or_invalid_values(self):
        for field in ('hit_count', 'miss_count', 'financial_hit_count', 'financial_miss_count',
                      'settled_count', 'pending_count', 'starts_count'):
            for value in (True, -1, 1.0, '1'):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    self.reason(**{field: value})
        for value in (True, .5, '0', float('inf')):
            with self.subTest(net=value), self.assertRaises(ValueError):
                self.reason(net_cents=value)
        for field, value in (('loss_limit', float('nan')), ('profit_target', .001),
                             ('max_bets', True), ('max_rounds', -1), ('enabled', 1)):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                self.reason({'enabled': True, field: value})


if __name__ == '__main__':
    unittest.main()
