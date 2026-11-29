"""Publication time, half-open windows and bounded opening quotas."""
import copy
import unittest


def schedule(**changes):
    from pc28touzhu.domain.rule_lab_entry import normalize_entry
    value = dict(enabled=True, windows=[{'start': '09:01', 'end': '09:59'}],
                 allow_pre_window_signal=True)
    value.update(changes)
    return normalize_entry(value)


class KillGroupEntryTests(unittest.TestCase):
    def test_before_window_permission_uses_publication_not_later_database_arrival(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        pred = dict(created_at='2026-11-26T01:01:10Z', external_fetched_at='2026-11-26T01:00:30Z')
        result = entry_candidate(schedule(allow_pre_window_signal=False), pred,
            target_open_at='2026-11-26T01:03:00Z', starting=True)
        self.assertEqual(result['reason'], 'schedule_signal_before_window')
        result = entry_candidate(schedule(), pred, target_open_at='2026-11-26T01:03:00Z', starting=True)
        self.assertEqual(result['decided_at'], '2026-11-26T01:01:10Z')

    def test_late_fetch_cannot_be_backdated_to_created_at(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        result = entry_candidate(schedule(), dict(created_at='2026-11-26T01:01:10Z',
            external_fetched_at='2026-11-26T01:02:40Z'), target_open_at='2026-11-26T01:03:00Z', starting=True)
        self.assertEqual(result['reason'], 'window_too_short')

    def test_signal_waits_for_window_but_not_beyond_its_age(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        pred = {'created_at': '2026-11-26T01:00:00Z'}
        result = entry_candidate(schedule(), pred, target_open_at='2026-11-26T01:03:00Z', starting=True)
        self.assertEqual(result['decided_at'], '2026-11-26T01:01:00Z')
        result = entry_candidate(schedule(signal_max_age_seconds=59), pred,
            target_open_at='2026-11-26T01:03:00Z', starting=True)
        self.assertEqual(result['reason'], 'schedule_signal_stale')

    def test_activity_continues_outside_windows_and_new_cycles_do_not(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        pred = {'created_at': '2026-11-26T02:00:00Z'}
        args = dict(target_open_at='2026-11-26T02:01:00Z')
        self.assertTrue(entry_candidate(schedule(), pred, starting=False, **args)['allowed'])
        self.assertEqual(entry_candidate(schedule(), pred, starting=True, **args)['reason'], 'outside_schedule_window')

    def test_decision_waits_until_previous_settlement_is_available(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        result = entry_candidate(schedule(receive_delay_seconds=10),
            {'created_at': '2026-11-26T01:01:00Z'}, target_open_at='2026-11-26T01:03:00Z',
            previous_available_at='2026-11-26T01:01:20Z', earliest='2026-11-26T01:01:50Z', starting=True)
        self.assertEqual(result['decided_at'], '2026-11-26T01:01:50Z')

    def test_weekdays_end_exclusion_and_midnight_are_explicit(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate
        pred = {'created_at': '2026-11-26T01:59:00Z'}
        self.assertFalse(entry_candidate(schedule(), pred, target_open_at='2026-11-26T02:00:00Z', starting=True)['allowed'])
        self.assertFalse(entry_candidate(schedule(weekdays=[1]), {'created_at': '2026-11-26T01:02:00Z'},
            target_open_at='2026-11-26T01:03:00Z', starting=True)['allowed'])
        midnight = schedule(windows=[{'start': '00:00', 'end': '00:59'}])
        event = entry_candidate(midnight, {'created_at': '2026-11-26T15:59:50Z'},
            target_open_at='2026-11-26T16:01:00Z', starting=True)
        self.assertEqual(event['decided_at'], '2026-11-26T16:00:00Z')
        self.assertEqual(event['entry_date'], '2026-11-27')

    def test_normalization_rejects_ambiguous_overlapping_and_unbounded_inputs(self):
        from pc28touzhu.domain.rule_lab_entry import normalize_entry
        for value in (dict(enabled='yes'), dict(enabled=False, windows=[]),
                      dict(enabled=True, windows=[{'start': '09:00', 'end': '10:00'}, {'start': '09:30', 'end': '11:00'}]),
                      dict(enabled=True, windows=[{'start': '22:00', 'end': '01:00'}]),
                      dict(enabled=True, windows=[{'start': '09:00', 'end': '10:00'}], weekdays=[]),
                      dict(enabled=True, windows=[{'start': '09:00', 'end': '10:00'}], receive_delay_seconds=True)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                normalize_entry(value)

    def test_quota_is_committed_only_after_an_actual_opening(self):
        from pc28touzhu.domain.rule_lab_entry import entry_candidate, admit_entry
        config = schedule(max_starts_per_day=1)
        event = entry_candidate(config, {'created_at': '2026-11-26T01:01:10Z'},
                                target_open_at='2026-11-26T01:03:00Z', starting=True)
        state = {}
        probe = admit_entry(config, state, event, starting=True, commit=False)
        self.assertTrue(probe['allowed'])
        self.assertEqual(state, {})
        self.assertEqual(probe['runtime'], {})
        committed = admit_entry(config, state, event, starting=True, commit=True)
        self.assertEqual(committed['runtime']['starts'], 1)
        blocked = admit_entry(config, committed['runtime'], event, starting=True)
        self.assertEqual(blocked['reason'], 'schedule_day_limit')
        self.assertTrue(admit_entry(config, committed['runtime'], event, starting=False)['allowed'])
        next_day = entry_candidate(config, {'created_at': '2026-11-27T01:01:10Z'},
                                   target_open_at='2026-11-27T01:03:00Z', starting=True)
        new = admit_entry(config, committed['runtime'], next_day, starting=True, commit=True)
        self.assertEqual(new['runtime']['starts'], 1)
        self.assertEqual(len(new['runtime']['windows']), 1)


if __name__ == '__main__':
    unittest.main()
