from datetime import datetime, timezone
import unittest
from unittest.mock import patch

from pc28touzhu.services.pc28_draw_service import _fetch_verified_pc28_clock


def draw(issue, opened, result):
    return {'issue_no': str(issue), 'open_time': opened, 'result_number': result}


NOW = datetime(2026, 11, 30, 3, 20, tzinfo=timezone.utc)


class VerifiedDrawClockTests(unittest.TestCase):
    def test_bootstrap_ignores_a_numeric_outlier_and_requires_matching_pair(self):
        official = [
            draw(9000099, '2026-11-30T03:05:00Z', 21),
            draw(3512594, '2026-11-30T03:06:30Z', 19),
            draw(3512593, '2026-11-30T03:03:00Z', 15),
        ]
        independent = [
            draw(3512594, '2026-11-30T03:06:30Z', 19),
            draw(3512593, '2026-11-30T03:03:00Z', 15),
        ]
        with (
            patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official),
            patch('pc28touzhu.services.pc28_draw_service._fetch_jnd_recent_draws', return_value=independent),
        ):
            clock = _fetch_verified_pc28_clock(previous=None, now=NOW)
        self.assertEqual(clock['latest_issue_no'], '3512594')
        self.assertTrue(clock['verified_pc28'])

    def test_existing_anchor_does_not_jump_a_missing_issue(self):
        previous = {
            'latest_issue_no': '100', 'latest_open_time': '2026-11-30T03:00:00Z',
            'latest_result_number': 16,
        }
        official = [
            draw(102, '2026-11-30T03:07:00Z', 18),
            draw(100, '2026-11-30T03:00:00Z', 16),
        ]
        with patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official):
            clock = _fetch_verified_pc28_clock(previous=previous, now=NOW)
        self.assertEqual(clock['latest_issue_no'], '100')

    def test_confirmed_pair_recovers_anchor_gap_when_primary_source_had_a_catchup(self):
        previous = {
            'latest_issue_no': '100', 'latest_open_time': '2026-11-30T03:00:00Z',
            'latest_result_number': 16,
        }
        official = [
            draw(104, '2026-11-30T03:14:00Z', 20),
            draw(103, '2026-11-30T03:10:30Z', 19),
            draw(100, '2026-11-30T03:00:00Z', 16),
        ]
        independent = [official[0], official[1]]
        with (
            patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official),
            patch('pc28touzhu.services.pc28_draw_service._fetch_jnd_recent_draws', return_value=independent),
        ):
            clock = _fetch_verified_pc28_clock(previous=previous, now=NOW)
        self.assertEqual(clock['latest_issue_no'], '104')

    def test_bootstrap_falls_back_to_feiji_if_jnd_is_unavailable(self):
        official = [draw(101, '2026-11-30T03:03:30Z', 17), draw(100, '2026-11-30T03:00:00Z', 16)]
        with (
            patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official),
            patch('pc28touzhu.services.pc28_draw_service._fetch_jnd_recent_draws', side_effect=RuntimeError('503')),
            patch('pc28touzhu.services.pc28_draw_service._fetch_feiji_recent_draws', return_value=official),
        ):
            clock = _fetch_verified_pc28_clock(previous=None, now=NOW)
        self.assertEqual(clock['latest_issue_no'], '101')

    def test_feiji_result_pair_can_corroborate_despite_undocumented_display_zone(self):
        official = [
            draw(104, '2026-11-30T03:14:00Z', 20),
            draw(103, '2026-11-30T03:10:30Z', 19),
            draw(100, '2026-11-30T03:00:00Z', 16),
        ]
        feiji = [
            {**draw(104, '2026-11-29T22:14:00Z', 20), 'open_time': None},
            {**draw(103, '2026-11-29T22:10:30Z', 19), 'open_time': None},
        ]
        with (
            patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official),
            patch('pc28touzhu.services.pc28_draw_service._fetch_jnd_recent_draws', side_effect=RuntimeError('503')),
            patch('pc28touzhu.services.pc28_draw_service._fetch_feiji_recent_draws', return_value=feiji),
        ):
            clock = _fetch_verified_pc28_clock(previous={
                'latest_issue_no': '100', 'latest_open_time': '2026-11-30T03:00:00Z',
                'latest_result_number': 16,
            }, now=NOW)
        self.assertEqual(clock['latest_issue_no'], '104')

    def test_anchor_conflicting_official_result_fails_closed(self):
        previous = {
            'latest_issue_no': '100', 'latest_open_time': '2026-11-30T03:00:00Z',
            'latest_result_number': 16,
        }
        official = [draw(100, '2026-11-30T03:00:00Z', 17)]
        with patch('pc28touzhu.services.pc28_draw_service._fetch_official_recent_draws', return_value=official):
            with self.assertRaisesRegex(ValueError, 'anchor_conflict'):
                _fetch_verified_pc28_clock(previous=previous, now=NOW)


if __name__ == '__main__':
    unittest.main()
