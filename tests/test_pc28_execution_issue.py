from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import patch

from pc28touzhu.domain.pc28_execution_issue import (
    execution_issue_window, guarded_source, trusted_target_issue,
)


NOW = datetime(2026, 11, 30, 3, 5, tzinfo=timezone.utc)
CLOCK = {
    'latest_issue_no': '3512593', 'latest_open_time': '2026-11-30T03:03:00Z',
    'stale': False, 'verified_pc28': True,
}


class TrustedExecutionIssueTests(unittest.TestCase):
    def test_opt_in_is_required_and_scoped(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertFalse(guarded_source({'source_type': 'ai_trading_simulator_export'}))
        with patch.dict(os.environ, {'PC28_TRUSTED_SIMULATOR_EXECUTION': '1'}, clear=True):
            self.assertTrue(guarded_source({'source_type': 'ai_trading_simulator_export'}))
            self.assertFalse(guarded_source({'source_type': 'http_json'}))
            self.assertFalse(guarded_source({'source_type': 'ai_trading_simulator_export'}, 'lottery'))

    def test_clock_authorizes_only_immediate_next_issue(self):
        with patch.dict(os.environ, {'PC28_TRUSTED_SIMULATOR_EXECUTION': '1'}):
            self.assertEqual(trusted_target_issue(CLOCK, now=NOW), '3512594')
            self.assertEqual(execution_issue_window(issue_no='3512594', draw_clock=CLOCK, now=NOW, strict=True)['reason'], 'ok')
            self.assertEqual(execution_issue_window(issue_no='9000100', draw_clock=CLOCK, now=NOW, strict=True)['reason'], 'issue_not_current')

    def test_unverified_stale_or_noncurrent_clock_fails_closed(self):
        with patch.dict(os.environ, {'PC28_TRUSTED_SIMULATOR_EXECUTION': '1'}):
            for clock in (None, {}, {**CLOCK, 'verified_pc28': False}, {**CLOCK, 'stale': True}):
                self.assertEqual(trusted_target_issue(clock, now=NOW), '')
            self.assertFalse(execution_issue_window(issue_no='3512594', draw_clock=CLOCK, now=NOW + timedelta(seconds=200), strict=True)['allowed'])


if __name__ == '__main__':
    unittest.main()
