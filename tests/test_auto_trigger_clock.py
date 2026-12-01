import unittest
from datetime import datetime, timezone
from unittest.mock import Mock
from pc28touzhu.services.auto_trigger_service import run_auto_trigger_cycle, _runtime_retention_cutoffs, _event_retention_cutoffs


class TriggerClockTests(unittest.TestCase):
    def test_injected_clock_controls_both_retention_cutoffs(self):
        from unittest.mock import patch
        repository=Mock()
        repository.list_auto_trigger_rules.return_value=[]
        moment=datetime(2026,9,2,10,tzinfo=timezone.utc)
        with patch('pc28touzhu.services.cycle_recovery_service.detach_expired_delivery_cycles',return_value={}), \
             patch('pc28touzhu.services.cycle_recovery_service.resolve_archived_cycles',return_value={}):
            run_auto_trigger_cycle(repository,user_id=1,now=moment)
        repository.prune_auto_trigger_events.assert_called_once_with(user_id=1,cutoffs_by_status=_event_retention_cutoffs(now=moment))
        expected=_runtime_retention_cutoffs(now=moment)
        repository.prune_auto_trigger_rule_runtime_data.assert_called_once_with(user_id=1,runs_cutoff=expected['runs'],stats_cutoff=expected['stats'])
