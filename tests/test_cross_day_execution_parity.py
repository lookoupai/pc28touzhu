import os
import tempfile
import unittest
from datetime import datetime,timezone
from pathlib import Path
from tests.cross_day_execution_fixture import dual_run


class CrossDayExecutionParityTests(unittest.TestCase):
    def run_case(self,**kwargs):
        result=dual_run(**kwargs)
        self.assertEqual(result['summary']['status'],'pass',result['summary'])
        self.assertGreater(result['accepted'],0)
        return result

    def test_four_modes_across_midnight_use_actual_engines(self):
        for mode,metric in [('fixed','big_small'),('martingale','odd_even'),('win_streak_roll','big_small'),('fixed','kill_group')]:
            with self.subTest(mode=mode,metric=metric):self.run_case(mode=mode,metric=metric)

    def test_delayed_results_and_worker_restart(self):
        self.run_case(count=16,delays={1:240,3:250},page_size=1,restart=True)

    def test_kill_group_chase_matches_laboratory_issue_by_issue(self):
        for multiplier in (2,3):
            with self.subTest(multiplier=multiplier):
                result=self.run_case(count=78,metric='kill_group',mode='martingale',
                    settlement='pc28_high_regular',chase_multiplier=multiplier)
                self.assertTrue(any(row['stop_reason']=='chase_profit' for row in result['right']))

    def test_visible_prediction_streak_condition(self):
        self.run_case(count=24,condition=dict(type='hit_streak',operator='gte',threshold=2))

    def test_refund_rules_with_13_14_and_triplets(self):
        for metric in ('big_small','odd_even','combo'):
            with self.subTest(metric=metric):self.run_case(count=24,metric=metric,settlement='pc28_high_regular')

    def test_seven_days_of_big_small_and_odd_even(self):
        destination=os.environ.get('PC28_PARITY_EVIDENCE_DIR')
        for metric in ('big_small','odd_even'):
            with self.subTest(metric=metric):
                output=Path(destination)/metric if destination else None
                result=self.run_case(count=2880,metric=metric,origin=datetime(2026,11,26,15,58,50,tzinfo=timezone.utc),output=output)
                self.assertEqual(result['summary']['candidate_count'],2880)
                self.assertEqual(len(result['lab_days']),7)
                self.assertEqual(result['summary']['online_shadow'],'pending')


if __name__=='__main__':unittest.main()
