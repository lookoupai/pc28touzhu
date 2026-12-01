"""Always is a real opening condition; execution gates remain mandatory."""
from datetime import timedelta
from unittest.mock import Mock
from tests.test_cycle_runtime import CycleFixture
from pc28touzhu.services.auto_trigger_service import (
    _normalize_conditions, _match_condition, run_auto_trigger_cycle, update_auto_trigger_rule,
)


class AlwaysTests(CycleFixture):
    def always_rule(self, fixed=False):
        if fixed:
            self.sub=self.repo.create_subscription_record(user_id=self.user_id,source_id=self.source['id'],
                status='standby',strategy={'play_filter':{'mode':'selected','selected_keys':['combo:小单']},
                'staking_policy':{'mode':'fixed','fixed_amount':1},
                'settlement_policy':{'rule_source':'subscription_fixed','settlement_rule_id':'pc28_netdisk_regular'}})
        rule=self.rule(targets=[self.targets[0]],limit=2)
        return update_auto_trigger_rule(self.repo,user_id=self.user_id,rule_id=rule['id'],
            payload={'conditions':[{'type':'always','metric':'combo'}]})['item']

    def evaluate(self, rule, **clock_changes):
        fetcher=Mock(side_effect=AssertionError('must not request prediction performance'))
        clock={'latest_issue_no':str(self.latest),'latest_open_time':(self.now-timedelta(seconds=20)).isoformat(),
               'fetched_at':self.now.isoformat(),'stale':False,**clock_changes}
        result=run_auto_trigger_cycle(self.repo,user_id=self.user_id,rule_id=rule['id'],now=self.now,
                                      draw_clock=clock,fetcher=fetcher)
        fetcher.assert_not_called()
        return result

    def test_always_roundtrip_has_no_fake_threshold(self):
        condition={'type':'always','metric':'combo'}
        self.assertEqual(_normalize_conditions([condition]),[condition])
        self.assertIsNotNone(_match_condition(condition,{}))
        with self.assertRaises(ValueError):
            _normalize_conditions([{**condition,'threshold':0,'operator':'gte'}])

    def test_roll_and_fixed_start_without_performance(self):
        for fixed in (False,True):
            with self.subTest(fixed=fixed):
                rule=self.always_rule(fixed)
                self.signal()
                self.assertEqual(self.evaluate(rule)['summary']['triggered_count'],1)
                self.assertEqual(self.evaluate(rule)['summary']['triggered_count'],0)

    def assert_missing_and_stale(self, fixed):
        rule=self.always_rule(fixed)
        self.assertEqual(self.evaluate(rule)['summary']['triggered_count'],0)
        self.signal()
        self.assertEqual(self.evaluate(rule,stale=True)['summary']['triggered_count'],0)

    def test_roll_missing_signal_and_stale_clock_do_not_start(self):
        self.assert_missing_and_stale(False)

    def test_fixed_missing_signal_and_stale_clock_do_not_start(self):
        self.assert_missing_and_stale(True)

    def test_expired_signal_does_not_consume_a_roll(self):
        rule=self.always_rule()
        self.signal(self.latest)
        result=self.evaluate(rule)
        self.assertEqual(result['summary']['triggered_count'],0)
        self.assertIsNone(self.session(rule))

    def assert_mixed_or_unavailable(self,fixed,guard=False,draw=False):
        rule=self.always_rule(fixed)
        other={'type':'draw_streak','metric':'combo','bet_value':'小单','operator':'gte','threshold':3} if draw else {
            'type':'hit_rate','metric':'combo','operator':'gte','threshold':35,'window_size':20,'min_sample_count':20}
        payload={'conditions':[{'type':'always','metric':'combo'}]+([] if guard else [other]),
                 'guard_groups':[{'name':'需预测','conditions':[other]}] if guard else []}
        rule=update_auto_trigger_rule(self.repo,user_id=self.user_id,rule_id=rule['id'],payload=payload)['item']
        self.signal()
        clock={'latest_issue_no':str(self.latest),'latest_open_time':(self.now-timedelta(seconds=20)).isoformat(),
               'fetched_at':self.now.isoformat(),'stale':False}
        unavailable=Mock(side_effect=RuntimeError('performance unavailable'))
        result=run_auto_trigger_cycle(self.repo,user_id=self.user_id,rule_id=rule['id'],now=self.now,
            draw_clock=clock,fetcher=unavailable,draw_fetcher=unavailable)
        self.assertEqual(result['summary']['triggered_count'],0 if guard else 1,result)
        self.assertEqual(result['summary']['failed_count'],0,result)

    def test_roll_always_or_unavailable_prediction(self):self.assert_mixed_or_unavailable(False)
    def test_fixed_always_or_unavailable_prediction(self):self.assert_mixed_or_unavailable(True)
    def test_roll_always_or_unavailable_draw_history(self):self.assert_mixed_or_unavailable(False,draw=True)
    def test_fixed_always_or_unavailable_draw_history(self):self.assert_mixed_or_unavailable(True,draw=True)
    def test_roll_always_does_not_bypass_prediction_guard(self):self.assert_mixed_or_unavailable(False,guard=True)
    def test_fixed_always_does_not_bypass_prediction_guard(self):self.assert_mixed_or_unavailable(True,guard=True)
