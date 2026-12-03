"""Full preview/create contract for finite rollover laboratory settings."""
import copy
import unittest
from datetime import datetime, timezone, timedelta

from tests.test_rule_lab_auto_trigger import NOW
from tests.lab_promotion_fixture import PromotionRuntimeFixture
from pc28touzhu.domain.rule_lab import build_experiments_from_conditions, normalize_batch_payload
from pc28touzhu.services.dispatch_service import dispatch_signal


class LabAutoTriggerParityTests(PromotionRuntimeFixture):
    def batch_with_roll(self, *, transition='carry', funding_mode='fixed', delay=0, risk=None,
                        mode='win_streak_roll', amount=10, settlement='pc28_high_regular', entry_enabled=True,
                        windows=None):
        funds = {
            'version': 2, 'mode': mode, 'initial_capital': 1000,
            'max_stake': 500, 'selection': {'mode': 'follow'},
            'entry': {'enabled': True, 'windows': windows or [{'start': '00:00', 'end': '00:59'}],
                'weekdays': [1, 2, 3, 4, 5, 6, 7], 'allow_pre_window_signal': True,
                'signal_max_age_seconds': 300, 'receive_delay_seconds': delay,
                'max_starts_per_window': 1, 'max_starts_per_day': 1},
        }
        if not entry_enabled:
            funds['entry']={'enabled':False}
        if mode == 'win_streak_roll':
            funds.update(target_streak=3, roll_mode='chain', on_target='close_day', on_bust='close_day',
                cycle_funding=({'mode': 'equity_percent', 'percent': 25}
                    if funding_mode == 'equity_percent' else {'mode': 'fixed'}), day_transition=transition)
        config = normalize_batch_payload({
            'name': '凌晨限定 · 中位绝差回归杀组三关 · 00:00–00:59每日一轮 · 39条件×2OK',
            'mode': 'backtest', 'predictor_id': 15, 'metric': 'kill_group', 'stake_amount': amount,
            'start_date': '2026-11-01', 'end_date': '2026-11-30',
            'risk_policy': risk or {'version': 1, 'mode': 'round',
                'round': {'enabled': False}, 'day': {'enabled': False}, 'cooldown_issues': 0},
            'staking_policy': funds,
        }, now=NOW)
        definitions = build_experiments_from_conditions('kill_group', [
            {'type': 'hit_streak', 'operator': 'gte', 'threshold': 2}],
            settlement_rule_ids=[settlement])
        batch = self.store.create_batch(self.uid, config, '预测来源15', definitions, now=NOW)
        experiment_id = self.store.list_experiments(self.uid, batch['id'])[0]['id']
        return {'kind': 'experiment', 'batch_id': batch['id'], 'experiment_id': experiment_id}

    def test_roll_lab_entry_maps_to_condition_schedule_daily_quota_and_limits(self):
        origin = self.batch_with_roll()
        preview = self.ready(origin=origin)
        self.assertTrue(preview['can_create'], preview['blockers'])
        self.assertEqual(preview['draft']['max_starts_per_day'], 1)
        rule = preview['mapped']['rule']
        self.assertEqual(rule['trigger_mode'], 'condition_schedule')
        self.assertEqual(rule['schedule']['timezone'], 'Asia/Shanghai')
        self.assertEqual(rule['schedule']['windows'], [{'id': 'lab-1', 'start': '00:00', 'end': '00:59'}])
        self.assertEqual(rule['schedule']['weekdays'], ['Mon','Tue','Wed','Thu','Fri','Sat','Sun'])
        self.assertTrue(rule['schedule']['allow_pre_window_signal'])
        self.assertEqual(rule['schedule']['signal_max_age_seconds'], 300)
        self.assertEqual(rule['cycle_policy']['max_starts_per_day'], 1)
        self.assertEqual(rule['cycle_policy']['max_starts_per_window'], 1)
        strategy = preview['mapped']['subscription']
        self.assertEqual(strategy['staking_policy']['execution_limits'], {
            'version': 1, 'initial_capital': 1000.0, 'max_stake': 500.0, 'day_transition': 'carry'})
        self.assertEqual(strategy['staking_policy']['target_streak'], 3)
        self.assertEqual(rule['cycle_policy']['on_target'], 'close_day')
        self.assertEqual(rule['cycle_policy']['on_bust'], 'close_day')
        self.assertFalse(any(x['field'] in {'staking_policy.initial_capital','staking_policy.max_stake'}
                             for x in preview['differences']))
        created = self.create(preview, 'roll-parity-create')
        saved = self.repo.get_auto_trigger_rule(created['rule_id'])
        subscription = self.repo.get_subscription(created['subscription_id'])
        self.assertEqual(saved['status'], 'inactive')
        self.assertEqual(saved['trigger_mode'], 'condition_schedule')
        self.assertEqual(saved['cycle_policy']['max_starts_per_day'], 1)
        self.assertEqual(subscription['strategy_v2']['staking_policy']['execution_limits']['max_stake'], 500)
        self.assertEqual(self.counts()['execution_jobs'], 0)

    def test_day_risk_quota_and_entry_quota_use_the_tighter_enabled_limit(self):
        risk = {'version': 1, 'mode': 'round', 'round': {'enabled': False},
                'day': {'enabled': True, 'max_rounds': 2}, 'cooldown_issues': 0}
        preview = self.ready(origin=self.batch_with_roll(risk=risk))
        self.assertTrue(preview['can_create'], preview['blockers'])
        self.assertEqual(preview['draft']['max_starts_per_day'], 1)
        self.assertEqual(preview['mapped']['rule']['cycle_policy']['max_starts_per_day'], 1)

    def test_enabled_day_risk_uses_settlement_date_basis(self):
        risk = {'version': 1, 'mode': 'round', 'round': {'enabled': False},
                'day': {'enabled': True, 'profit_target': 20, 'loss_limit': 20}, 'cooldown_issues': 0}
        preview = self.ready(origin=self.batch_with_roll(risk=risk))
        self.assertTrue(preview['can_create'],preview['blockers'])
        self.assertEqual(preview['mapped']['rule']['daily_risk_control']['stat_date_basis'],'settlement')
        self.assertFalse(any(item['code'] == 'settlement_date_risk' for item in preview['differences']))

    def test_unrepresentable_entry_and_funding_policies_remain_blocked(self):
        for changes, field in (({'delay': 1}, 'staking_policy.entry.receive_delay_seconds'),
                               ({'transition': 'restart'}, 'staking_policy.day_transition'),
                               ({'funding_mode': 'equity_percent'}, 'staking_policy.cycle_funding')):
            with self.subTest(field=field):
                preview = self.ready(origin=self.batch_with_roll(**changes))
                self.assertFalse(preview['can_create'])
                self.assertTrue(any(item['field'] == field for item in preview['blockers']), preview['blockers'])

    def test_existing_unlimited_nonroll_policy_does_not_acquire_finite_budget(self):
        self.assertTrue(self.ready().get('can_create'))
        self.assertNotIn('execution_limits', self.ready()['mapped']['subscription']['staking_policy'])

    def test_financial_gate_stops_partial_loss_even_when_prediction_direction_is_covered(self):
        risk={'version':1,'mode':'round','round':{'enabled':False},
              'day':{'enabled':True,'hit_rate_gate':{
                  'enabled':True,'threshold':50,'min_settled_count':1}},'cooldown_issues':0}
        origin=self.batch_with_roll(mode='fixed',amount=10,
            settlement='pc28_fullpay_2_8_regular',risk=risk,entry_enabled=False)
        preview=self.ready(origin=origin)
        self.assertTrue(preview['can_create'],preview['blockers'])
        self.assertEqual(preview['mapped']['rule']['daily_risk_control']['hit_rate_gate']['basis'],'financial')
        created=self.create(preview,'financial-gate-parity')
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule_status
        update_auto_trigger_rule_status(self.repo,rule_id=created['rule_id'],user_id=self.uid,status='active')
        self.rid=created['rule_id'];self.sid=created['subscription_id'];self.rule=self.repo.get_auto_trigger_rule(self.rid)
        self.route_id=self.rule['routes'][0]['id'];self.metric='kill_group';self.value='小双'
        job=self.start()
        self.settle((1,4,8))
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(event['net_delta'],-20)
        self.assertTrue(event['prediction_hit'])
        stat=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,stat_date=self.day)
        self.assertEqual((stat['hit_count'],stat['miss_count'],stat['status']), (1,0,'stopped'))

    def test_midnight_kill_roll_promotes_and_dispatches_one_funded_cycle(self):
        origin=self.batch_with_roll()
        preview=self.ready(origin=origin)
        self.assertTrue(preview['can_create'],preview['blockers'])
        created=self.create(preview,'midnight-kill-roll-e2e')
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule_status
        update_auto_trigger_rule_status(self.repo,rule_id=created['rule_id'],user_id=self.uid,status='active')
        self.rid=created['rule_id'];self.sid=created['subscription_id'];self.rule=self.repo.get_auto_trigger_rule(self.rid)
        self.route_id=self.rule['routes'][0]['id'];self.metric='kill_group';self.value='小双'
        self.now=datetime(2026,12,2,16,30,tzinfo=timezone.utc) # 00:30 Shanghai, in the half-open window.
        self.latest=4000000
        signal=self.signal()
        result=self.evaluate()
        self.assertEqual(result['summary']['triggered_count'],1,result)
        self.assertEqual(self.counts()['execution_jobs'],1)
        job=self.repo.list_execution_jobs(user_id=self.uid)[0]
        self.assertEqual(job['stake_plan']['amount'],9)
        self.assertEqual(job['stake_plan']['per_combo_amount'],3)
        starts=self.repo.get_auto_trigger_cycle_daily_starts(rule_id=self.rid,subscription_id=self.sid,
            user_id=self.uid,stat_date=self.day)
        self.assertEqual(starts['starts_count'],1)
        self.assertEqual(signal['issue_no'],'4000001')

    def test_midnight_kill_roll_settles_three_periods_and_resumes_next_day_with_carried_budget(self):
        origin=self.batch_with_roll()
        preview=self.ready(origin=origin)
        self.assertTrue(preview['can_create'],preview['blockers'])
        created=self.create(preview,'midnight-kill-roll-full-cycle')
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule_status
        update_auto_trigger_rule_status(self.repo,rule_id=created['rule_id'],user_id=self.uid,status='active')
        self.rid=created['rule_id'];self.sid=created['subscription_id'];self.rule=self.repo.get_auto_trigger_rule(self.rid)
        self.route_id=self.rule['routes'][0]['id'];self.metric='kill_group';self.value='小双'
        self.now=datetime(2026,12,2,16,30,tzinfo=timezone.utc) # 00:30 Shanghai.
        self.latest=4000000

        job=self.start()
        for period in range(3):
            if period:
                self.advance(1)
                signal=self.signal()
                dispatched=dispatch_signal(self.repo,signal['id'],draw_clock=self.clock())
                self.assertEqual(dispatched['created_count'],1,dispatched)
                job=self.repo.list_execution_jobs(user_id=self.uid)[-1]
            if period == 0:
                self.assertEqual(job['stake_plan']['amount'],9)
                self.assertEqual(job['stake_plan']['per_combo_amount'],3)
            self.settle((1,2,4))
            state=self.repo.get_auto_trigger_cycle_state(rule_id=self.rid,subscription_id=self.sid,
                user_id=self.uid,route_id=self.route_id)
            if period < 2:
                self.assertEqual((state['status'],state['win_streak']),('running',period+1),state)
            else:
                self.assertEqual((state['status'],state['stop_reason']),('stopped','win_streak_target'),state)

        self.assertEqual(self.session()['status'],'day_closed')
        day_one_starts=self.repo.get_auto_trigger_cycle_daily_starts(rule_id=self.rid,
            subscription_id=self.sid,user_id=self.uid,stat_date=self.day)
        self.assertEqual(day_one_starts['starts_count'],1)
        with self.repo.transaction() as unit:
            day_one_ledger=unit.get_auto_trigger_execution_funding_ledger(user_id=self.uid,
                rule_id=self.rid,subscription_id=self.sid,route_id=self.route_id,initial_capital_cents=100000)
        self.assertEqual(day_one_ledger['event_count'],3)
        self.assertGreater(day_one_ledger['settled_net_cents'],0)

        self.now+=timedelta(days=1)
        self.advance(2) # The latest draw must be newer than the previous cycle's settled issue.
        signal=self.signal()
        next_day=self.evaluate()
        self.assertEqual(next_day['summary']['triggered_count'],1,next_day)
        next_job=self.repo.list_execution_jobs(user_id=self.uid)[-1]
        self.assertEqual((next_job['stake_plan']['amount'],next_job['stake_plan']['per_combo_amount']),(9,3))
        day_two_starts=self.repo.get_auto_trigger_cycle_daily_starts(rule_id=self.rid,
            subscription_id=self.sid,user_id=self.uid,stat_date=self.day)
        self.assertEqual(day_two_starts['starts_count'],1)
        with self.repo.transaction() as unit:
            day_two_ledger=unit.get_auto_trigger_execution_funding_ledger(user_id=self.uid,
                rule_id=self.rid,subscription_id=self.sid,route_id=self.route_id,initial_capital_cents=100000)
        self.assertEqual(day_two_ledger['initial_capital_cents'],100000)
        self.assertEqual(day_two_ledger['available_cents'],
            100000+day_two_ledger['settled_net_cents']-day_two_ledger['reserved_cents'])
        self.assertEqual(day_two_ledger['event_count'],4)
        self.assertEqual(signal['issue_no'],str(self.latest+1))

    def test_financial_day_risk_is_assigned_to_settlement_date(self):
        risk={'version':1,'mode':'round','round':{'enabled':False},
              'day':{'enabled':True,'hit_rate_gate':{
                  'enabled':True,'threshold':50,'min_settled_count':1}},'cooldown_issues':0}
        origin=self.batch_with_roll(risk=risk,settlement='pc28_fullpay_2_8_regular',
            windows=[{'start':'23:55','end':'24:00'}])
        preview=self.ready(origin=origin)
        self.assertTrue(preview['can_create'],preview['blockers'])
        self.assertEqual(preview['mapped']['rule']['daily_risk_control']['stat_date_basis'],'settlement')
        created=self.create(preview,'financial-settlement-day')
        from pc28touzhu.services.auto_trigger_service import update_auto_trigger_rule_status
        update_auto_trigger_rule_status(self.repo,rule_id=created['rule_id'],user_id=self.uid,status='active')
        self.rid=created['rule_id'];self.sid=created['subscription_id'];self.rule=self.repo.get_auto_trigger_rule(self.rid)
        self.route_id=self.rule['routes'][0]['id'];self.metric='kill_group';self.value='小双'
        self.now=datetime(2026,12,2,15,55,tzinfo=timezone.utc) # 23:55 Shanghai; entry day.
        self.latest=4000000
        event_day=self.day
        job=self.start()
        event=self.repo.get_progression_event(job['progression_event_id'])
        self.assertEqual(event['auto_trigger_stat_date'],event_day)

        self.repo.report_job_result(str(job['id']),'offline-audit',1,'delivered','local-only',
            self.now.isoformat(),{},None)
        self.now+=timedelta(minutes=6) # Settle just after Beijing midnight.
        self.settle((9,10,11))
        settlement_day=self.day
        self.assertNotEqual(event_day,settlement_day)
        entry_stat=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,stat_date=event_day)
        settled_stat=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,stat_date=settlement_day)
        self.assertEqual(entry_stat['settled_event_count'],0)
        self.assertEqual((settled_stat['hit_count'],settled_stat['miss_count'],settled_stat['status']),
                         (1,0,'stopped'))
        financial=self.repo.get_auto_trigger_financial_hit_counts(user_id=self.uid,rule_id=self.rid,
            stat_date=settlement_day,stat_date_basis='settlement')
        self.assertEqual((financial['financial_hit_count'],financial['financial_miss_count']),(0,1))
        self.assertEqual(self.session()['status'],'day_closed')

        self.now=datetime(2026,12,4,15,55,tzinfo=timezone.utc) # Next Beijing day, same entry window.
        self.latest=4000002
        self.signal()
        resumed=self.evaluate()
        self.assertEqual(resumed['summary']['triggered_count'],1,resumed)


if __name__ == '__main__':
    unittest.main()
