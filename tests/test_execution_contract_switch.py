"""No production database: safe switch uses temporary real API and SQLite paths."""
import copy
import json
import sqlite3
import hashlib
import importlib.util
import io
from contextlib import redirect_stdout,redirect_stderr
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from tests.lab_promotion_fixture import PromotionRuntimeFixture
from tests.test_execution_contract import V2
from pc28touzhu.api.app import PlatformApiApplication, build_testing_environ
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value
from pc28touzhu.services.auto_trigger_service import (update_auto_trigger_rule,
    update_auto_trigger_rule_status,stop_auto_trigger_rule_current_run,list_auto_trigger_rules)


class ExecutionContractSwitchTests(PromotionRuntimeFixture):
    def setUp(self):
        super().setUp()
        self.promote(mode='fixed',metric='big_small',risk=dict(version=1,mode='round',
            round=dict(enabled=True,profit_target=1),day=dict(enabled=True,loss_limit=20),cooldown_issues=0))
        self.app=PlatformApiApplication(self.repo,'offline','fixture-secret',rule_lab_service=self.service)

    def request(self,payload):
        env=build_testing_environ('/api/platform/auto-trigger-rules/'+str(self.rid),method='POST',body=payload,
            headers={'HTTP_COOKIE':SESSION_COOKIE_NAME+'='+build_session_cookie_value(self.uid,'fixture-secret')})
        captured={}
        def respond(status,headers):captured['status']=int(status.split()[0])
        captured['body']=json.loads(b''.join(self.app(env,respond)))
        return captured

    def method(self,name):
        method=getattr(self.repo,name,None)
        self.assertTrue(callable(method),'Missing controlled contract switch capability: '+name)
        return method

    def inactive(self):
        stop_auto_trigger_rule_current_run(self.repo,user_id=self.uid,rule_id=self.rid)
        update_auto_trigger_rule_status(self.repo,user_id=self.uid,rule_id=self.rid,status='inactive')

    def preview_switch(self,**changes):
        values=dict(user_id=self.uid,rule_id=self.rid,effective_stat_date='2026-12-03',
            request_id='switch-test-1',now=self.now.isoformat())
        values.update(changes)
        return self.method('preview_execution_contract_switch')(**values)

    def apply_switch(self,manifest,**changes):
        values=dict(user_id=self.uid,rule_id=self.rid,manifest=manifest,now='2026-12-02T16:01:00Z')
        values.update(changes)
        return self.method('apply_execution_contract_switch')(**values)

    def test_real_api_blocks_eventful_contract_and_legacy_basis_changes(self):
        self.start()
        for change in (V2,dict(stat_date_basis='trigger')):
            response=self.request(dict(daily_risk_control=dict(self.rule['daily_risk_control'],**change)))
            self.assertEqual(response['status'],409,response)
            self.assertEqual(response['body'].get('code'),'execution_contract_locked')
        self.assertEqual(self.request(dict(name='rename allowed'))['status'],200)
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid)['daily_risk_control'],self.rule['daily_risk_control'])

    def test_unused_rule_can_select_version(self):
        response=self.request(dict(daily_risk_control=dict(self.rule['daily_risk_control'],**V2)))
        self.assertEqual(response['status'],200,response)
        self.assertEqual(response['body']['item']['daily_risk_control']['execution_contract_version'],2)

    def test_preview_is_read_only_and_apply_is_atomic_idempotent(self):
        self.inactive()
        before=self.repo.get_auto_trigger_rule(self.rid)
        plan=self.preview_switch()
        self.assertTrue(plan['eligible'],plan)
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid),before)
        with self.assertRaises(ValueError):self.apply_switch(plan['manifest'],now=self.now.isoformat())
        result=self.apply_switch(plan['manifest'])
        self.assertTrue(result['applied'])
        self.assertEqual(result['item']['status'],'inactive')
        self.assertEqual(result['item']['daily_risk_control']['execution_contract_version'],2)
        self.assertFalse(self.apply_switch(plan['manifest'])['applied'])
        with self.repo._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM auto_trigger_execution_contract_switches').fetchone()[0],1)

    def test_preview_requires_inactive_and_no_unfinished_money(self):
        self.start()
        plan=self.preview_switch()
        self.assertFalse(plan['eligible'])
        self.assertIn('rule_active',[item['code'] for item in plan['blockers']])
        self.assertIn('unfinished_events',[item['code'] for item in plan['blockers']])

    def test_apply_rechecks_config_owner_and_planned_day(self):
        self.inactive();manifest=self.preview_switch()['manifest']
        with self.assertRaises(ValueError):self.apply_switch(manifest,user_id=self.other)
        with self.assertRaises(ValueError):self.apply_switch(manifest,now='2026-12-03T16:01:00Z')
        update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'name':'changed'})
        with self.assertRaises(ValueError) as caught:self.apply_switch(manifest)
        self.assertEqual(getattr(caught.exception,'code',None),'stale_switch_manifest')
        self.assertNotEqual(self.repo.get_auto_trigger_rule(self.rid)['daily_risk_control'].get('execution_contract_version'),2)

    def test_historical_getters_and_list_keep_legacy_day_after_switch(self):
        self.inactive()
        with self.repo._connect() as c:
            self.repo.upsert_auto_trigger_rule_daily_stat(c,rule_id=self.rid,user_id=self.uid,stat_date='2026-12-02',
                profit_delta=0,loss_delta=10,net_delta=-10,result_type='miss',updated_at=self.now.isoformat())
        manifest=self.preview_switch()['manifest'];self.apply_switch(manifest)
        old=self.repo.get_auto_trigger_daily_stat_for_date(rule_id=self.rid,user_id=self.uid,stat_date='2026-12-02')
        self.assertEqual((old['net_profit'],old['execution_contract_version'],old['stat_date_basis']),(-10,1,'settlement'))
        new=self.repo.get_auto_trigger_daily_stat_for_date(rule_id=self.rid,user_id=self.uid,stat_date='2026-12-03')
        self.assertEqual((new['net_profit'],new['execution_contract_version']),(0,2))
        explicit=self.repo.get_auto_trigger_rule_daily_stat(rule_id=self.rid,user_id=self.uid,stat_date='2026-12-02',contract_version=2)
        self.assertEqual(explicit['net_profit'],0)
        listed=list_auto_trigger_rules(self.repo,user_id=self.uid,stat_date='2026-12-02')['items'][0]
        self.assertEqual(listed['daily_stat']['net_profit'],-10)
        self.assertEqual(listed['execution_contract_switch']['effective_stat_date'],'2026-12-03')

    def test_route_owned_legacy_placed_event_is_unfinished_even_without_direct_rule_id(self):
        job=self.start()
        self.repo.report_job_result(str(job['id']),'offline-audit',1,'delivered','local-only',self.now.isoformat(),{},None)
        self.inactive()
        with self.repo._connect() as c:
            c.execute('UPDATE subscription_progression_events SET auto_trigger_rule_id=NULL,auto_trigger_rule_run_id=NULL WHERE id=?',
                (job['progression_event_id'],))
        preview=self.preview_switch()
        self.assertIn('unfinished_events',[item['code'] for item in preview['blockers']])
        response=self.request(dict(daily_risk_control=dict(self.rule['daily_risk_control'],**V2)))
        self.assertEqual(response['status'],409,response)

    def test_old_schema_preview_returns_upgrade_blocker_without_any_schema_write(self):
        self.inactive()
        with self.repo._connect() as c:
            c.execute('DROP TABLE auto_trigger_risk_groups')
            c.execute('DROP TABLE auto_trigger_risk_days')
            c.execute('DROP TABLE auto_trigger_execution_contract_switches')
        before=hashlib.sha256(Path(self.repo.db_path).read_bytes()).hexdigest()
        preview=self.preview_switch()
        self.assertFalse(preview['eligible'])
        self.assertIn('switch_schema_missing',[item['code'] for item in preview['blockers']])
        self.assertEqual(hashlib.sha256(Path(self.repo.db_path).read_bytes()).hexdigest(),before)

    def test_v2_route_explicit_metadata_matches_its_previously_inherited_contract(self):
        route=dict(self.rule['routes'][0],route_risk_mode='override',route_risk_control=dict(enabled=True,loss_limit=20))
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload=dict(daily_risk_control=dict(self.rule['daily_risk_control'],**V2),routes=[route]))['item']
        self.start()
        route=dict(self.rule['routes'][0],route_risk_control=dict(self.rule['routes'][0]['route_risk_control'],**V2))
        self.assertEqual(self.request({'routes':[route]})['status'],200)
        route['route_risk_control']['execution_contract_version']=1
        route['route_risk_control']['stat_date_basis']='trigger'
        route['route_risk_control'].pop('admission_date_basis')
        self.assertEqual(self.request({'routes':[route]})['status'],400)

    def test_legacy_missing_and_explicit_trigger_basis_are_same_contract(self):
        control=dict(self.rule['daily_risk_control']);control.pop('stat_date_basis',None)
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,payload={'daily_risk_control':control})['item']
        self.start()
        self.assertEqual(self.request({'daily_risk_control':dict(control,stat_date_basis='trigger')})['status'],200)

    def test_apply_rechecks_source_and_subscription_configuration(self):
        self.inactive();manifest=self.preview_switch()['manifest']
        with self.repo._connect() as c:
            c.execute('UPDATE user_subscriptions SET strategy_json=? WHERE id=?',
                (json.dumps({'staking_policy':{'mode':'fixed','fixed_amount':20}}),self.sid))
        with self.assertRaises(ValueError) as caught:self.apply_switch(manifest)
        self.assertEqual(getattr(caught.exception,'code',None),'stale_switch_manifest')
        self.assertNotIn('SECRET_SENTINEL',json.dumps(manifest))

    def test_apply_rolls_back_policy_when_audit_write_fails(self):
        self.inactive();manifest=self.preview_switch()['manifest']
        with self.repo._connect() as c:
            c.execute('''CREATE TRIGGER reject_switch_audit BEFORE INSERT ON auto_trigger_execution_contract_switches
                BEGIN SELECT RAISE(ABORT,'audit failure'); END''')
        with self.assertRaises(sqlite3.IntegrityError):self.apply_switch(manifest)
        self.assertEqual(self.repo.get_auto_trigger_rule(self.rid)['daily_risk_control'].get('execution_contract_version',1),1)
        with self.repo._connect() as c:c.execute('DROP TRIGGER reject_switch_audit')
        self.assertTrue(self.apply_switch(manifest)['applied'])

    def test_cli_preview_uses_only_readonly_database_and_apply_requires_manifest(self):
        self.inactive()
        script=Path(__file__).resolve().parents[1]/'scripts/maintenance/switch_execution_contract.py'
        self.assertTrue(script.is_file(),'Controlled CLI is missing')
        spec=importlib.util.spec_from_file_location('contract_switch_cli',script)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        output=self.root/'switch-preview.json';before=Path(self.repo.db_path).read_bytes()
        args=['preview','--db',self.repo.db_path,'--user-id',str(self.uid),'--rule-id',str(self.rid),
            '--effective-date','2026-12-03','--request-id','cli-switch','--output',str(output)]
        with patch.object(type(self.repo),'initialize_database',side_effect=AssertionError('CLI must not initialize')):
            with redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):self.assertEqual(module.main(args),0)
        self.assertEqual(Path(self.repo.db_path).read_bytes(),before)
        manifest=json.loads(output.read_text())['manifest']
        self.assertNotIn('SECRET_SENTINEL',output.read_text())
        applied=self.root/'switch-applied.json'
        args=['apply','--db',self.repo.db_path,'--user-id',str(self.uid),'--rule-id',str(self.rid),
            '--manifest',str(output),'--output',str(applied)]
        self.now=datetime(2026,12,2,16,1,tzinfo=timezone.utc)
        with redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):self.assertEqual(module.main(args),0)
        self.assertTrue(json.loads(applied.read_text())['applied'])
        self.assertEqual(json.loads(output.read_text())['manifest'],manifest)

    def test_same_day_old_money_blocks_switch(self):
        self.inactive();manifest=self.preview_switch()['manifest']
        with self.repo._connect() as c:
            self.repo.upsert_auto_trigger_rule_daily_stat(c,rule_id=self.rid,user_id=self.uid,stat_date='2026-12-03',
                profit_delta=0,loss_delta=1,net_delta=-1,result_type='miss',updated_at=self.now.isoformat())
        with self.assertRaises(ValueError) as caught:self.apply_switch(manifest)
        self.assertEqual(getattr(caught.exception,'code',None),'mixed_day_ledger')

    def test_apply_rechecks_money_that_arrived_after_preview(self):
        self.inactive();manifest=self.preview_switch()['manifest']
        update_auto_trigger_rule_status(self.repo,user_id=self.uid,rule_id=self.rid,status='active')
        job=self.start()
        self.repo.report_job_result(str(job['id']),'offline-audit',1,'delivered','local-only',self.now.isoformat(),{},None)
        self.inactive()
        with self.assertRaises(ValueError) as caught:self.apply_switch(manifest)
        self.assertEqual(getattr(caught.exception,'code',None),'unfinished_events')

    def test_successful_switch_does_not_allow_backdated_new_admission(self):
        self.inactive();manifest=self.preview_switch()['manifest'];self.apply_switch(manifest)
        signal=self.signal()
        with self.assertRaises(ValueError) as caught:
            self.repo.create_progression_event_record(subscription_id=self.sid,user_id=self.uid,signal_id=signal['id'],
                issue_no=signal['issue_no'],progression_step=1,stake_amount=10,base_stake=10,multiplier=2,max_steps=1,
                refund_action='hold',cap_action='reset',auto_trigger_rule_id=self.rid,auto_trigger_route_id=self.route_id,
                auto_trigger_stat_date='2026-12-02')
        self.assertEqual(getattr(caught.exception,'code',None),'execution_before_effective_date')

    def test_route_history_preserves_its_legacy_override_basis_after_cutover(self):
        control=dict(self.rule['daily_risk_control'],stat_date_basis='trigger')
        route=dict(self.rule['routes'][0],route_risk_mode='override',route_risk_control=dict(enabled=True,
            loss_limit=20,stat_date_basis='settlement'))
        self.rule=update_auto_trigger_rule(self.repo,user_id=self.uid,rule_id=self.rid,
            payload=dict(daily_risk_control=control,routes=[route]))['item']
        self.inactive()
        before=self.repo.get_auto_trigger_daily_stat_for_date(rule_id=self.rid,user_id=self.uid,
            route_id=self.route_id,stat_date='2026-12-02')
        self.assertEqual(before['stat_date_basis'],'settlement')
        manifest=self.preview_switch()['manifest'];self.apply_switch(manifest)
        old=self.repo.get_auto_trigger_daily_stat_for_date(rule_id=self.rid,user_id=self.uid,
            route_id=self.route_id,stat_date='2026-12-02')
        new=self.repo.get_auto_trigger_daily_stat_for_date(rule_id=self.rid,user_id=self.uid,
            route_id=self.route_id,stat_date='2026-12-03')
        self.assertEqual((old['execution_contract_version'],old['stat_date_basis']),(1,'settlement'))
        self.assertEqual((new['execution_contract_version'],new['stat_date_basis']),(2,'draw'))
        response=self.request({'daily_risk_control':control})
        self.assertEqual(response['status'],409,response)
