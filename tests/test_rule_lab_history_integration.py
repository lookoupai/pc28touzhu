"""History preparation is a real prerequisite for new comparisons, not a UI flag."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore, RuleLabError
from tests.test_rule_lab_source import SourceFixture, UTC, stamp
from tests.test_rule_lab_risk import policy
from tests import test_rule_lab_api as api_fixtures
from tests import test_rule_lab_continuous_worker as continuous_fixtures
from pc28touzhu.services import rule_lab_archive as archive

NOW = '2026-12-01T12:00:00Z'


class HistoryIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.fixture = SourceFixture(self.root/'source.db')
        self.source = RuleLabSource(self.fixture.path)
        self.store = RuleLabStore(self.root/'lab'/'lab.db')
        self.service = RuleLabService(self.store, self.source)
        config = normalize_batch_payload(dict(name='source', mode='backtest', predictor_id=1,
            metric='big_small', start_date='2026-11-26', end_date='2026-11-26', risk_policy=policy()), now=NOW)
        self.experiments = build_experiments('big_small')[:2]
        self.batch = self.store.create_batch(1, config, 'source', self.experiments, now=NOW)
        self.payload = dict(source_batch_id=self.batch['id'],
            condition_keys=[self.experiments[0]['condition_key']],
            settlement_rule_ids=[self.experiments[0]['settlement_rule_id']],
            candidates=[dict(kind='preset', key='round_tp_half')])

    def create(self, *, enqueue=False, dates=None, token='history-integration-001'):
        body = {**self.payload, **(dates or {})}
        preview = self.service.preview_study(1, body)
        return self.service.create_study(1, dict(body, name='history comparison', request_id=token,
            preview_revision=preview['preview_revision'], enqueue=enqueue), now=NOW)['study']

    def complete_source_day(self):
        start = datetime(2026,11,25,16,tzinfo=UTC)
        for n in range(-100,413):
            opened = start + timedelta(seconds=n*210)
            self.fixture.draw(1100+n,opened)
            self.fixture.prediction(1100+n,opened)

    def run_until(self, predicate, limit=100):
        worker=RuleLabWorker(self.store,self.source)
        for _ in range(limit):
            # Capture cooldowns persist across ticks/restarts. Model elapsed
            # time instead of repeatedly demanding work at one frozen instant.
            self._worker_clock=getattr(self,'_worker_clock',datetime.fromisoformat(NOW.replace('Z','+00:00')))+timedelta(seconds=1)
            worker.tick(now=stamp(self._worker_clock))
            if predicate():return
        self.fail('history workflow failed to reach expected state')

    def test_default_range_uses_completed_segment_not_active_target(self):
        with sqlite3.connect(self.store.db_path) as c:
            c.execute("UPDATE lab_batches SET status='completed' WHERE id=?",(self.batch['id'],))
            c.execute("INSERT INTO lab_series(id,owner_kind,owner_id,user_id,predictor_id,stream_id,configuration_hash,created_at,updated_at) VALUES(1,'batch',?,1,1,1,'x',?,?)",(self.batch['id'],NOW,NOW))
            c.execute("INSERT INTO lab_segments(series_id,sequence,kind,requested_end_date,cutoff_issue,cutoff_at,archive_revision,manifest_hash,status,summary_json,created_at) VALUES(1,1,'append','2026-11-29',1500,?,1,'x','completed','{\"time_complete\":true}',?)",(NOW,NOW))
            c.execute("INSERT INTO lab_segments(series_id,sequence,kind,requested_end_date,cutoff_issue,cutoff_at,archive_revision,manifest_hash,status,created_at) VALUES(1,2,'append','2026-11-30',1600,?,1,'x','running',?)",(NOW,NOW))
        result=self.service.comparison_preview(1,self.batch['id'])
        self.assertIn('range',result,'comparison options must expose the actual completed range')
        self.assertEqual(result['range']['end_date'],'2026-11-29')
        self.assertEqual(result['range']['basis'],'completed')

    def test_explicit_long_range_is_saved_and_date_changes_invalidate_preview(self):
        dates=dict(start_date='2026-07-01',end_date='2026-11-30')
        preview=self.service.preview_study(1,dict(self.payload,**dates))
        self.assertEqual(preview['range']['start_date'],'2026-07-01')
        self.assertIn('input_preparation',preview)
        with self.assertRaises(RuleLabError) as caught:
            self.service.create_study(1,dict(self.payload,**dict(dates,end_date='2026-11-29'),
                name='changed',request_id='changed-range-001',preview_revision=preview['preview_revision'],enqueue=False),now=NOW)
        self.assertEqual(caught.exception.code,'stale_revision')
        study=self.create(dates=dates)
        self.assertEqual(study['history']['state'],'pending')
        for child in study['children']:
            row=self.store.get_batch(1,child['batch_id'])
            self.assertEqual((row['start_date'],row['end_date']),('2026-07-01','2026-11-30'))
        with sqlite3.connect(self.store.db_path) as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0],0)

    def test_pending_preparation_never_admits_child_or_blocks_other_batch(self):
        study=self.create(enqueue=True)
        self.store.set_batch_state(1,self.batch['id'],'running',now=NOW)
        self.store.advance_studies(now=NOW,cutoff=dict(issue_no='9999',at=NOW))
        current=self.store.get_study(1,study['id'])
        self.assertTrue(all(c['status']=='paused' for c in current['children']))
        self.assertEqual(self.store.get_batch(1,self.batch['id'])['status'],'running')
        queue=self.service.list_queue(1,now=NOW)['items']
        item=next(i for i in queue if i['owner_kind']=='study')
        self.assertEqual(item['history']['state'],'pending')
        self.assertIn('输入',item['waiting_reason'])

    def test_legacy_creation_entry_also_requires_history_preparation(self):
        study=self.store.create_study(1,self.batch['id'],'legacy entry','legacy-history-001',now=NOW)['study']
        self.assertIsNotNone(study.get('history'),'legacy creation must not bypass verification')
        self.assertEqual(study['history']['state'],'pending')

    def test_archived_prediction_gap_stops_before_any_simulation(self):
        self.complete_source_day()
        self.fixture.execute('CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT)')
        self.fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-26')")
        self.fixture.execute("DELETE FROM predictions WHERE issue_no BETWEEN '1100' AND '1105'")
        study=self.create(enqueue=True)
        self.run_until(lambda:self.store.get_study(1,study['id'])['status'] in ('completed','error','resource_paused'))
        current=self.store.get_study(1,study['id'])
        self.assertEqual(current['status'],'error')
        self.assertFalse(current['comparable'])
        self.assertIn(current['history']['state'],('error','resource_paused'))
        for child in current['children']:
            self.assertEqual(child['processed_issues'],0)
            self.assertTrue(all(e['settled_count']==0 for e in self.store.list_experiments(1,child['batch_id'])))

    def test_frozen_prepared_inputs_survive_source_deletion_and_finish(self):
        self.complete_source_day()
        study=self.create(enqueue=True)
        self.assertIn('history',study)
        self.run_until(lambda:self.store.get_study(1,study['id'])['history']['state']=='ready')
        # Every subsequent predictor authorization still works, but data is gone.
        self.fixture.execute('DELETE FROM predictions')
        self.fixture.execute('DELETE FROM lottery_draws')
        self.run_until(lambda:self.store.get_study(1,study['id'])['status'] in ('completed','error','resource_paused'))
        current=self.store.get_study(1,study['id'])
        self.assertEqual(current['status'],'completed',current)
        self.assertTrue(current['comparable'],current)
        self.assertTrue(all(row['settled_count']>0 for row in self.store.study_comparison(1,study['id'])['rows']))
        self.assertTrue(all(child['processed_issues']==412 for child in current['children']))


    def test_matching_partial_evidence_is_not_complete_comparison(self):
        self.complete_source_day();study=self.create(enqueue=True)
        self.run_until(lambda:self.store.get_study(1,study['id'])['history']['state']=='ready')
        with sqlite3.connect(self.store.db_path) as c:
            for child in study['children']:
                raw=c.execute('SELECT cursor_json FROM lab_batches WHERE id=?',(child['batch_id'],)).fetchone()[0]
                cursor=json.loads(raw)
                cursor['evidence']=dict(digest='same-partial',count=1,warm_count=100,first_issue='1101',last_issue='1101',conflict=False)
                c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",(json.dumps(cursor),child['batch_id']))
            c.execute("UPDATE lab_studies SET status='completed' WHERE id=?",(study['id'],))
        current=self.store.get_study(1,study['id'])
        self.assertFalse(current['comparable'],'equal evidence cannot replace complete requested coverage')

    def test_frozen_comparison_ignores_conflicting_shared_cache(self):
        self.complete_source_day()
        study=self.create(enqueue=True)
        self.run_until(lambda:self.store.get_study(1,study['id'])['history']['state']=='ready')
        # Another ordinary batch may have observed a later correction. Its hot
        # cache flags and timestamps must not alter the already frozen study.
        after='999'
        while True:
            page=self.source.draws_page(after_issue=after,before_issue='1512',limit=200,observed_at=NOW)
            if not page['items']:break
            predictions=self.source.get_predictions(1,[d['issue_no'] for d in page['items']],observed_at=NOW)['items']
            with self.store._connect(write=True) as c:self.store._cache(c,page['items'],predictions)
            after=page['items'][-1]['issue_no']
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_predictions SET conflict=1,combo='小双',timing_conflict=1 WHERE issue_key>=1100")
            c.execute("UPDATE lab_draws SET conflict=1 WHERE issue_key>=1100")
            c.execute("UPDATE lab_draws SET open_at='2026-11-29T00:00:00Z' WHERE issue_key=1511")
            before=c.execute('SELECT issue_key,conflict,open_at FROM lab_draws WHERE issue_key>=1100 ORDER BY issue_key').fetchall()
            before=[tuple(row) for row in before]
        self.run_until(lambda:self.store.get_study(1,study['id'])['status'] in ('completed','error','resource_paused'))
        current=self.store.get_study(1,study['id'])
        self.assertEqual(current['status'],'completed',current)
        self.assertTrue(current['comparable'],current)
        for child in current['children']:
            row=self.store.get_work_batch(child['batch_id'])
            self.assertTrue(row['cursor']['retention_v1']['processed_open_at'].startswith('2026-11-26'))
        with self.store._connect() as c:
            after=[tuple(row) for row in c.execute('SELECT issue_key,conflict,open_at FROM lab_draws WHERE issue_key>=1100 ORDER BY issue_key')]
        self.assertEqual(after,before)
        preview=self.store.continuation_preview(1,'study',study['id'],now=NOW)
        self.assertTrue(preview['eligible'],preview)

    def test_pause_retry_and_delete_preparation_preserve_control_intent(self):
        self.complete_source_day()
        self.fixture.execute('CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT)')
        self.fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-26')")
        self.fixture.execute("DELETE FROM predictions WHERE issue_no='1100'")
        study=self.create(enqueue=False)
        RuleLabWorker(self.store,self.source).tick(now=NOW)
        self.assertEqual(self.store.get_study(1,study['id'])['history']['state'],'pending')
        self.store.set_study_state(1,study['id'],'running',now=NOW)
        self.run_until(lambda:self.store.get_study(1,study['id'])['status']=='error')
        opened=datetime(2026,11,25,16,tzinfo=UTC)
        self.fixture.prediction(1100,opened)
        self.store.set_study_state(1,study['id'],'running',now=NOW)
        self.store.set_study_state(1,study['id'],'paused',now=NOW)
        before=self.store.get_study(1,study['id'])['history']
        RuleLabWorker(self.store,self.source).tick(now=NOW)
        self.assertEqual(self.store.get_study(1,study['id'])['history'],before)
        self.store.set_study_state(1,study['id'],'running',now=NOW)
        self.run_until(lambda:self.store.get_study(1,study['id'])['status']=='completed')
        current=self.store.delete_preview(1,'study',study['id'],now=NOW)
        self.store.request_delete(1,'study',study['id'],dict(request_id='delete-history-study',expected_revision=current['expected_revision'],confirm_name='history comparison'),now=NOW)
        for _ in range(20):self.store.management_maintenance(now=NOW,limit=500)
        with sqlite3.connect(self.store.db_path) as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_history_jobs').fetchone()[0],0)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_studies').fetchone()[0],0)

    def test_completed_frozen_comparison_can_continue_past_original_manifest(self):
        self.complete_source_day()
        study=self.create(enqueue=True)
        self.run_until(lambda:self.store.get_study(1,study['id'])['status']=='completed')
        preview=self.store.continuation_preview(1,'study',study['id'],now=NOW)
        self.assertTrue(preview['eligible'],preview)
        self.store.set_continuation(1,'study',study['id'],dict(request_id='history-adopt-001',expected_revision=preview['expected_revision'],capture_enabled=True,compute_enabled=False,daily_at='00:10',timezone='Asia/Shanghai'),now=NOW)
        start=datetime(2026,11,25,16,tzinfo=UTC)
        for n in range(413,825):
            opened=start+timedelta(seconds=n*210)
            self.fixture.draw(1100+n,opened);self.fixture.prediction(1100+n,opened)
        preview=self.store.continuation_preview(1,'study',study['id'],now=NOW)
        self.store.request_append(1,'study',study['id'],dict(request_id='history-append-001',expected_revision=preview['expected_revision'],end_date='2026-11-27'),now=NOW)
        self.run_until(lambda:self.store.continuation_preview(1,'study',study['id'],now=NOW)['continuation']['calculated_through_date']=='2026-11-27',limit=150)
        current=self.store.get_study(1,study['id'])
        self.assertFalse(current['continuation']['compute_enabled'])
        self.assertTrue(all(child['processed_issues']>412 for child in current['children']))


class HistoryApiTests(unittest.TestCase):
    setUp=api_fixtures.RuleLabApiTests.setUp
    request=api_fixtures.RuleLabApiTests.request

    def test_budget_recovery_can_register_many_long_named_sources_at_old_page_limit(self):
        with self.store._connect(write=True) as c:
            for index in range(100):
                c.execute("""INSERT INTO lab_batches(id,user_id,name,mode,predictor_id,predictor_name,metric,template_pack,
                    stake_cents,start_date,end_date,created_at,updated_at)
                    VALUES(?,1,'archive source','backtest',?,?,'combo','basic_v2',100,'2026-11-26','2026-11-26',?,?)""",
                    (index+1,index+1,'预测来源名称'*40,NOW,NOW))
        self.store.budget_bytes=1024
        before=self.service.storage(1)
        payload=dict(request_id='recover-many-sources',expected_revision=before['policy']['revision'],
            retain_history=True,budget_mib=1024,confirm_release=False)
        result=self.request(api_fixtures.PREFIX+'/storage/policy',payload)
        self.assertEqual(result['status_code'],200,result)
        self.assertEqual(result['json']['storage']['history']['source_count'],100)
        repeat=self.request(api_fixtures.PREFIX+'/storage/policy',payload)
        self.assertEqual(repeat['status_code'],200,repeat)
        self.assertFalse(repeat['json']['created'])

    def test_concurrent_budget_update_cannot_leave_writer_using_old_limit(self):
        from unittest.mock import patch
        from pc28touzhu.services.rule_lab_history_policy import public_policy,set_policy
        status=self.service.storage(1)
        initial=dict(request_id='budget-interleave-init',expected_revision=status['policy']['revision'],
            retain_history=False,budget_mib=1024,confirm_release=False)
        saved=set_policy(self.store,1,initial,now=NOW)
        other=RuleLabStore(self.store.db_path)
        update=dict(initial,request_id='budget-interleave-update',budget_mib=64,
            expected_revision=saved['storage']['policy']['revision'])
        original=self.store.refresh_budget;attempted=[]
        def interleave(connection=None):
            value=original(connection)
            if connection is not None and not attempted:
                attempted.append(True)
                try:set_policy(other,1,update,now=NOW)
                except RuleLabError as error:
                    self.assertEqual(error.code,'store_busy')
            return value
        with patch.object(self.store,'refresh_budget',side_effect=interleave):
            with self.store._connect(write=True) as c:
                current=public_policy(c,default_budget_bytes=self.store.budget_bytes)
                size=c.execute('PRAGMA page_size').fetchone()[0]
                allocated=c.execute('PRAGMA page_count').fetchone()[0]
                allowed=c.execute('PRAGMA max_page_count').fetchone()[0]
                limit=int(current['budget_mib']*1024*1024*.8)//size
                self.assertLessEqual(allowed,max(allocated,limit))
        if self.service.storage(1)['policy']['budget_mib']!=64:
            set_policy(other,1,update,now=NOW)
        with self.store._connect(write=True) as c:
            size=c.execute('PRAGMA page_size').fetchone()[0]
            self.assertLessEqual(c.execute('PRAGMA max_page_count').fetchone()[0]*size,64*1024*1024*.8)

    def test_storage_policy_admin_persistence_and_idempotency(self):
        path=api_fixtures.PREFIX+'/storage/policy'
        status=self.request(api_fixtures.PREFIX+'/storage')
        self.assertIn('policy',status['json'])
        self.assertFalse(status['json']['policy']['retain_history'])
        payload=dict(request_id='storage-policy-api-001',expected_revision=status['json']['policy']['revision'],
            retain_history=True,budget_mib=1024,confirm_release=False)
        for uid,code in [(None,401),(self.regular['id'],403)]:
            self.assertEqual(self.request(path,payload,uid=uid)['status_code'],code)
        saved=self.request(path,payload)
        self.assertIn(saved['status_code'],(200,201),saved)
        self.assertTrue(saved['json']['storage']['policy']['retain_history'])
        repeat=self.request(path,payload)
        self.assertFalse(repeat['json']['created'])
        self.assertEqual(self.request(path,dict(payload,request_id='storage-policy-api-002'))['status_code'],409)
        fresh=RuleLabStore(self.store.db_path)
        self.assertTrue(fresh.storage_status()['policy']['retain_history'])
        revision=saved['json']['storage']['policy']['revision']
        off=dict(payload,request_id='storage-policy-api-off',expected_revision=revision,retain_history=False)
        self.assertEqual(self.request(path,off)['status_code'],409)
        off['confirm_release']=True
        self.assertEqual(self.request(path,off)['status_code'],200)


class PreparedStudyGapIntegrationTests(unittest.TestCase):
    setUp=continuous_fixtures.ContinuousWorkerTests.setUp
    make_baseline=continuous_fixtures.ContinuousWorkerTests.make_baseline
    clock=continuous_fixtures.ContinuousWorkerTests.clock
    tick_until=continuous_fixtures.ContinuousWorkerTests.tick_until

    def test_prepared_study_repairs_a_later_shared_stream_without_changing_plan(self):
        store, batch_id = self.make_baseline('late-study', combo=True)
        study = store.create_study(1, batch_id, 'older group', 'late-study-create', now=self.clock())['study']
        store.set_study_state(1, study['id'], 'running', now=self.clock())
        self.tick_until(store, lambda: store.get_study(1, study['id'])['status'] == 'completed')
        for issue in range(1108, 1161):
            at = datetime(2026, 12, 1, 16, 7, tzinfo=timezone.utc) + timedelta(seconds=210 * (issue - 1108))
            self.fixture.draw(issue, at)
            self.fixture.prediction(issue, at)
        with store._connect(write=True) as c:
            stream = archive.ensure_stream(c, 1, 1140, self.clock())
        page = self.source.capture_page(1, after_issue='1140', observed_at=self.clock())
        store.commit_capture(stream['id'], stream['revision'], now=self.clock(),
            **{key: page[key] for key in ('draws', 'predictions', 'coverage', 'next_issue', 'highest_seen_issue', 'source_identity')})
        preview = store.continuation_preview(1, 'study', study['id'], now=self.clock())
        self.assertTrue(preview['eligible'], preview)
        store.set_continuation(1, 'study', study['id'], dict(
            request_id='late-study-configure', expected_revision=preview['expected_revision'],
            capture_enabled=True, compute_enabled=True, daily_at='00:10', timezone='Asia/Shanghai'), now=self.clock())
        # Study setup may have populated shared cache while running its base
        # histories. Reproduce retention of the now-missing, unconsumed span.
        with store._connect(write=True) as c:
            c.execute('DELETE FROM lab_input_coverage WHERE stream_id=? AND issue_key BETWEEN 1101 AND 1140', (stream['id'],))
            c.execute("DELETE FROM lab_input_versions WHERE kind='prediction' AND issue_key BETWEEN 1101 AND 1140")
            # Draw input is shared across predictors and may still be retained
            # by another source even though this stream has no coverage proof.
            page = self.source.capture_page(1, after_issue='1100', limit=7, observed_at=self.clock())
            archive._save_page(c, stream, page['draws'], [], [], self.clock())
        preview = store.continuation_preview(1, 'study', study['id'], now=self.clock())
        original_schedule = {key: preview['continuation'][key] for key in ('compute_enabled', 'capture_enabled', 'daily_at', 'next_run_at')}
        ids = {e['id'] for child in study['children'] for e in store.list_experiments(1, child['batch_id'])}
        store.request_append(1, 'study', study['id'], dict(
            request_id='late-study-append', expected_revision=preview['expected_revision'], end_date='2026-12-01'), now=self.clock())
        store.prepare_due_appends(now=self.clock())
        # The prepared study created the stream before the later capture.
        # Its verified consumed watermark is still1100, so it waits for input
        # repair before claiming coverage through the requested1106 cutoff.
        self.assertEqual(store.get_study(1, study['id'])['continuation']['state'], 'waiting_inputs')
        with store._connect() as c:
            self.assertEqual(c.execute('SELECT covered_through_issue FROM lab_capture_streams WHERE id=?',(stream['id'],)).fetchone()[0],1100)
        def finished():
            summary = store.get_study(1, study['id'])['continuation']
            return summary['calculated_through_issue'] == '1106' and not summary['active_segment_id']
        self.tick_until(store, finished)
        summary = store.get_study(1, study['id'])['continuation']
        self.assertEqual({key: summary[key] for key in original_schedule}, original_schedule)
        self.assertEqual({e['id'] for child in study['children'] for e in store.list_experiments(1, child['batch_id'])}, ids)
        evidence = []
        for child in study['children']:
            cursor = store.get_work_item(child['batch_id'])['batch']['cursor']
            self.assertEqual(cursor['last_issue_no'], '1106')
            evidence.append(cursor['evidence'])
        self.assertTrue(all(item == evidence[0] for item in evidence))
        self.assertEqual(store.get_batch(1, batch_id)['processed_issues'], 1)
