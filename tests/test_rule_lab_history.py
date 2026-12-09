"""History preparation proves a complete, frozen range before any comparison runs."""
from __future__ import annotations
import importlib
import importlib.util
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta
from pathlib import Path
from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.services.rule_lab_store import RuleLabStore, RuleLabError
from pc28touzhu.services.rule_lab_source import RuleLabSource
from tests.test_rule_lab_source import SourceFixture, UTC, SHANGHAI, stamp
from tests.test_rule_lab_risk import policy


class HistoryPreparationTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec('pc28touzhu.services.rule_lab_history'),
                             'Comparison history must have a durable complete-input preparation stage')
        self.history = importlib.import_module('pc28touzhu.services.rule_lab_history')
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = SourceFixture(self.root/'source.db')
        self.start = datetime(2026, 11, 25, 16, tzinfo=UTC)
        self.now = stamp(self.start+timedelta(days=2))
        self.first, self.last = 1100, 1511
        draws=[]; predictions=[]
        for index in range(-100, 413):
            issue=str(1100+index); opened=self.start+timedelta(seconds=210*index)
            draws.append(('pc28',issue,opened.astimezone(SHANGHAI).strftime('%Y-%m-%d %H:%M:%S'),17,
                          json.dumps({'number':'3+6+8'}),(opened+timedelta(seconds=10)).strftime('%Y-%m-%d %H:%M:%S')))
            predictions.append((1,'pc28',issue,'大','单','大单','settled',
                                (opened-timedelta(seconds=120)).strftime('%Y-%m-%d %H:%M:%S'),
                                (opened+timedelta(seconds=15)).strftime('%Y-%m-%d %H:%M:%S')))
        with sqlite3.connect(self.fixture.path) as c:
            c.executemany('INSERT INTO lottery_draws(lottery_type,issue_no,open_time,result_number,source_payload,created_at) VALUES(?,?,?,?,?,?)',draws)
            c.executemany('INSERT INTO predictions(predictor_id,lottery_type,issue_no,prediction_big_small,prediction_odd_even,prediction_combo,status,created_at,settled_at) VALUES(?,?,?,?,?,?,?,?,?)',predictions)
            c.execute('CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT)')
        self.source=RuleLabSource(self.fixture.path,timeout_seconds=2)
        self.store=RuleLabStore(self.root/'lab.db'); self.store.initialize()
        with self.store._connect(write=True) as c:self.history.init_schema(c)
        config=normalize_batch_payload(dict(name='original',mode='backtest',predictor_id=1,metric='combo',stake_amount=1,
            start_date='2026-11-26',end_date='2026-11-26',risk_policy=policy()),now=self.now)
        self.batch=self.store.create_batch(1,config,'fixture',build_experiments('combo')[:2],now=self.now)
        self.study=self.store.create_study(1,self.batch['id'],'compare','history-fixture-0001',now=self.now)['study']
        with self.store._connect(write=True) as c:
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            self.history.register_study(c,self.study['id'],1,row,self.history.default_range(c,row),now=self.now)

    def enqueue(self):
        self.store.set_study_state(1,self.study['id'],'running',now=self.now)

    def current(self):
        with self.store._connect() as c:return self.history.study_history(c,self.study['id'])

    def prepare(self, limit=200):
        self.enqueue()
        for _ in range(100):
            self.history.process_jobs(self.store,self.source,now=self.now,limit=limit)
            value=self.current()
            if value['state'] in ('ready','error','resource_paused'):return value
        self.fail('Preparation failed to finish within its bounded pages')

    def test_complete_range_is_frozen_and_only_ready_after_full_verification(self):
        result=self.prepare(limit=50)
        self.assertEqual(result['state'],'ready',result)
        self.assertEqual(result['total_periods'],512)
        self.assertEqual(result['verified_periods'],512)
        with self.store._connect() as c:
            batch=c.execute('SELECT b.* FROM lab_batches b JOIN lab_study_batches s ON s.batch_id=b.id WHERE s.study_id=? LIMIT 1',(self.study['id'],)).fetchone()
            context=self.history.work_context(c,batch)
        frozen=self.history.archive_source(self.store,context)
        original=frozen.get_predictions(1,['1100'],observed_at=self.now)['items'][0]
        self.fixture.execute("UPDATE predictions SET prediction_combo='小双' WHERE issue_no='1100'")
        self.assertEqual(frozen.get_predictions(1,['1100'],observed_at=self.now)['items'][0],original)
        self.assertTrue(all(x['status']=='paused' for x in self.store.get_study(1,self.study['id'])['children']))

    def test_archived_prediction_gap_blocks_before_any_simulated_results(self):
        self.fixture.execute("DELETE FROM predictions WHERE issue_no='1110'")
        self.fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-26')")
        result=self.prepare()
        self.assertEqual(result['state'],'error',result)
        self.assertIn('1110',result['error'])
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_daily').fetchone()[0],0)

    def test_transient_source_read_retries_same_page_without_stopping_queue(self):
        self.enqueue()
        self.history.process_jobs(self.store,self.source,now=self.now,limit=50)
        self.history.process_jobs(self.store,self.source,now=self.now,limit=50)
        before=self.current()
        with patch.object(self.source,'capture_page',side_effect=RuleLabError('source_unavailable','temporary timeout',503)):
            result=self.history.process_jobs(self.store,self.source,now=self.now,limit=50)
        after=self.current()
        self.assertEqual(result['code'],'source_unavailable')
        self.assertEqual(after['state'],before['state'])
        self.assertEqual(after['prepared_periods'],before['prepared_periods'])
        self.assertEqual(after['error'],'temporary timeout')
        with self.store._connect() as c:
            self.assertIn(c.execute("SELECT state FROM lab_queue_items WHERE owner_kind='study' AND owner_id=?",(self.study['id'],)).fetchone()[0],('queued','running'))
        for _ in range(40):
            self.history.process_jobs(self.store,self.source,now=self.now,limit=50)
            if self.current()['state']=='ready':break
        self.assertEqual(self.current()['state'],'ready')
        self.assertEqual(self.current()['error'],'')

    def test_source_access_revocation_remains_blocking(self):
        self.enqueue()
        with patch.object(self.source,'history_identity',side_effect=RuleLabError('source_unavailable','sharing revoked',403)):
            self.history.process_jobs(self.store,self.source,now=self.now)
        self.assertEqual(self.current()['state'],'error')
        self.assertEqual(self.current()['error'],'sharing revoked')

    def test_missing_warm_prediction_is_not_inferred_as_no_prediction(self):
        self.fixture.execute("DELETE FROM predictions WHERE issue_no='1000'")
        self.fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-25')")
        result=self.prepare()
        self.assertEqual(result['state'],'error',result)
        self.assertIn('1000',result['error'])

    def test_confirmed_absence_can_be_frozen(self):
        self.fixture.execute("DELETE FROM predictions WHERE issue_no='1110'")
        result=self.prepare(); self.assertEqual(result['state'],'ready',result)

    def test_draft_and_paused_queue_do_not_collect(self):
        self.history.process_jobs(self.store,self.source,now=self.now)
        self.assertEqual(self.current()['state'],'pending')
        self.enqueue(); self.history.process_jobs(self.store,self.source,now=self.now,limit=20)
        self.store.set_study_state(1,self.study['id'],'paused',now=self.now)
        before=self.current()
        self.history.process_jobs(self.store,self.source,now=self.now,limit=20)
        self.assertEqual(self.current(),before)
        result=self.prepare(); self.assertEqual(result['state'],'ready',result)

    def cache_inputs(self,first,last):
        draws=[self.source.get_draw_by_issue(str(issue),observed_at=self.now) for issue in range(first,last+1)]
        predictions=self.source.get_predictions(1,[str(x) for x in range(first,last+1)],observed_at=self.now)['items']
        with self.store._connect(write=True) as c:
            for d in draws:
                c.execute('INSERT OR REPLACE INTO lab_draws(issue_no,issue_key,source_id,open_at,source_created_at,observed_at,triplet_json,input_hash) VALUES(?,?,?,?,?,?,?,?)',
                    (d['issue_no'],int(d['issue_no']),d['source_id'],d['open_at'],d['source_created_at'],d['observed_at'],json.dumps(d['triplet']),d['input_hash']))
            for p in predictions:
                c.execute('INSERT OR REPLACE INTO lab_predictions(predictor_id,issue_no,issue_key,source_id,created_at,settled_at,observed_at,status,big_small,odd_even,combo,input_hash) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                    (1,p['issue_no'],int(p['issue_no']),p['source_id'],p['created_at'],p['settled_at'],p['observed_at'],p['status'],p['big_small'],p['odd_even'],p['combo'],p['input_hash']))

    def test_verified_existing_cache_can_recover_archived_warm_predictions(self):
        self.cache_inputs(1000,1099)
        self.fixture.execute("DELETE FROM predictions WHERE issue_no<'1100'")
        self.fixture.execute("INSERT INTO pc28_prediction_daily_summary VALUES(1,'2026-11-25')")
        result=self.prepare(); self.assertEqual(result['state'],'ready',result)

    def test_cache_cannot_override_present_conflicting_source(self):
        self.cache_inputs(1000,1000)
        self.fixture.execute("UPDATE predictions SET prediction_combo='小双' WHERE issue_no='1000'")
        result=self.prepare(); self.assertEqual(result['state'],'error',result)
        self.assertIn('冲突',result['error'])

    def test_cache_cannot_resurrect_retracted_input(self):
        from pc28touzhu.services.rule_lab_archive import ensure_stream,_new_revision,_put_deleted_input,_put_coverage
        self.cache_inputs(1000,1000)
        with self.store._connect(write=True) as c:
            stream=ensure_stream(c,1,0,self.now);revision=_new_revision(c,self.now)
            _put_deleted_input(c,'pc28-upstream','prediction',1,1000,revision,self.now,'audit','old')
            _put_coverage(c,stream['id'],dict(issue_no='1000',**{'class':'source_retracted'},details={}),revision,self.now)
        result=self.prepare(); self.assertEqual(result['state'],'error',result)

    def test_partial_start_date_cannot_be_shortened_to_first_remaining_draw(self):
        self.fixture.execute("DELETE FROM lottery_draws WHERE issue_no<'1120'")
        self.fixture.execute("DELETE FROM predictions WHERE issue_no<'1120'")
        result=self.prepare(); self.assertEqual(result['state'],'error',result)

    def test_end_date_requires_visible_following_boundary(self):
        self.fixture.execute("DELETE FROM lottery_draws WHERE issue_no='1512'")
        result=self.prepare(); self.assertEqual(result['state'],'error',result)

    def test_long_date_range_is_accepted_without_daily_schedule(self):
        with self.store._connect() as c:
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            result=self.history.resolve_range(c,row,dict(start_date='2025-10-01',end_date='2026-11-26'),now=self.now)
            self.assertEqual(result['start_date'],'2025-10-01')
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0],0)
            with self.assertRaises(RuleLabError):self.history.resolve_range(c,row,dict(start_date='2026-11-26'),now=self.now)

    def test_pending_and_paused_job_protects_selected_interval(self):
        with self.store._connect() as c:
            values=self.history.protected_ranges(c)
        self.assertTrue(any(v['predictor_id']==1 and v['start_date']=='2026-11-26' for v in values))
        self.enqueue();self.history.process_jobs(self.store,self.source,now=self.now,limit=20)
        self.store.set_study_state(1,self.study['id'],'paused',now=self.now)
        with self.store._connect() as c:values=self.history.protected_ranges(c)
        self.assertTrue(any(v['first_issue']==1000 and v['last_issue']>=1511 for v in values))

    def test_frozen_boundary_is_rechecked_after_concurrent_archive_revision(self):
        from pc28touzhu.services.rule_lab_archive import _save_page
        from pc28touzhu.services.rule_lab_source import _hash
        self.enqueue()
        for _ in range(20):
            self.history.process_jobs(self.store,self.source,now=self.now,limit=200)
            if self.current()['state']=='verifying':break
        with self.store._connect(write=True) as c:
            job=c.execute('SELECT * FROM lab_history_jobs WHERE study_id=?',(self.study['id'],)).fetchone()
            stream=c.execute('SELECT * FROM lab_capture_streams WHERE id=?',(job['stream_id'],)).fetchone()
            altered=self.source.get_draw_by_issue('1512',observed_at=self.now)
            altered['open_at']=stamp(self.start+timedelta(hours=23,minutes=59))
            altered['input_hash']=_hash([altered['issue_no'],altered['triplet'],altered['open_at'],altered['source_created_at']])
            revision=_save_page(c,stream,[altered],[],[],self.now)
            # Model a source amendment adopted while collecting, before freeze.
            c.execute('UPDATE lab_history_jobs SET archive_revision=? WHERE study_id=?',(revision,self.study['id']))
        result=self.prepare()
        self.assertEqual(result['state'],'error',result)
        self.assertIn('边界',result['error'])

    def test_source_identity_change_stops_preparation(self):
        self.enqueue();self.history.process_jobs(self.store,self.source,now=self.now)
        self.fixture.execute('ALTER TABLE predictors ADD COLUMN created_at TEXT')
        self.fixture.execute("UPDATE predictors SET created_at='2026-11-01 00:00:00'")
        result=self.prepare();self.assertEqual(result['state'],'error',result)
        self.assertIn('身份',result['error'])

    def test_default_range_ignores_unfinished_continuation_target(self):
        with self.store._connect(write=True) as c:
            c.execute("INSERT INTO lab_series(id,owner_kind,owner_id,user_id,predictor_id,stream_id,configuration_hash,created_at,updated_at) VALUES(1,'batch',?,1,1,1,'fixture',?,?)",(self.batch['id'],self.now,self.now))
            for sequence,end,state,complete in ((1,'2026-11-26','completed',True),(2,'2026-11-27','completed',True),(3,'2026-11-28','running',False)):
                c.execute('''INSERT INTO lab_segments(series_id,sequence,kind,requested_end_date,cutoff_issue,cutoff_at,archive_revision,manifest_hash,status,summary_json,created_at)
                    VALUES(1,?,'append',?,1511,?,1,'fixture',?,?,?)''',(sequence,end,self.now,state,json.dumps({'time_complete':complete}),self.now))
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            result=self.history.default_range(c,row)
        self.assertEqual(result['end_date'],'2026-11-27')
        self.assertEqual(result['basis'],'completed')

    def test_long_interval_prepares_in_pages_and_survives_store_restart(self):
        self.fixture.execute('DELETE FROM predictions');self.fixture.execute('DELETE FROM lottery_draws')
        beginning=datetime(2025,10,1,0,1,tzinfo=SHANGHAI).astimezone(UTC)
        for offset in range(-100,397):
            opened=beginning+timedelta(days=offset)
            self.fixture.draw(1100+offset,opened);self.fixture.prediction(1100+offset,opened)
        self.now='2026-11-03T00:00:00Z'
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_history_jobs SET start_date='2025-10-01',end_date='2026-10-31' WHERE study_id=?",(self.study['id'],))
        self.enqueue()
        self.history.process_jobs(self.store,self.source,now=self.now,limit=20)
        self.history.process_jobs(self.store,self.source,now=self.now,limit=20)
        before=self.current()['prepared_periods'];self.assertEqual(before,20)
        self.store=RuleLabStore(self.root/'lab.db');self.store.initialize()
        result=self.prepare(limit=100)
        self.assertEqual(result['state'],'ready',result)
        self.assertEqual(result['verified_periods'],496)
        with self.store._connect() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0],0)

    def test_budget_pause_retains_state_and_explicit_retry_resumes(self):
        self.enqueue()
        with patch.object(self.store,'_require_space',side_effect=RuleLabError('storage_limit','test budget',503)):
            self.history.process_jobs(self.store,self.source,now=self.now)
        self.assertEqual(self.current()['state'],'resource_paused')
        self.assertEqual(self.store.get_study(1,self.study['id'])['status'],'resource_paused')
        self.assertEqual(self.prepare()['state'],'ready')

    def test_current_invalid_source_record_cannot_be_replaced_by_old_valid_cache(self):
        self.cache_inputs(1110,1110)
        self.fixture.execute("UPDATE predictions SET prediction_combo='invalid' WHERE issue_no='1110'")
        result=self.prepare()
        self.assertEqual(result['state'],'error',result)
        self.assertIn('1110',result['error'])

    def test_current_invalid_draw_cannot_be_replaced_by_old_valid_cache(self):
        self.cache_inputs(1110,1110)
        self.fixture.execute("UPDATE lottery_draws SET result_number=1 WHERE issue_no='1110'")
        result=self.prepare()
        self.assertEqual(result['state'],'error',result)
        self.assertIn('1110',result['error'])

    def test_frozen_commit_rejects_forged_content_even_with_copied_hash(self):
        self.assertEqual(self.prepare()['state'],'ready')
        method=getattr(self.history,'validate_step_inputs',None)
        self.assertTrue(callable(method),'Frozen history must guard ledger commits, not only worker reads')
        with self.store._connect() as c:
            batch=c.execute('SELECT b.* FROM lab_batches b JOIN lab_study_batches s ON s.batch_id=b.id WHERE s.study_id=? LIMIT 1',(self.study['id'],)).fetchone()
            frozen=self.history.archive_source(self.store,self.history.work_context(c,batch))
        draw=frozen.get_draw_by_issue('1100',observed_at=self.now)
        prediction=frozen.get_predictions(1,['1100'],observed_at=self.now)['items'][0]
        with self.store._connect() as c:
            self.assertTrue(method(c,batch,[draw],[prediction],[],[]))
            for forged_draw,forged_prediction in ((dict(draw,triplet=[1,1,1]),prediction),
                (draw,dict(prediction,combo='小双')),(draw,dict(prediction,settled_at='2026-11-25T16:00:01Z'))):
                with self.subTest(forged_prediction=forged_prediction,forged_draw=forged_draw):
                    with self.assertRaises(RuleLabError):method(c,batch,[forged_draw],[forged_prediction],[],[])

    def test_frozen_commit_rejects_warmup_decisions_and_out_of_range_outcomes(self):
        self.assertEqual(self.prepare()['state'],'ready')
        method=getattr(self.history,'validate_step_inputs',None)
        self.assertTrue(callable(method))
        with self.store._connect() as c:
            batch=c.execute('SELECT b.* FROM lab_batches b JOIN lab_study_batches s ON s.batch_id=b.id WHERE s.study_id=? LIMIT 1',(self.study['id'],)).fetchone()
            with self.assertRaises(RuleLabError):method(c,batch,[],[],[dict(issue_no='1099',bet_value='大单')],[])
            with self.assertRaises(RuleLabError):method(c,batch,[],[],[],[dict(issue_no='1512')])

    def test_completed_current_day_defaults_to_last_crossed_full_day(self):
        cursor=dict(replay_complete=True,retention_v1=dict(first_open_at='2026-11-25T16:00:00Z',
            processed_open_at='2026-11-27T04:00:00Z',replay_cutoff_at='2026-11-27T04:00:00Z'))
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',end_date='2026-11-27',cursor_json=? WHERE id=?",(json.dumps(cursor),self.batch['id']))
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            result=self.history.resolve_range(c,row,{},now='2026-11-27T05:00:00Z')
        self.assertEqual(result['end_date'],'2026-11-26')
        self.assertEqual(result['completed_through_date'],'2026-11-26')

    def test_completed_partial_day_is_not_reclassified_after_midnight(self):
        cursor=dict(replay_complete=True,retention_v1=dict(first_open_at='2026-11-25T16:00:00Z',
            processed_open_at='2026-11-26T04:00:00Z',replay_cutoff_at='2026-11-26T04:00:00Z'))
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",(json.dumps(cursor),self.batch['id']))
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            result=self.history.default_range(c,row)
        self.assertEqual(result['basis'],'configured')
        self.assertIsNone(result['completed_through_date'])

    def test_completed_historical_day_with_later_cutoff_keeps_end_date(self):
        cursor=dict(replay_complete=True,retention_v1=dict(first_open_at='2026-11-25T16:00:00Z',
            processed_open_at='2026-11-26T15:59:00Z',replay_cutoff_at='2026-11-27T04:00:00Z'))
        with self.store._connect(write=True) as c:
            c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",(json.dumps(cursor),self.batch['id']))
            row=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
            result=self.history.default_range(c,row)
        self.assertEqual(result['basis'],'completed')
        self.assertEqual(result['completed_through_date'],'2026-11-26')


if __name__=='__main__':unittest.main()
