"""Continuous consensus inputs preserve the original replay and arrival timing."""
import hashlib
import json
import sqlite3
import unittest
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from pc28touzhu.services.rule_lab_consensus_feed import promote, sync
from pc28touzhu.services.rule_lab_store import RuleLabError
from pc28touzhu.rule_lab_worker import RuleLabWorker
from tests import test_rule_lab_imports as imported_fixture
from tests.test_rule_lab_source import stamp


class ConsensusContinuationTests(unittest.TestCase):
    setUp = imported_fixture.ImportedConsensusTests.setUp
    import_source = imported_fixture.ImportedConsensusTests.import_source
    service = imported_fixture.ImportedConsensusTests.service
    payload = imported_fixture.ImportedConsensusTests.payload

    def prepare(self, *, promote_now=True):
        self.now=stamp(datetime.now(timezone.utc))
        self.row = self.import_source()['source']
        self.lab_service=self.service()
        self.original = self.directory / self.row['file']
        self.original_hash = hashlib.sha256(self.original.read_bytes()).hexdigest()
        self.original_identity = self.source.history_identity(self.pid)
        if not promote_now:return
        self.promote()

    def promote(self):
        result = promote(self.source, self.platform, self.pid, now=self.now)
        self.frozen = result['frozen_through_issue']
        self.mirror = self.directory / result['file']
        for issue in range(self.frozen+1,self.frozen+10):
            self.fixture.draw(issue,self.opened+timedelta(seconds=210*(issue-1100)))
        with sqlite3.connect(self.mirror) as c:
            self.baseline_draws = c.execute('SELECT * FROM lottery_draws ORDER BY issue_no').fetchall()
            self.baseline_predictions = c.execute('SELECT * FROM predictions ORDER BY issue_no').fetchall()

    def add_signal(self, issue, *, late=False, direction='双', members=(7,8,15), signal_id=None):
        opened = self.opened + timedelta(seconds=210*(issue-1100))
        with sqlite3.connect(self.platform) as c:
            signal_id = signal_id or c.execute('SELECT COALESCE(MAX(id),0)+1 FROM normalized_signals').fetchone()[0]
            payload = dict(consensus_config='odd_even-2-'+'-'.join(map(str,members)),
                           predictor_ids=list(members),supporter_predictor_ids=list(members[:2]))
            c.execute("INSERT INTO normalized_signals VALUES(?,8,'pc28',?,'odd_even',?,?,?,?)",
                (signal_id,str(issue),direction,stamp(opened-timedelta(seconds=150)),
                 stamp(opened-timedelta(seconds=20 if late else 120)),json.dumps(payload)))

    def run_sync(self):
        result = sync(self.source,self.store,self.platform,now=self.now)
        self.assertEqual(result['failed'],0,result)
        return result

    def test_promotion_and_sync_preserve_baseline_identity_and_existing_inputs(self):
        self.prepare()
        self.assertFalse(self.source.get_predictor(self.pid)['history_only'])
        self.assertEqual(self.source.history_identity(self.pid),self.original_identity)
        self.add_signal(self.frozen+1)
        self.add_signal(self.frozen+2,late=True)
        self.add_signal(self.frozen+1,late=True,direction='单')
        self.run_sync()
        self.run_sync()
        page=self.source.capture_page(self.pid,after_issue=str(self.frozen),limit=3,observed_at=self.now)
        self.assertEqual([p['issue_no'] for p in page['predictions']],list(map(str,(self.frozen+1,self.frozen+2))))
        self.assertEqual(page['predictions'][0]['odd_even'],'双')
        self.assertEqual(page['source_identity'],self.original_identity)
        self.assertEqual(page['coverage'][-1]['details']['reason'],'no_recorded_platform_signal')
        self.assertEqual(hashlib.sha256(self.original.read_bytes()).hexdigest(),self.original_hash)
        with sqlite3.connect(self.mirror) as c:
            self.assertEqual(c.execute('SELECT * FROM lottery_draws WHERE issue_no<=? ORDER BY issue_no',(str(self.frozen),)).fetchall(),self.baseline_draws)
            self.assertEqual(c.execute('SELECT * FROM predictions WHERE issue_no<=? ORDER BY issue_no',(str(self.frozen),)).fetchall(),self.baseline_predictions)

    def test_configuration_change_stops_input_and_recovers_without_erasing_history(self):
        self.prepare();self.run_sync()
        with sqlite3.connect(self.platform) as c:
            config=json.loads(c.execute('SELECT config_json FROM signal_sources WHERE id=8').fetchone()[0])
            changed=json.loads(json.dumps(config));changed['fetch']['url']=changed['fetch']['url'].replace('7,8,15','7,8,9')
            c.execute('UPDATE signal_sources SET config_json=? WHERE id=8',(json.dumps(changed),))
        result=sync(self.source,self.store,self.platform,now=self.now)
        self.assertEqual(result['failed'],1,result)
        with self.assertRaises(RuleLabError):self.source.capture_page(self.pid,after_issue=str(self.frozen),observed_at=self.now)
        with sqlite3.connect(self.platform) as c:c.execute('UPDATE signal_sources SET config_json=? WHERE id=8',(json.dumps(config),))
        self.run_sync()
        self.assertFalse(self.source.get_predictor(self.pid)['history_only'])

    def test_wrong_configuration_signals_are_excluded_and_removed_payload_blocks_capture(self):
        self.prepare();self.add_signal(self.frozen+1,members=(7,8,9));self.run_sync()
        page=self.source.capture_page(self.pid,after_issue=str(self.frozen),limit=1,observed_at=self.now)
        self.assertEqual(page['predictions'],[])
        self.add_signal(self.frozen+2)
        with sqlite3.connect(self.platform) as c:c.execute("UPDATE normalized_signals SET normalized_payload='' WHERE issue_no=?",(str(self.frozen+2),))
        result=sync(self.source,self.store,self.platform,now=self.now)
        self.assertEqual(result['failed'],1,result)

    def test_existing_batch_continues_without_rebuilding_results_or_replacing_baseline(self):
        for issue in range(1410,1513):self.add_signal(issue)
        self.prepare(promote_now=False)
        service=self.lab_service
        batch=service.create_batch(1,self.payload(),now=self.now)['batch'];bid=batch['id']
        service.set_batch_state(1,bid,{'state':'running'},now=self.now)
        worker=RuleLabWorker(self.store,self.source,max_tick_seconds=.5)
        for _ in range(60):
            worker.tick(now=self.now)
            if self.store.get_batch(1,bid)['status']=='completed':break
        before=self.store.get_batch(1,bid)
        self.assertEqual(before['status'],'completed',before)
        experiments=deepcopy(self.store.list_experiments(1,bid))
        self.promote()
        for issue in range(self.frozen+10,1924):
            self.fixture.draw(issue,self.opened+timedelta(seconds=210*(issue-1100)))
        self.add_signal(self.frozen+1)
        self.add_signal(self.frozen+2,late=True)
        for _ in range(4):self.run_sync()
        preview=service.continuation_preview(1,'batch',bid,now=self.now)
        self.assertTrue(preview['eligible'],preview)
        service.set_continuation(1,'batch',bid,dict(request_id='continuous-consensus-enable',
            expected_revision=preview['expected_revision'],capture_enabled=True,compute_enabled=True,
            daily_at='00:10',timezone='Asia/Shanghai'),now=self.now)
        self.assertEqual(self.store.list_experiments(1,bid),experiments)
        baseline=service.list_segments(1,'batch',bid)['segments'][0]
        preview=service.continuation_preview(1,'batch',bid,now=self.now)
        service.request_append(1,'batch',bid,dict(request_id='continuous-consensus-catchup',
            expected_revision=preview['expected_revision'],end_date='2026-11-27'),now=self.now)
        for step in range(80):
            worker.tick(now=stamp(datetime.fromisoformat(self.now.replace('Z','+00:00'))+timedelta(seconds=3*step)))
            current=self.store.get_batch(1,bid)
            if current['continuation']['calculated_through_issue']=='1922' and not current['continuation']['active_segment_id']:break
        self.assertEqual(current['continuation']['calculated_through_date'],'2026-11-27',current['continuation'])
        self.assertTrue(current['continuation']['compute_enabled'])
        self.assertEqual(current['end_date'],before['end_date'])
        after=self.store.list_experiments(1,bid)
        self.assertEqual([e['id'] for e in after],[e['id'] for e in experiments])
        self.assertEqual(after[0]['settled_count']-experiments[0]['settled_count'],2,
            'Frozen lookahead and on-time signal settle; the late signal cannot be used')
        self.assertEqual(service.list_segments(1,'batch',bid)['segments'][-1],baseline)


if __name__=='__main__':unittest.main()
