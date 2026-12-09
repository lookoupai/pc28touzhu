"""Consensus replays use disposable source, platform and lab databases only."""
import hashlib
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts.maintenance.import_rule_lab_consensus import freeze
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.domain.rule_lab import build_conditions
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore, RuleLabError
from pc28touzhu.services.rule_lab_service import RuleLabService
from tests.test_rule_lab_source import SourceFixture, stamp
from tests.test_rule_lab_risk import policy


class ImportedConsensusTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.fixture = SourceFixture(self.root/'upstream.db')
        self.platform = self.root/'platform.db'; self.directory = self.root/'lab'/'imports'
        self.pid = 1000008001
        self.opened = datetime(2026, 11, 25, 16, tzinfo=timezone.utc)
        self.now = '2026-11-28T00:00:00Z'
        for offset in range(-100, 413):
            self.fixture.draw(1100+offset, self.opened+timedelta(seconds=210*offset))
        with sqlite3.connect(self.platform) as c:
            c.executescript('''CREATE TABLE signal_sources(id INTEGER PRIMARY KEY,owner_user_id INTEGER,
                name TEXT,status TEXT,config_json TEXT);
                CREATE TABLE normalized_signals(id INTEGER PRIMARY KEY,source_id INTEGER,lottery_type TEXT,
                issue_no TEXT,bet_type TEXT,bet_value TEXT,published_at TEXT,created_at TEXT,normalized_payload TEXT);''')
            config = {'fetch': {'url': 'https://example.invalid/api/export/consensus/pc28/signals?predictor_ids=7,8,15&field=odd_even&min_agreement=2&window=30',
                                'headers': {'Authorization': 'never-copy-this'}}}
            c.execute("INSERT INTO signal_sources VALUES(8,1,'单双共识','active',?)", (json.dumps(config),))
            for index, (issue, direction, late, wrong) in enumerate([
                (1100,'单',False,False), (1101,'单',True,False), (1102,'单',False,True),
                (1103,'单',False,False), (1103,'双',True,False)]):
                opened = self.opened+timedelta(seconds=210*(issue-1100))
                payload = dict(consensus_config='odd_even-2-7-8-9' if wrong else 'odd_even-2-7-8-15',
                    predictor_ids=[7,8,9] if wrong else [7,8,15], supporter_predictor_ids=[7,8])
                c.execute("INSERT INTO normalized_signals VALUES(?,8,'pc28',?,'odd_even',?,?,?,?)",
                    (index+1,str(issue),direction,stamp(opened-timedelta(seconds=150)),
                     stamp(opened-timedelta(seconds=20 if late else 120)),json.dumps(payload)))

    def import_source(self):
        return freeze(self.platform,self.fixture.path,self.directory,source_id=8,predictor_id=self.pid,
            owner_id=1,start_date='2026-11-26',end_date='2026-11-26',apply=True)

    def service(self):
        self.source = RuleLabSource(self.fixture.path,imports_dir=self.directory)
        self.store = RuleLabStore(self.root/'lab'/'rule_lab.db')
        return RuleLabService(self.store,self.source)

    def payload(self):
        return dict(name='共识风控测试',mode='backtest',predictor_id=self.pid,metric='odd_even',stake_amount=1,
            start_date='2026-11-26',end_date='2026-11-26',risk_policy=policy(),current_execution_contract=True,
            condition_selection=dict(template_ref=dict(kind='builtin',key='basic_v2',metric='odd_even'),
                expected_revision=2,condition_keys=[build_conditions('odd_even')[0]['condition_key']]),settlement_rule_ids=['pc28_netdisk_regular'])

    def assert_continuation_blocked(self, service, kind, owner_id):
        def contents():
            with self.store._connect() as c:
                return {row[0]: c.execute('SELECT * FROM '+row[0]+' ORDER BY rowid').fetchall()
                        for row in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        before = contents()
        ledger = self.store.continuation_preview(1,kind,owner_id,now=self.now)
        preview = service.continuation_preview(1,kind,owner_id,now=self.now)
        self.assertFalse(preview['eligible'])
        self.assertEqual(preview['blockers'][:-1], ledger['blockers'])
        blocker = preview['blockers'][-1]
        self.assertEqual(blocker['code'], 'history_only_source')
        self.assertIn('2026-11-26', blocker['message'])
        self.assertIn('固定信号快照', blocker['message'])
        payload = dict(request_id='frozen-source-settings',expected_revision=preview['expected_revision'],
                       capture_enabled=True,compute_enabled=True,daily_at='00:10',timezone='Asia/Shanghai')
        with self.assertRaises(RuleLabError):
            service.set_continuation(1,kind,owner_id,payload,now=self.now)
        with self.assertRaises(RuleLabError):
            service.request_append(1,kind,owner_id,dict(request_id='frozen-source-append',
                expected_revision=preview['expected_revision'],end_date='2026-11-27'),now=self.now)
        self.assertEqual(contents(), before, 'Preview and rejected writes preserve results and schedules')

    def test_import_is_read_only_scoped_and_preserves_actual_arrival(self):
        before = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in (self.platform,self.fixture.path)}
        result = self.import_source(); snapshot = result['source']['source_snapshot']
        self.assertEqual((snapshot['recorded_signals'],snapshot['on_time_signals'],snapshot['late_signals']), (3,2,1))
        self.assertEqual(snapshot['skipped'],{'different_configuration':1,'later_duplicate':1})
        self.assertEqual(before,{p:hashlib.sha256(p.read_bytes()).hexdigest() for p in before})
        self.assertNotIn('never-copy-this',(self.directory/'manifest.json').read_text())
        self.assertNotIn(b'never-copy-this',(self.directory/result['source']['file']).read_bytes())
        service = self.service()
        self.assertIn(self.pid,[v['id'] for v in service.options(1)['predictors']])
        self.assertNotIn(self.pid,[v['id'] for v in service.options(2)['predictors']])
        with self.assertRaises(RuleLabError): service.create_batch(2,self.payload(),now=self.now)
        with self.assertRaises(RuleLabError): service.research_data_quality(2,{'predictor_id':self.pid},now=self.now)
        predictions = self.source.get_predictions(self.pid,['1100','1101','1102','1103'],observed_at=self.now)['items']
        self.assertEqual([p['issue_no'] for p in predictions],['1100','1101','1103'])
        self.assertEqual(predictions[-1]['odd_even'],'单')
        self.assertEqual(predictions[1]['created_at'],stamp(self.opened+timedelta(seconds=190)))
        page = self.source.capture_page(self.pid,after_issue='1101',limit=1,observed_at=self.now)
        self.assertEqual(page['coverage'][0]['details']['reason'],'no_recorded_platform_signal')

    def test_worker_replays_frozen_inputs_excludes_late_and_does_not_need_upstream(self):
        self.import_source(); service = self.service()
        batch = service.create_batch(1,self.payload(),now=self.now)['batch']
        service.set_batch_state(1,batch['id'],{'state':'running'},now=self.now)
        self.fixture.path.unlink()
        worker = RuleLabWorker(self.store,self.source,max_tick_seconds=.5)
        for _ in range(40):
            worker.tick(now=self.now)
            if self.store.get_batch(1,batch['id'])['status']=='completed': break
        actual = self.store.get_batch(1,batch['id'])
        self.assertEqual(actual['status'],'completed',actual.get('error'))
        result = self.store.list_experiments(1,batch['id'])[0]
        self.assertEqual(result['settled_count'],2)
        self.assertEqual(result['net_profit'],2)
        self.assert_continuation_blocked(service,'batch',batch['id'])

    def test_finite_range_live_and_overwrite_are_rejected(self):
        self.import_source(); service = self.service()
        with self.assertRaises(ValueError): self.import_source()
        for changes in [dict(mode='live',start_date=None,end_date=None),dict(end_date='2026-11-27'),dict(metric='combo')]:
            with self.assertRaises(RuleLabError):service.create_batch(1,dict(self.payload(),**changes),now=self.now)
        with self.assertRaises(RuleLabError):service._require_continuation_source(self.pid)

    def test_changed_or_missing_snapshot_never_falls_back_to_live_predictions(self):
        row = self.import_source()['source']; self.service()
        self.source.get_predictor(self.pid)
        path=self.directory/row['file'];path.chmod(0o640)
        with path.open('ab') as handle:handle.write(b'changed')
        with self.assertRaises(RuleLabError):self.source.get_predictions(self.pid,['1100'],observed_at=self.now)
        path.unlink()
        with self.assertRaises(RuleLabError):self.source.get_predictor(self.pid)

    def test_comparison_prepares_same_snapshot_and_cannot_extend_range(self):
        self.import_source(); service = self.service()
        batch = service.create_batch(1,self.payload(),now=self.now)['batch']
        request = dict(source_batch_id=batch['id'],
            condition_keys=[build_conditions('odd_even')[0]['condition_key']],
            settlement_rule_ids=['pc28_netdisk_regular'],
            candidates=[dict(kind='preset',key='round_tp_half')],
            start_date='2026-11-26',end_date='2026-11-26')
        with self.assertRaises(RuleLabError):service.preview_study(1,dict(request,end_date='2026-11-27'))
        preview=service.preview_study(1,request)
        result=service.create_study(1,dict(request,name='共识比较',request_id='imported-study-test',
            preview_revision=preview['preview_revision'],enqueue=True),now=self.now)
        self.fixture.path.unlink()
        worker=RuleLabWorker(self.store,self.source,max_tick_seconds=.5)
        for _ in range(100):
            worker.tick(now=self.now)
            with self.store._connect() as c:
                state=c.execute('SELECT status,error FROM lab_studies WHERE id=?',(result['study']['id'],)).fetchone()
            if state['status'] in ('completed','error'):break
        self.assertEqual(state['status'],'completed',state['error'])
        self.assert_continuation_blocked(service,'study',result['study']['id'])


if __name__=='__main__':unittest.main()
