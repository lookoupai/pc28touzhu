"""Repeated observations must not grow immutable input archives.

Sources and ledgers are disposable SQLite files; real capture and long-term
collection alternate so this reproduces the production provenance mismatch.
"""
import hashlib
import unittest
from datetime import timedelta

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.services import rule_lab_archive as archive
from pc28touzhu.services.rule_lab_history import resolve_input_page
from pc28touzhu.services.rule_lab_history_policy import process_retained_sources, set_policy
from tests import test_rule_lab_archive as fixtures
from tests.test_rule_lab_source import stamp


class ArchiveDedupTests(unittest.TestCase):
    setUp = fixtures.ArchiveTests.setUp
    tearDown = fixtures.ArchiveTests.tearDown
    stream = fixtures.ArchiveTests.stream
    page = fixtures.ArchiveTests.page
    capture = fixtures.ArchiveTests.capture
    archive = fixtures.ArchiveTests.archive

    def counts(self):
        with self.store._connect() as c:
            return {table:c.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]
                    for table in ('lab_input_versions','lab_input_coverage','lab_archive_revisions')}

    def test_unchanged_capture_does_not_allocate_revision_but_updates_liveness(self):
        self.fixture.draw(1000,self.opened);self.fixture.prediction(1000,self.opened)
        stream=self.stream();first=self.capture(stream,self.page());before=self.counts()
        self.now=stamp(self.opened+timedelta(days=3))
        stream['revision']=first['revision']
        second=self.capture(stream,self.page())
        self.assertEqual(self.counts(),before)
        self.assertEqual(second['archive_revision'],first['archive_revision'])
        self.assertGreater(second['revision'],first['revision'])
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT last_success_at FROM lab_capture_streams').fetchone()[0],self.now)

    def test_empty_page_does_not_allocate_revision(self):
        stream=self.stream();before=self.counts()
        self.assertTrue(self.capture(stream,self.page())['committed'])
        self.assertEqual(self.counts(),before)

    def test_sixty_alternating_collectors_keep_all_archive_counts_constant(self):
        self.fixture.execute('CREATE TABLE pc28_prediction_daily_summary(predictor_id INTEGER,summary_date TEXT)')
        for n in range(201):
            opened=self.opened+timedelta(seconds=210*n)
            self.fixture.draw(1000+n,opened);self.fixture.prediction(1000+n,opened)
        cfg=normalize_batch_payload(dict(name='retained source',mode='backtest',predictor_id=1,
            metric='combo',start_date='2026-11-26',end_date='2026-11-26'),now=self.now)
        self.store.create_batch(1,cfg,'fixture',build_experiments('combo')[:1],now=self.now)
        set_policy(self.store,1,dict(request_id='dedup-enable-retention',
            expected_revision=self.store.storage_status()['policy']['revision'],
            retain_history=True,budget_mib=1024,confirm_release=False),now=self.now)
        for n in range(10):
            process_retained_sources(self.store,self.source,now=stamp(self.opened+timedelta(days=2,seconds=30*n)))
        before=self.counts()
        for n in range(60):
            self.now=stamp(self.opened+timedelta(days=2,seconds=300+30*n))
            with self.store._connect() as c:
                stream=dict(c.execute('SELECT * FROM lab_capture_streams WHERE predictor_id=1').fetchone())
            self.capture(stream,self.page(1180))
            process_retained_sources(self.store,self.source,now=self.now)
        self.assertEqual(self.counts(),before)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0],0)

    def test_cached_default_flags_and_reader_origin_do_not_create_versions(self):
        self.fixture.draw(1000,self.opened);self.fixture.prediction(1000,self.opened)
        page=self.page()
        with self.store._connect(write=True) as c:
            self.store._cache(c,page['draws'],page['predictions'])
            stream=archive.ensure_stream(c,1,1000,self.now)
        before=self.counts()
        for n in range(3):
            self.capture(stream,self.page())
            merged=resolve_input_page(self.store,self.source,1,first_issue=1000,last_issue=1000,now=self.now)
            with self.store._connect(write=True) as c:
                archive._save_page(c,stream,merged['draws'],merged['predictions'],merged['coverage'],self.now)
                stream=archive.ensure_stream(c,1,1000,self.now)
        self.assertEqual(self.counts(),before)
        with self.store._connect() as c:
            details=archive.coverage_rows(c,stream['id'],999,1000)[0]['details']
        self.assertEqual(details,{'origin':'legacy_cache','reason':'cached_input'})

    def test_real_coverage_changes_and_evidence_remain_versioned(self):
        stream=self.stream();revisions=[]
        entries=[
            dict(issue_no='1000',**{'class':'waiting'},details={'reason':'draw_not_available'}),
            dict(issue_no='1000',**{'class':'no_prediction'},details={'archived_through':'2026-09-01'}),
            dict(issue_no='1000',**{'class':'no_prediction'},details={'archived_through':'2026-10-01'}),
            dict(issue_no='1000',**{'class':'present'},details={}),
            dict(issue_no='1000',**{'class':'archive_gap'},details={'reason':'invalid_draw'}),
            dict(issue_no='1000',**{'class':'source_retracted'},details={'correction_id':'first'}),
            dict(issue_no='1000',**{'class':'source_retracted'},details={'correction_id':'second'}),
        ]
        for entry in entries:
            with self.store._connect(write=True) as c:
                revisions.append(archive._save_page(c,stream,[],[],[entry],self.now))
        self.assertEqual(len(set(revisions)),len(entries))
        with self.store._connect() as c:
            for entry,revision in zip(entries,revisions):
                row=archive.coverage_rows(c,stream['id'],999,1000,revision)[0]
                self.assertEqual((row['class'],row['details']),(entry['class'],entry['details']))

    def test_prediction_settlement_timing_and_conflict_changes_survive_dedup(self):
        self.fixture.draw(1000,self.opened)
        self.fixture.prediction(1000,self.opened,status='pending')
        stream=self.stream();page=self.page();versions=[]
        original=page['predictions'][0]
        settled=dict(original,status='settled',settled_at=stamp(self.opened+timedelta(seconds=15)))
        timed=dict(settled,external_fetched_at=stamp(self.opened-timedelta(seconds=60)))
        conflicted=dict(timed,conflict=1)
        values=[original,settled,timed,conflicted]
        for value in values:
            with self.store._connect(write=True) as c:
                versions.append(archive._save_page(c,stream,page['draws'],[value],page['coverage'],self.now))
        self.assertEqual(len(set(versions)),4)
        with self.store._connect() as c:
            for value,revision in zip(values,versions):
                self.assertEqual(archive.read_input(c,'pc28-upstream','prediction',1,1000,revision),value)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_input_rechecks').fetchone()[0],0)

    def test_existing_coverage_payloads_are_not_rewritten(self):
        stream=self.stream()
        with self.store._connect(write=True) as c:
            revision=archive._save_page(c,stream,[],[],[dict(issue_no='1000',**{'class':'present'},
                details={'origin':'verified_existing_and_current_inputs'})],self.now)
            before=tuple(c.execute('SELECT * FROM lab_input_coverage').fetchone())
        for details in ({},{'origin':'legacy_cache','reason':'cached_input'}):
            with self.store._connect(write=True) as c:
                actual=archive._save_page(c,stream,[],[],[dict(issue_no='1000',**{'class':'present'},details=details)],self.now)
                self.assertEqual(actual,revision)
                self.assertEqual([tuple(r) for r in c.execute('SELECT * FROM lab_input_coverage')],[before])

    def test_preupgrade_exact_hash_is_reused_without_rewriting_old_payload(self):
        self.fixture.draw(1000,self.opened);self.fixture.prediction(1000,self.opened)
        page=self.page();stream=self.stream()
        legacy=dict(page['predictions'][0],conflict=0,timing_conflict=0,external_fetched_at=None)
        with self.store._connect(write=True) as c:
            revision=archive._save_page(c,stream,page['draws'],[legacy],page['coverage'],self.now)
            exact={key:value for key,value in legacy.items() if key!='observed_at'}
            old_hash=hashlib.sha256(archive._dump(exact).encode()).hexdigest()
            c.execute("UPDATE lab_input_versions SET content_hash=? WHERE kind='prediction'",(old_hash,))
            before=[tuple(r) for r in c.execute('SELECT * FROM lab_input_versions ORDER BY id')]
        self.now=stamp(self.opened+timedelta(days=3))
        result=self.capture(stream,self.page())
        self.assertEqual(result['archive_revision'],revision)
        with self.store._connect() as c:
            self.assertEqual([tuple(r) for r in c.execute('SELECT * FROM lab_input_versions ORDER BY id')],before)


if __name__=='__main__':unittest.main()
