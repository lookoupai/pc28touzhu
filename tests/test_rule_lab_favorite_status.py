"""Favorite state belongs to the precise experiment and current owner."""
import json
import sqlite3
import unittest

from tests import test_rule_lab_api as base
from tests import test_rule_lab_research_api as research
from tests.test_rule_lab_risk import policy


class FavoriteStatusTests(unittest.TestCase):
    setUp = base.RuleLabApiTests.setUp
    request = base.RuleLabApiTests.request
    call = research.ResearchApiTests.call
    batch = research.ResearchApiTests.batch
    favorite = research.ResearchApiTests.favorite

    def test_batch_and_detail_mark_exact_saved_version_and_clear_after_removal(self):
        batch, exp, _, favorite = self.favorite()
        path = '/batches/' + str(batch['id'])
        for query in ('', 'observation_months=2&observation_partial=true'):
            result = self.call(path, query=query)
            rows = result['experiments']
            self.assertEqual(next(r for r in rows if r['id'] == exp['id'])['favorite_id'], favorite['id'])
            self.assertTrue(all(r['favorite_id'] is None for r in rows if r['id'] != exp['id']))
        detail = self.call(path + '/experiments/' + str(exp['id']))
        self.assertEqual(detail['experiment']['favorite_id'], favorite['id'])
        self.call(path, uid=self.other['id'], code=404)
        self.call('/favorites/' + str(favorite['id']) + '/delete',
            dict(request_id='favorite-status-remove', expected_revision=favorite['revision']))
        self.assertTrue(all(r['favorite_id'] is None for r in self.call(path)['experiments']))

    def test_current_result_updates_without_changing_saved_result_or_definition(self):
        batch, exp, _, favorite = self.favorite()
        with sqlite3.connect(self.store.db_path) as c:
            raw = c.execute('SELECT stats_json FROM lab_experiments WHERE id=?', (exp['id'],)).fetchone()[0]
            stats = json.loads(raw)
            stats.update(net_cents=13996, stake_cents=91600, settled_count=916)
            c.execute('UPDATE lab_experiments SET stats_json=? WHERE id=?', (json.dumps(stats), exp['id']))
        current = self.call('/favorites')['items'][0]
        self.assertTrue(current['source']['available'])
        self.assertEqual(current['current_result']['net_cents'], 13996)
        self.assertEqual(current['current_result']['settled_count'], 916)
        self.assertEqual(current['saved_result'], favorite['saved_result'])
        self.assertEqual(current['snapshot'], favorite['snapshot'])

    def test_study_rows_mark_saved_child_only(self):
        batch = self.call('/batches', dict(name='study source',mode='backtest',predictor_id=7,
            metric='combo',start_date='2026-11-01',end_date='2026-11-26',risk_policy=policy()),201)['batch']
        study = self.store.create_study(1,batch['id'],'study','favorite-status-study',now='2026-11-27T04:00:00Z')['study']
        child = study['children'][0]['batch_id']
        exp = self.store.list_experiments(1,child)[0]
        favorite = self.call('/favorites',dict(request_id='favorite-status-child',batch_id=child,
            experiment_id=exp['id'],name='child',notes=''),201)['favorite']
        for query in ('', 'observation_months=2&observation_partial=true'):
            rows = self.call('/studies/'+str(study['id']),query=query)['rows']
            self.assertEqual(next(r for r in rows if r['id']==exp['id'])['favorite_id'],favorite['id'])
            self.assertTrue(all(r['favorite_id'] is None for r in rows if r['id']!=exp['id']))

    def test_badge_is_not_limited_to_first_fifty_favorites(self):
        batch = self.call('/batches',dict(name='many candidates',mode='backtest',predictor_id=7,
            metric='combo',start_date='2026-11-01',end_date='2026-11-26'),201)['batch']
        experiments = self.store.list_experiments(1,batch['id'])
        saved = []
        for index, exp in enumerate(experiments[:51]):
            saved.append(self.call('/favorites',dict(request_id='favorite-status-many-'+str(index),
                batch_id=batch['id'],experiment_id=exp['id'],name='candidate '+str(index),notes=''),201)['favorite'])
        first_page = self.call('/favorites',query='limit=50')
        self.assertNotIn(saved[0]['id'],[row['id'] for row in first_page['items']])
        rows = self.call('/batches/'+str(batch['id']))['experiments']
        self.assertEqual(rows[0]['favorite_id'],saved[0]['id'])


if __name__ == '__main__':
    unittest.main()
