"""One source study freezes all metrics and compares against matching segment baselines."""
import csv
import io
import json
import unittest

from pc28touzhu.domain.rule_lab import build_experiments
from pc28touzhu.services.rule_lab_store import RuleLabError
from tests import test_rule_lab_api as fixture


class ChaseStudyTests(unittest.TestCase):
    setUp=fixture.RuleLabApiTests.setUp
    request=fixture.RuleLabApiTests.request

    def call(self,path,payload=None,*,code=200,**kwargs):
        response=self.request(fixture.PREFIX+path,payload,**kwargs)
        self.assertEqual(response['status_code'],code,response.get('json',response))
        return response.get('json',response)

    def payload(self,**changes):
        return dict(predictor_id=7,metrics=['big_small','odd_even','combo','kill_group'],
            start_date='2026-10-01',end_date='2026-11-25',initial_capital=1000,
            base_total_amount=3,settlement_rule_id='pc28_high_regular',cooldown_issues=10,**changes)

    def prepared(self):
        raw=self.payload();preview=self.call('/chase-studies/preview',raw)
        return dict(raw,name='四玩法来源倍投',request_id='chase-all-metrics-create',preview_revision=preview['preview_revision'],enqueue=False),preview

    def test_four_metrics_freeze_same_total_stake_and_all_conditions(self):
        request,preview=self.prepared()
        self.assertEqual(preview['batch_count'],24)
        self.assertEqual(preview['new_experiments'],6*sum(len(build_experiments(metric,settlement_rule_ids=['pc28_high_regular'])) for metric in request['metrics']))
        self.assertFalse(preview['blockers']);self.assertEqual(len(preview['metrics']),4)
        for metric in preview['metrics']:
            self.assertEqual(metric['variants'][0]['sequence_loss_amount'],9)
            self.assertEqual(metric['variants'][1]['sequence_loss_amount'],12)
            self.assertEqual([v['sequence_loss_amount'] for v in metric['variants'][2:]],[21,45,39,63])
        result=self.call('/chase-studies',request,code=201);study=result['study']
        self.assertEqual(study['kind'],'staking');self.assertEqual(study['origin']['kind'],'source_chase')
        self.assertEqual(len(study['children']),24);self.assertEqual(study['history']['state'],'pending')
        self.assertFalse(study['comparable'])
        baseline_map=study['origin']['comparison_settings']['paired_baselines']
        for child in study['children']:
            data=self.call('/batches/'+str(child['batch_id']));b=data['batch'];metric=b['metric']
            expected=build_experiments(metric,settlement_rule_ids=['pc28_high_regular'])
            self.assertEqual({e['condition_key'] for e in data['experiments']},{e['condition_key'] for e in expected})
            self.assertEqual(b['stake_amount'],1 if metric=='kill_group' else 3)
            self.assertEqual(b['staking_policy']['initial_capital'],1000)
            self.assertFalse(b['risk_policy']['round']['enabled']);self.assertFalse(b['risk_policy']['day']['enabled'])
            self.assertEqual(b['risk_policy']['cooldown_issues'],10)
            self.assertEqual(b['risk_policy']['execution_contract_version'],2)
            self.assertEqual(b['staking_policy']['entry'],{'enabled':False})
            self.assertTrue(baseline_map[child['variant_key']].startswith(metric+':'))
        self.assertFalse(self.call('/chase-studies',request)['created'])
        self.call('/chase-studies',dict(request,name='changed'),code=409)
        self.call('/studies/'+str(study['id']),uid=self.other['id'],code=404)
        with self.store._connect() as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_series').fetchone()[0],0)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_history_jobs').fetchone()[0],1)

    def test_report_uses_same_metric_and_layer_baseline(self):
        request,_=self.prepared();study=self.call('/chase-studies',request,code=201)['study']
        mapping=study['origin']['comparison_settings']['paired_baselines']
        with self.store._connect(write=True) as c:
            for child in study['children']:
                metric,key=child['variant_key'].split(':');index=request['metrics'].index(metric)+1
                profit=(10 if key=='fixed3' else 100 if key=='fixed4' else 300)*index
                cursor={'evidence':dict(digest='same-input',count=10,warm_count=100,first_issue='1100',last_issue='1109')}
                c.execute("UPDATE lab_batches SET status='completed',cursor_json=? WHERE id=?",(json.dumps(cursor),child['batch_id']))
                for exp in c.execute('SELECT * FROM lab_experiments WHERE batch_id=?',(child['batch_id'],)).fetchall():
                    stats=json.loads(exp['stats_json']);stats.update(net_cents=profit*100,settled_count=1,hit_count=1,stake_cents=300)
                    funds=json.loads(exp['staking_runtime_json']);funds['balance_cents']+=profit*100
                    c.execute('UPDATE lab_experiments SET stats_json=?,staking_runtime_json=? WHERE id=?',(json.dumps(stats),json.dumps(funds),exp['id']))
            c.execute("UPDATE lab_studies SET status='completed' WHERE id=?",(study['id'],))
            c.execute("UPDATE lab_history_jobs SET state='ready',first_issue=1100,through_issue=1109 WHERE study_id=?",(study['id'],))
        data=self.call('/studies/'+str(study['id']));self.assertTrue(data['study']['comparable'],data['study'])
        rows={(r['variant_key'],r['condition_key']):r for r in data['rows']}
        for row in data['rows']:
            baseline=rows[(mapping[row['variant_key']],row['condition_key'])]
            self.assertEqual(row['baseline_experiment_id'],baseline['experiment_id'])
            self.assertEqual(row['delta_net_profit'],row['net_profit']-baseline['net_profit'])
            self.assertEqual(row['metric'],row['variant_key'].split(':')[0])
            self.assertEqual(row['baseline_variant_label'],baseline['variant_label'])
        exported=self.call('/studies/'+str(study['id'])+'/export.csv')
        csv_rows=list(csv.DictReader(io.StringIO(exported['body'].decode('utf-8-sig'))))
        self.assertEqual(len(csv_rows),len(rows))
        for row in csv_rows:
            self.assertIn('baseline_experiment_id',row)
            self.assertTrue(row['baseline_variant_label'])
            self.assertIn(row['metric'],request['metrics'])

    def test_stale_preview_and_invalid_amounts_create_no_partial_study(self):
        request,_=self.prepared()
        self.call('/chase-studies',dict(request,base_total_amount=6),code=409)
        for change in (dict(base_total_amount=1),dict(base_total_amount=3.3),dict(initial_capital=50),
                       dict(metrics=['big_small','big_small']),dict(metrics=[]),dict(cooldown_issues=True),
                       dict(end_date='2099-01-01'),dict(start_date='2026-11-26',end_date='2026-11-25'),
                       dict(settlement_rule_id='unknown'),dict(predictor_id=999),dict(unexpected=1)):
            with self.subTest(change=change):
                response=self.request(fixture.PREFIX+'/chase-studies/preview',{**self.payload(),**change})
                self.assertIn(response['status_code'],(400,404),response.get('json'))
        with self.store._connect() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0],0)

    def test_creation_is_atomic_and_queue_is_one_owner(self):
        request,_=self.prepared()
        with self.store._connect(write=True) as c:
            c.execute("CREATE TRIGGER fail_last_metric BEFORE INSERT ON lab_batches WHEN NEW.metric='kill_group' BEGIN SELECT RAISE(ABORT,'fixture fail after other metrics'); END")
        with self.assertRaises(RuleLabError) as failure:
            self.service.create_chase_study(1,request,now=fixture.NOW)
        self.assertEqual(failure.exception.code,'store_unavailable')
        with self.store._connect(write=True) as c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0],0)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_studies').fetchone()[0],0)
            c.execute('DROP TRIGGER fail_last_metric')
        request['enqueue']=True
        study=self.call('/chase-studies',request,code=201)['study']
        queue=self.call('/queue')['items']
        self.assertEqual([(v['owner_kind'],v['owner_id']) for v in queue],[('study',study['id'])])
        self.assertEqual(queue[0]['metrics'],request['metrics'])
        self.assertTrue(all(c['status']=='paused' for c in study['children']))

    def test_creation_requires_admin_and_valid_request_method(self):
        for uid,code in ((None,401),(self.regular['id'],403)):
            self.call('/chase-studies/preview',self.payload(),uid=uid,code=code)
        self.call('/chase-studies/preview',method='GET',code=405)
        self.call('/chase-studies/preview',self.payload(),query='unexpected=1',code=400)

    def test_single_condition_legacy_comparison_cannot_drop_chase_exit(self):
        request,_=self.prepared();study=self.call('/chase-studies',request,code=201)['study']
        bid=study['children'][0]['batch_id'];exp=self.call('/batches/'+str(bid))['experiments'][0]
        self.call('/staking-studies/preview',dict(source=dict(kind='experiment',batch_id=bid,experiment_id=exp['id']),
            start_date=request['start_date'],end_date=request['end_date'],initial_capital=1000,policy_version=2,
            candidates=[dict(label='other',strategy=dict(mode='martingale',multiplier=2,max_steps=3))]),code=400)


if __name__=='__main__':unittest.main()
