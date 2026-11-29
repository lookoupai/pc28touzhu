"""在真实临时账本验证加法迁移、旧身份以及资金状态隔离。"""
from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from pc28touzhu.domain.rule_lab import build_experiments, normalize_batch_payload
from pc28touzhu.domain.rule_lab_continuation import checkpoint_readiness
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.rule_lab_series import _configuration
from pc28touzhu.services.rule_lab_management import _token
from pc28touzhu.services.rule_lab_favorites import definition
from tests.test_rule_lab_risk import NOW,policy
from tests import test_rule_lab_continuation as continuation_fixture


NEW_COLUMNS={'lab_batches':('staking_policy_json',),'lab_experiments':('staking_runtime_json',),
             'lab_decisions':('staking_context_json',),'lab_studies':('kind','origin_snapshot_json')}


class StakingMigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.store=RuleLabStore(Path(self.tmp.name)/'lab.db');self.store.initialize()
        self.config=normalize_batch_payload(dict(name='旧实验',mode='backtest',predictor_id=1,metric='big_small',
            stake_amount=10,start_date='2026-11-25',end_date='2026-11-26',risk_policy=policy()),now=NOW)
        self.definitions=build_experiments('big_small')[:2]
        self.batch=self.store.create_batch(1,self.config,'source',self.definitions,now=NOW)

    def rows(self,c):
        batch=c.execute('SELECT * FROM lab_batches WHERE id=?',(self.batch['id'],)).fetchone()
        exp=c.execute('SELECT * FROM lab_experiments WHERE batch_id=? ORDER BY id',(batch['id'],)).fetchone()
        return batch,exp

    def fingerprints(self,c):
        batch,exp=self.rows(c)
        return [_configuration(c,[batch]),definition(batch,exp),_token(c,'batch',batch)]

    def test_schema8_upgrade_keeps_every_old_value_and_identity_twice(self):
        with self.store._connect(write=True) as c:
            for table,names in NEW_COLUMNS.items():
                existing={r[1] for r in c.execute('PRAGMA table_info('+table+')')}
                for name in names:
                    if name in existing:c.execute('ALTER TABLE '+table+' DROP COLUMN '+name)
            c.execute('PRAGMA user_version=8')
            # 创建使用的持久水位应在旧初始化后稳定，再捕获原值。
        self.store.initialize()
        with self.store._connect(write=True) as c:
            for table,names in NEW_COLUMNS.items():
                existing={r[1] for r in c.execute('PRAGMA table_info('+table+')')}
                for name in names:
                    if name in existing:c.execute('ALTER TABLE '+table+' DROP COLUMN '+name)
            c.execute('PRAGMA user_version=8')
            columns={t:[r[1] for r in c.execute('PRAGMA table_info('+t+')')] for t, in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            before={t:[tuple(r) for r in c.execute('SELECT '+','.join('"'+n+'"' for n in cols)+' FROM '+t+' ORDER BY rowid')] for t,cols in columns.items()}
            hashes=self.fingerprints(c)
        for _ in range(2):
            self.store.initialize()
            with self.store._connect() as c:
                self.assertEqual(c.execute('PRAGMA user_version').fetchone()[0],10)
                for table,cols in columns.items():
                    self.assertEqual(before[table],[tuple(r) for r in c.execute('SELECT '+','.join('"'+n+'"' for n in cols)+' FROM '+table+' ORDER BY rowid')],table)
                self.assertEqual(hashes,self.fingerprints(c))
                for table,names in NEW_COLUMNS.items():self.assertTrue(set(names)<={r[1] for r in c.execute('PRAGMA table_info('+table+')')})
                self.assertEqual(self.rows(c)[0]['staking_policy_json'],'{}')
                self.assertEqual(self.rows(c)[1]['staking_runtime_json'],'{}')

    def test_new_batch_accounts_start_independently_and_reads_do_not_mutate_them(self):
        config={**self.config,'name':'有限资金','staking_policy':dict(version=1,mode='martingale',initial_capital=100,max_stake=1000,multiplier=2,max_steps=5,refund_action='hold',cap_action='stop_round')}
        batch=self.store.create_batch(1,config,'source',self.definitions,now=NOW)
        with self.store._connect() as c:
            saved=c.execute('SELECT staking_policy_json FROM lab_batches WHERE id=?',(batch['id'],)).fetchone()[0]
            runtimes=[json.loads(r[0]) for r in c.execute('SELECT staking_runtime_json FROM lab_experiments WHERE batch_id=? ORDER BY id',(batch['id'],))]
        self.assertEqual(json.loads(saved),config['staking_policy'])
        self.assertEqual(len(runtimes),2)
        self.assertEqual([(r['balance_cents'],r['reserved_cents'],r['step']) for r in runtimes],[(10000,0,1),(10000,0,1)])
        self.store.get_batch(1,batch['id']);self.store.list_experiments(1,batch['id'])
        with self.store._connect() as c:self.assertEqual(runtimes,[json.loads(r[0]) for r in c.execute('SELECT staking_runtime_json FROM lab_experiments WHERE batch_id=? ORDER BY id',(batch['id'],))])

    def test_nonempty_policy_changes_series_favorite_and_management_identity(self):
        with self.store._connect(write=True) as c:
            old=self.fingerprints(c)
            p=dict(version=1,mode='fixed',initial_capital=100,max_stake=1000)
            c.execute('UPDATE lab_batches SET staking_policy_json=? WHERE id=?',(json.dumps(p),self.batch['id']))
            new=self.fingerprints(c)
            self.assertTrue(all(a!=b for a,b in zip(old,new)))
            p['initial_capital']=101
            c.execute('UPDATE lab_batches SET staking_policy_json=? WHERE id=?',(json.dumps(p),self.batch['id']))
            self.assertTrue(all(a!=b for a,b in zip(new,self.fingerprints(c))))
            c.execute("UPDATE lab_batches SET staking_policy_json='{}' WHERE id=?",(self.batch['id'],))
            self.assertEqual(old,self.fingerprints(c))

    def test_checkpoint_readiness_preserves_empty_identity_but_tracks_funding(self):
        fixture=continuation_fixture.CheckpointReadinessTests();fixture.setUp()
        old=fixture.inspect()['configuration_hash']
        for row in fixture.batches:row['staking_policy']={}
        self.assertEqual(fixture.inspect()['configuration_hash'],old)
        fixture.batches[0]['staking_policy']=dict(version=1,mode='fixed',initial_capital=100,max_stake=1000)
        self.assertNotEqual(fixture.inspect()['configuration_hash'],old)

    def test_invalid_direct_funding_creation_is_atomic(self):
        with self.store._connect() as c:before=c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0]
        with self.assertRaises(ValueError):
            self.store.create_batch(1,{**self.config,'staking_policy':{'mode':'martingale','initial_capital':True}},'source',self.definitions,now=NOW)
        with self.store._connect() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM lab_batches').fetchone()[0],before)


if __name__=='__main__':unittest.main()
