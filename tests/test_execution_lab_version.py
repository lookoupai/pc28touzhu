"""Creation opts in explicitly; replay and low-level normalization preserve v1."""
from datetime import timedelta
from pc28touzhu.domain.rule_lab import build_experiments
from pc28touzhu.domain.rule_lab import normalize_batch_payload
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_store import RuleLabError
from tests.test_execution_lab_calendar import ExecutionLabFixture
from tests.test_rule_lab_source import stamp


class ExecutionLabVersionTests(ExecutionLabFixture):
    def test_new_creation_explicit_current_contract_is_frozen(self):
        service=RuleLabService(self.store,self.source)
        payload=dict(name='new',mode='backtest',predictor_id=1,metric='big_small',
            start_date='2026-12-02',end_date='2026-12-03',current_execution_contract=True)
        try:batch=service.create_batch(1,payload,now=self.now)['batch']
        except RuleLabError as exc:self.fail('Valid current-contract creation was rejected: '+str(exc))
        saved=self.store.get_batch(1,batch['id'])
        self.assertEqual(saved['risk_policy']['execution_contract_version'],2)
        self.assertEqual(saved['risk_policy']['stat_date_basis'],'draw')
        self.assertEqual(saved['risk_policy']['admission_date_basis'],'decision')

    def test_low_level_missing_contract_remains_legacy_shape(self):
        config=normalize_batch_payload(dict(name='old',mode='live',predictor_id=1,metric='big_small'),now=self.now)
        self.assertEqual(config['risk_policy'],dict(version=1,mode='legacy'))

    def test_amount_replay_keeps_each_original_execution_contract(self):
        self.fixture.execute('DELETE FROM lottery_draws')
        self.fixture.execute('DELETE FROM predictions')
        boundary=self.opened.replace(hour=16,minute=0)+timedelta(days=0)
        for offset in range(-100,3):
            opened=boundary+timedelta(seconds=210*offset)
            self.fixture.draw(1100+offset,opened);self.fixture.prediction(1100+offset,opened)
        service=RuleLabService(self.store,self.source)
        for version in (1,2):
            risk=dict(version=1,mode='legacy')
            if version==2:risk['execution_contract_version']=2
            config=normalize_batch_payload(dict(name='replay',mode='backtest',predictor_id=1,
                metric='big_small',start_date='2026-12-03',end_date='2026-12-03',risk_policy=risk),now=self.now)
            batch=self.store.create_batch(1,config,'source',build_experiments('big_small')[:1],now=self.now)
            eid=self.store.list_experiments(1,batch['id'])[0]['id']
            replay=service.replay_experiment(1,batch['id'],eid,dict(stake_amount=2,risk_amount_mode='keep'),now=self.now)['batch']
            self.assertEqual(replay['risk_policy'],batch['risk_policy'])
