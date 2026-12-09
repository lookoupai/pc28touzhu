"""Temporary real WSGI/source/lab/business fixture for experiment adoption UI."""
import json,os,sqlite3,sys,tempfile,threading
from pathlib import Path
from wsgiref.simple_server import make_server
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from pc28touzhu.api.app import PlatformApiApplication
from pc28touzhu.auth import SESSION_COOKIE_NAME,build_session_cookie_value
from pc28touzhu.domain.rule_lab import build_experiments_from_conditions,normalize_batch_payload
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_store import RuleLabStore
from pc28touzhu.services.rule_lab_source import RuleLabSource
from tests.test_rule_lab_source import SourceFixture
from tests.test_rule_lab_risk import policy
from tests.test_rule_lab_resources import FakeResources
from tests.rule_lab_ui_server import QuietHandler
NOW='2026-12-01T10:00:00Z'
def main():
 with tempfile.TemporaryDirectory(prefix='pc28-link-ui-') as tmp:
  root=Path(tmp);os.environ['RULE_LAB_DATA_DIR']=str(root/'lab');os.environ['RULE_LAB_SOURCE_DB']=str(root/'source.db');os.environ['RULE_LAB_EXPORT_BASE_URL']='http://127.0.0.1:35008'
  source=SourceFixture(root/'source.db');source.execute("INSERT INTO predictors VALUES(2,'未接入来源','pc28',1,1,'records','secret-not-for-ui')")
  store=RuleLabStore(root/'lab'/'rule_lab.db');repo=DatabaseRepository(str(root/'main.db'));repo.initialize_database();admin=repo.create_user_record(username='link-admin',role='admin');secret='temporary-link-fixture'
  source_row=repo.create_source_record(owner_user_id=admin['id'],source_type='ai_trading_simulator_export',name='jnd28一阶转移增强',status='active',config={'fetch':{'url':'http://127.0.0.1:35008/api/export/predictors/1/signals?view=latest','headers':{'Authorization':'secret-not-for-ui'}}})
  target=repo.create_delivery_target_record(user_id=admin['id'],executor_type='telegram_group',target_key='-1001',target_name='本地测试目标',status='active')
  strategy={'play_filter':{'mode':'selected','selected_keys':['combo:'+v for v in ('大单','大双','小单','小双')]},'staking_policy':{'mode':'win_streak_roll','structure':'B','base_amount':10,'target_streak':3,'roll_mode':'chain','stop_policy':{'on_target':'close_day','on_bust':'close_day','max_cycles_per_day':1}},'settlement_policy':{'rule_source':'subscription_fixed','settlement_rule_id':'pc28_netdisk_regular'},'risk_control':{'enabled':True,'profit_target':12,'loss_limit':8},'dispatch':{'delivery_target_ids':[target['id']]}}
  existing=repo.create_subscription_record(user_id=admin['id'],source_id=source_row['id'],name='jnd28 已有过三关',status='standby',strategy=strategy)
  service=RuleLabService(store,RuleLabSource(source.path),platform_repository=repo,resources=FakeResources());batches=[]
  for pid in (1,2):
   config=normalize_batch_payload(dict(name=('jnd28 组合实验' if pid==1 else '未接入来源组合实验'),mode='backtest',predictor_id=pid,metric='combo',stake_amount=1,start_date='2026-11-01',end_date='2026-11-30',risk_policy=dict(policy(cooldown_issues=10),execution_contract_version=2)),now=NOW)
   definitions=build_experiments_from_conditions('combo',[{'type':'always'},{'type':'miss_streak','operator':'gte','threshold':7},{'type':'hit_rate','operator':'lte','threshold':35,'window_size':20}],settlement_rule_ids=['pc28_netdisk_regular'])
   batch=store.create_batch(admin['id'],config,'jnd28一阶转移增强' if pid==1 else '未接入来源',definitions,now=NOW);batches.append(batch)
  exps=[store.list_experiments(admin['id'],b['id']) for b in batches]
  legacy_config=normalize_batch_payload(dict(name='旧版组合实验',mode='backtest',predictor_id=1,metric='combo',stake_amount=1,start_date='2026-11-01',end_date='2026-11-30',risk_policy=policy(cooldown_issues=10)),now=NOW)
  legacy=store.create_batch(admin['id'],legacy_config,'旧版来源',definitions,now=NOW)
  legacy_exp=store.list_experiments(admin['id'],legacy['id'])[0]
  chase_rows=[]
  for multiplier in (2,3):
   chase_config=normalize_batch_payload(dict(name=f'杀组分段倍投{multiplier}倍',mode='backtest',predictor_id=1,
       metric='kill_group',stake_amount=1,start_date='2026-11-01',end_date='2026-11-30',
       risk_policy=dict(version=1,mode='round',round=dict(enabled=False),day=dict(enabled=False),
                        cooldown_issues=10,execution_contract_version=2),
       staking_policy=dict(version=2,mode='martingale',multiplier=multiplier,max_steps=3,refund_action='hold',
                           cap_action='stop_round',chase=dict(max_losses=3),initial_capital=1000,max_stake=500)),now=NOW)
   chase_defs=build_experiments_from_conditions('kill_group',[dict(type='hit_rate',operator='gte',threshold=85,window_size=50)],
                                               settlement_rule_ids=['pc28_high_regular'])
   chase_batch=store.create_batch(admin['id'],chase_config,'jnd28一阶转移增强',chase_defs,now=NOW)
   chase_rows.append(dict(batch=chase_batch['id'],experiment=store.list_experiments(admin['id'],chase_batch['id'])[0]['id']))
  risk_template=service.save_template(admin['id'],dict(request_id='fixture-risk-template',kind='risk',name='旧版风控数值',description='',definition=dict(metrics=['combo'],policy=policy())),now=NOW)['template']
  favorite=service.save_favorite(admin['id'],dict(request_id='fixture-favorite',batch_id=batches[1]['id'],experiment_id=exps[1][2]['id'],name='候选 <img src=x>',notes='独立快照'),now=NOW)['favorite']
  app=PlatformApiApplication(repo,'offline',secret,rule_lab_service=service)
  def serve(env,start):
   if env.get('PATH_INFO')=='/__fixture/state':
    with sqlite3.connect(repo.db_path) as c:
     data={t:c.execute('SELECT COUNT(*) FROM '+t).fetchone()[0] for t in ('signal_sources','user_subscriptions','auto_trigger_rules','execution_jobs','auto_trigger_rule_runs')}
    data['existing']=repo.get_subscription(existing['id']);data['subscriptions']=repo.list_subscriptions(admin['id']);data['rules']=repo.list_auto_trigger_rules(user_id=admin['id'])
    start('200 OK',[('Content-Type','application/json')]);return [json.dumps(data).encode()]
   return app(env,start)
  with make_server('127.0.0.1',0,serve,handler_class=QuietHandler) as server:
   print(json.dumps(dict(url='http://127.0.0.1:'+str(server.server_port),cookie_name=SESSION_COOKIE_NAME,cookie=build_session_cookie_value(admin['id'],secret),batch_id=batches[0]['id'],other_batch_id=batches[1]['id'],experiment_id=exps[0][1]['id'],always_id=exps[0][0]['id'],rate_id=exps[0][2]['id'],favorite_id=favorite['id'],target_id=target['id'],subscription_id=existing['id'],legacy_batch_id=legacy['id'],legacy_experiment_id=legacy_exp['id'],risk_template_id=risk_template['id'],chase_rows=chase_rows)),flush=True)
   threading.Thread(target=server.serve_forever,daemon=True).start();sys.stdin.read();server.shutdown()
if __name__=='__main__':main()
