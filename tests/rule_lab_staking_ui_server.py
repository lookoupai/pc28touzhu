"""Disposable WSGI/SQLite funding UI fixture; no production or external calls."""
from __future__ import annotations
import json
import sys
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from wsgiref.simple_server import make_server
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from pc28touzhu.api.app import PlatformApiApplication
from pc28touzhu.auth import SESSION_COOKIE_NAME,build_session_cookie_value
from pc28touzhu.domain.rule_lab import build_experiments,normalize_batch_payload
from pc28touzhu.executor.db_repository import DatabaseRepository
from pc28touzhu.rule_lab_worker import RuleLabWorker
from pc28touzhu.services.rule_lab_service import RuleLabService
from pc28touzhu.services.rule_lab_source import RuleLabSource
from pc28touzhu.services.rule_lab_store import RuleLabStore
from tests.rule_lab_ui_server import QuietHandler
from tests.test_rule_lab_resources import FakeResources
from tests.test_rule_lab_risk import policy
from tests.test_rule_lab_source import SourceFixture

NOW='2026-11-28T04:00:00Z'
def main():
    with tempfile.TemporaryDirectory(prefix='pc28-staking-ui-') as folder:
        root=Path(folder);fixture=SourceFixture(root/'source.db')
        opened=datetime(2026,11,25,16,1,tzinfo=timezone.utc)
        # Comparison replay requires the full requested day and a visible draw
        # beyond its end, as well as the 100-period warmup boundary.
        for i in range(-100,413):
            at=opened+timedelta(seconds=210*i)
            fixture.draw(1100+i,at,(1,2,3) if i==0 else (3,6,8));fixture.prediction(1100+i,at)
        store=RuleLabStore(root/'lab'/'lab.db');source=RuleLabSource(fixture.path)
        service=RuleLabService(store,source,resources=FakeResources())
        risk=policy(cooldown_issues=0);risk['round'].update(profit_target=1000,loss_limit=1000,max_bets=100);risk['day']['enabled']=False
        common=dict(mode='backtest',predictor_id=1,metric='big_small',stake_amount=10,start_date='2026-11-26',end_date='2026-11-26',risk_policy=risk)
        old=store.create_batch(1,normalize_batch_payload(dict(common,name='均注候选'),now=NOW),'公开来源',build_experiments('big_small')[:2],now=NOW)
        funded=store.create_batch(1,normalize_batch_payload(dict(common,name='本金25的倍投',staking_policy=dict(mode='martingale',initial_capital=25)),now=NOW),'公开来源',build_experiments('big_small')[:1],now=NOW)
        store.set_batch_state(1,funded['id'],'running',now=NOW)
        for _ in range(10):RuleLabWorker(store,source).tick(now=NOW)
        eid=store.list_experiments(1,old['id'])[0]['id']
        favorite=service.save_favorite(1,dict(request_id='fixture-favorite',batch_id=old['id'],experiment_id=eid,name='已选条件',notes=''),now=NOW)['favorite']
        repo=DatabaseRepository(str(root/'main.db'));repo.initialize_database();admin=repo.create_user_record(username='funding-admin',role='admin')
        secret='temporary-funding-fixture';app=PlatformApiApplication(repo,'offline-only',secret,rule_lab_service=service)
        def routed(environ,start_response):
            if environ.get('PATH_INFO')=='/__fixture/tick' and environ.get('REQUEST_METHOD')=='POST':
                for _ in range(20):RuleLabWorker(store,source).tick(now=NOW)
                start_response('200 OK',[('Content-Type','application/json')]);return [b'{"ok":true}']
            return app(environ,start_response)
        with make_server('127.0.0.1',0,routed,handler_class=QuietHandler) as server:
            print(json.dumps(dict(url='http://127.0.0.1:'+str(server.server_port),cookie_name=SESSION_COOKIE_NAME,cookie=build_session_cookie_value(admin['id'],secret),batch_id=old['id'],funded_id=funded['id'],favorite_id=favorite['id'])),flush=True)
            threading.Thread(target=server.serve_forever,daemon=True).start();sys.stdin.read();server.shutdown()
if __name__=='__main__':main()
