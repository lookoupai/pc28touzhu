"""浏览器仅连接本地临时API；测试控制入口运行真实离线执行流程。"""
import json
import sys
import threading
from wsgiref.simple_server import make_server

from pc28touzhu.auth import SESSION_COOKIE_NAME,build_session_cookie_value
from tests.test_execution_observation_api import ObservationApiTests
from tests.rule_lab_ui_server import QuietHandler
from tests.test_rule_lab_resources import FakeResources
from pc28touzhu.services import execution_observation as audit


def main():
    fixture=ObservationApiTests('test_default_off_and_create_keeps_business_paused_then_retry_is_idempotent')
    fixture.setUp();fixture.service.resources=FakeResources();ran=False
    try:
        def serve(environ,start):
            nonlocal ran
            path=environ.get('PATH_INFO')
            if path=='/__fixture/capture-gap' and environ.get('REQUEST_METHOD')=='POST':
                with fixture.store._connect(write=True) as conn:
                    sid=conn.execute('SELECT id FROM execution_observation_sessions').fetchone()[0]
                    audit.mark_incomplete(conn,sid,'capture_storage_error',now=fixture.now.isoformat())
                start('200 OK',[('Content-Type','application/json')]);return [b'{"gap":true}']
            if path=='/__fixture/run' and environ.get('REQUEST_METHOD')=='POST':
                if not ran:
                    fixture.activate_business()
                    for index in range(4):fixture.observe_period(index)
                    ran=True
                start('200 OK',[('Content-Type','application/json')]);return [b'{"ran":true}']
            if path=='/__fixture/state':
                with fixture.repo._connect() as conn:
                    data=dict(jobs=conn.execute('SELECT COUNT(*) FROM execution_jobs').fetchone()[0],
                              rules=[dict(r) for r in conn.execute('SELECT id,status FROM auto_trigger_rules')],
                              sessions=[dict(r) for r in conn.execute('SELECT id,state FROM execution_observation_sessions')])
                data['batch_status']=fixture.store.get_batch(fixture.uid,fixture.live['id'])['status']
                start('200 OK',[('Content-Type','application/json')]);return [json.dumps(data).encode()]
            return fixture.app(environ,start)
        with make_server('127.0.0.1',0,serve,handler_class=QuietHandler) as server:
            print(json.dumps(dict(url='http://127.0.0.1:'+str(server.server_port),cookie_name=SESSION_COOKIE_NAME,
                cookie=build_session_cookie_value(fixture.uid,'fixture-secret'),batch_id=fixture.live['id'],
                experiment_id=fixture.live_eid,rule_id=fixture.rid)),flush=True)
            threading.Thread(target=server.serve_forever,daemon=True).start()
            sys.stdin.read();server.shutdown()
    finally:fixture.doCleanups()


if __name__=='__main__':main()
