"""Loopback-only, disposable strategy live fixture for Chromium."""
import json
import sys
import threading
from wsgiref.simple_server import make_server

from pc28touzhu.api.app import PlatformApiApplication
from pc28touzhu.auth import SESSION_COOKIE_NAME, build_session_cookie_value
from pc28touzhu.services.live_publisher import tick
from tests.rule_lab_ui_server import QuietHandler
from tests.test_strategy_live import LiveTests


def main():
    fixture = LiveTests()
    fixture.setUp()
    try:
        app = PlatformApiApplication(fixture.repo, 'offline', 'live-fixture')

        def serve(environ, start):
            if environ['REQUEST_METHOD'] == 'POST' and environ['PATH_INFO'] in ('/__draw', '/__tick'):
                if environ['PATH_INFO'] == '/__draw':
                    fixture.fx._deliver_and_settle(fixture.fx._dispatch(), triplet=[1, 3, 5])
                tick(fixture.repo)
                start('200 OK', [('Content-Type', 'application/json')])
                return [b'{}']
            return app(environ, start)

        with make_server('127.0.0.1', 0, serve, handler_class=QuietHandler) as server:
            print(json.dumps(dict(url=f'http://127.0.0.1:{server.server_port}', name=SESSION_COOKIE_NAME,
                                  cookie=build_session_cookie_value(fixture.uid, 'live-fixture'),
                                  plan=fixture.fx.subscription['id'])), flush=True)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            sys.stdin.read()
            server.shutdown()
    finally:
        fixture.doCleanups()


if __name__ == '__main__':
    main()
