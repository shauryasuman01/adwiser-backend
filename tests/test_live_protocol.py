"""Offline protocol tests with real WebSocket routing and a fake session store/REST endpoint."""
import os
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone

for key, value in {'PG_HOST':'localhost','PG_DATABASE':'test','PG_USER':'test','PG_PASSWORD':'test',
                   'INFLUX_URL':'http://localhost:8182','INFLUX_DATABASE':'test','INFLUX_TOKEN':'test'}.items():
    os.environ.setdefault(key, value)

from fastapi import FastAPI, Depends, Request
from fastapi.testclient import TestClient
from starlette.testclient import WebSocketDenialResponse
from starlette.websockets import WebSocketDisconnect
from app.config import env
from app.middleware.auth import require_user, AuthError, auth_error_handler
from app.routes.live import router
from app.services.live_manager import LiveManager
from app.services.live_registry import canonical_path, interval_seconds
from app.services.session import hash_token, session_response

ORIGIN = 'http://localhost:5173'
URL = '/api/v1/adwiser/live'
A, B, C = 'a'*43, 'b'*43, 'c'*43

class Pool:
    def __init__(self):
        self.users = {hash_token(t): {'user_id':str(i),'role':role,'active':True,'name':str(i),'email':f'{i}@test',
                     'created_at':datetime.now(timezone.utc),'last_login_at':None} for i,t,role in [(1,A,'engineer'),(2,B,'engineer'),(3,C,'operator')]}
        self.permissions = {'engineer':['resolution.1s'], 'operator':[]}
    async def fetchrow(self, sql, token):
        return self.users.get(token)
    async def fetch(self, sql, role):
        return [{'permission':p} for p in self.permissions[role]]


def make_app():
    @asynccontextmanager
    async def lifespan(app):
        app.state.pg_pool = Pool()
        app.state.calls = 0
        app.state.live_manager = LiveManager(app, max_sockets=2)
        yield
        await app.state.live_manager.close()
    app = FastAPI(lifespan=lifespan)
    app.include_router(router)
    app.add_exception_handler(AuthError, auth_error_handler)
    @app.get('/api/v1/adwiser/overview')
    @app.get('/api/v1/adwiser/aps')
    async def screen(request: Request, user=Depends(require_user)):
        app.state.calls += 1
        session = await session_response(app.state.pg_pool, user)
        return {'meta':{'user':session['user'],'permissions':session['permissions'],'generatedAt':app.state.calls},'data':{'screen':request.url.path}}
    return app


def headers(token=A, origin=ORIGIN):
    return {'origin':origin,'cookie':f'adw_session={token}'}


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.old = env.WS_ALLOWED_ORIGINS
        env.WS_ALLOWED_ORIGINS = [ORIGIN]
    def tearDown(self):
        env.WS_ALLOWED_ORIGINS = self.old
    def test_paths(self):
        self.assertEqual(canonical_path('/overview?site=site-hq&range=15m'), '/overview?range=15m&site=site-hq')
        self.assertEqual(canonical_path('/clients/aa%3Abb?site=x'), '/clients/aa%3Abb?site=x')
        for raw in ['/admin','/overview/x','/alerts/a','/aps/..','/aps/a%2Fb','//evil/aps','/overview?site=a&site=b','/overview?bad=x','/overview?version=2']:
            self.assertIsNone(canonical_path(raw), raw)
        self.assertEqual(interval_seconds('/overview?range=live', ['resolution.1s']), 1)
        self.assertEqual(interval_seconds('/overview?range=live', []), 5)
        self.assertEqual(interval_seconds('/overview?range=15m', ['resolution.1s']), 5)
    def test_handshake_and_limit(self):
        with TestClient(make_app()) as client:
            for hdr,status in [({'origin':ORIGIN},401),(headers(origin='http://evil'),403)]:
                with self.assertRaises(WebSocketDenialResponse) as caught:
                    with client.websocket_connect(URL, headers=hdr): pass
                self.assertEqual(caught.exception.status_code,status)
            with client.websocket_connect(URL, headers=headers()) as first, client.websocket_connect(URL, headers=headers()) as second:
                self.assertEqual(first.receive_json()['type'],'ready'); second.receive_json()
                with self.assertRaises(WebSocketDenialResponse) as caught:
                    with client.websocket_connect(URL, headers=headers()): pass
                self.assertEqual(caught.exception.status_code,429)
    def test_sharing_switch_unsubscribe(self):
        app = make_app()
        with TestClient(app) as client:
            with client.websocket_connect(URL, headers=headers(A)) as a, client.websocket_connect(URL, headers=headers(B)) as b:
                a.receive_json(); b.receive_json()
                a.send_json({'type':'subscribe','path':'/overview?site=x&range=live'})
                msg=a.receive_json(); self.assertEqual(msg['type'],'update')
                b.send_json({'type':'subscribe','path':'/overview?range=live&site=x'})
                other=b.receive_json()
                self.assertEqual(msg,other)
                self.assertNotIn('user',msg['payload']['meta']); self.assertNotIn('permissions',msg['payload']['meta'])
                self.assertEqual(app.state.calls,1)
                a.send_json({'type':'subscribe','path':'/aps?range=live'})
                self.assertEqual(a.receive_json()['path'],'/aps?range=live')
                a.send_json({'type':'unsubscribe'}); a.send_json({'type':'subscribe','path':'/admin'})
                self.assertEqual(a.receive_json()['status'],400)
    def test_permissions_and_revocation(self):
        app=make_app()
        with TestClient(app) as client:
            with client.websocket_connect(URL,headers=headers(C)) as ws:
                ws.receive_json(); ws.send_json({'type':'subscribe','path':'/scheduler'})
                self.assertEqual(ws.receive_json()['status'],403)
                ws.send_json({'type':'subscribe','path':'/overview?range=live'})
                self.assertEqual(ws.receive_json()['intervalMs'],5000)
            with client.websocket_connect(URL,headers=headers(A)) as ws:
                ws.receive_json(); ws.send_json({'type':'subscribe','path':'/overview?range=live'})
                self.assertEqual(ws.receive_json()['intervalMs'],1000)
                app.state.pg_pool.permissions['engineer']=[]
                with self.assertRaises(WebSocketDisconnect) as caught: ws.receive_json()
                self.assertEqual(caught.exception.code,4401)

if __name__ == '__main__': unittest.main()
