"""Local automatic access must not bypass remote authentication or viewer roles."""
import importlib
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException
from starlette.requests import Request
from starlette.websockets import WebSocket


class LocalAccessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        with patch.dict('os.environ',{'ROUTER_DATABASE_URL':'sqlite:///'+str(Path(cls.tmp.name)/'auth.db')}):
            cls.api=importlib.import_module('router.api')

    @classmethod
    def tearDownClass(cls):
        cls.api.engine.db.dispose()
        cls.tmp.cleanup()

    def setUp(self):
        self.env=patch.dict('os.environ',{'ROUTER_LOCAL_AUTO_CONNECT':'1','ROUTER_OPERATOR_TOKEN':'operator-fixture','ROUTER_VIEWER_TOKEN':'viewer-fixture'})
        self.env.start()
        self.api.local_sessions['session-fixture']=time.time()+60

    def tearDown(self):
        self.env.stop()
        self.api.local_sessions.clear()

    def request(self,ip='127.0.0.1',host='127.0.0.1:8091',headers=None,ws=False):
        pairs={'host':host,'cookie':'router_local_session=session-fixture',**(headers or {})}
        scope={'type':'websocket' if ws else 'http','method':'GET','path':'/ws' if ws else '/api/state',
               'query_string':b'','scheme':'ws' if ws else 'http','server':('127.0.0.1',8091),
               'client':(ip,40000),'headers':[(k.encode(),v.encode()) for k,v in pairs.items()]}
        return WebSocket(scope,None,None) if ws else Request(scope)

    def test_valid_local_session_works_for_http_and_websocket(self):
        for ws in (False,True):
            request=self.request(headers={'origin':'http://127.0.0.1:8091'},ws=ws)
            self.assertEqual(self.api.role(request.headers,request),'operator')

    def test_remote_proxy_rebinding_and_cross_origin_refused(self):
        cases=[self.request(ip='192.0.2.1'),self.request(host='untrusted.example:8091'),
               self.request(headers={'x-forwarded-for':'192.0.2.1'}),
               self.request(headers={'origin':'https://untrusted.example'}),
               self.request(headers={'sec-fetch-site':'cross-site'})]
        for request in cases:
            with self.assertRaises(HTTPException):self.api.role(request.headers,request)

    def test_expired_or_missing_local_session_refused(self):
        self.api.local_sessions['session-fixture']=time.time()-1
        request=self.request()
        with self.assertRaises(HTTPException):self.api.role(request.headers,request)

    def test_viewer_token_not_elevated_by_local_cookie(self):
        request=self.request(headers={'authorization':'Bearer viewer-fixture'})
        self.assertEqual(self.api.viewer(request),'viewer')
        with self.assertRaises(HTTPException):self.api.operator(request)

    def test_remote_bearer_still_works(self):
        request=self.request(ip='192.0.2.1',host='remote.example',headers={'authorization':'Bearer operator-fixture'})
        self.assertEqual(self.api.viewer(request),'operator')

    def test_automatic_access_can_be_disabled(self):
        with patch.dict('os.environ',{'ROUTER_LOCAL_AUTO_CONNECT':'0'}):
            request=self.request()
            with self.assertRaises(HTTPException):self.api.role(request.headers,request)

    def test_feeder_requires_dedicated_token_and_direct_same_origin_loopback(self):
        with patch.dict('os.environ',{'ROUTER_FEEDER_TOKEN':'feeder-fixture'}):
            for request in (self.request(),self.request(ip='192.0.2.1',headers={'authorization':'Bearer feeder-fixture'}),
                            self.request(headers={'authorization':'Bearer operator-fixture'}),
                            self.request(headers={'authorization':'Bearer feeder-fixture','origin':'https://untrusted.example'})):
                with self.assertRaises(HTTPException) as caught:self.api.feeder_ticks(request)
                self.assertEqual(caught.exception.status_code,401)

    def test_feeder_refuses_export_when_manager_owns_output(self):
        with patch.dict('os.environ',{'ROUTER_FEEDER_TOKEN':'feeder-fixture'}),patch.object(self.api.mt5,'transport','manager'):
            with self.assertRaises(HTTPException) as caught:
                self.api.feeder_ticks(self.request(headers={'authorization':'Bearer feeder-fixture'}))
            self.assertEqual(caught.exception.status_code,409)
