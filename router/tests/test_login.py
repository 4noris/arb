import time
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
import router.api as api


class LoginTests(unittest.TestCase):
    def setUp(self):
        api.local_sessions.clear();api.login_failures.clear()
        self.env=patch.dict('os.environ',{'ROUTER_LOGIN_USER':'admin','ROUTER_LOGIN_PASSWORD':'admin','ROUTER_LOCAL_AUTO_CONNECT':'1'})
        self.env.start();self.addCleanup(self.env.stop)
        self.client=TestClient(api.app,follow_redirects=False,base_url='http://127.0.0.1',client=('127.0.0.1',50000))

    def sign_in(self):
        return self.client.post('/login',data={'username':'admin','password':'admin'})

    def test_dashboard_requires_login(self):
        self.assertEqual(self.client.get('/').headers['location'],'/login')
        self.assertEqual(self.client.get('/api/access').status_code,401)
        self.assertEqual(self.client.get('/api/state').status_code,401)

    def test_login_form_has_password_input(self):
        self.assertIn('type="password"',self.client.get('/login').text)

    def test_invalid_credentials_do_not_create_session(self):
        self.assertEqual(self.client.post('/login',data={'username':'admin','password':'wrong'}).headers['location'],'/login?error=1')
        self.assertFalse(api.local_sessions)

    def test_valid_login_and_logout(self):
        response=self.sign_in();self.assertEqual(response.status_code,303)
        self.assertIn('HttpOnly',response.headers['set-cookie'])
        self.assertTrue(self.client.get('/api/access').json()['connected'])
        self.assertEqual(self.client.post('/logout').status_code,303)
        self.assertEqual(self.client.get('/api/state').status_code,401)

    def test_expired_session_is_rejected(self):
        self.sign_in()
        for key in api.local_sessions:api.local_sessions[key]=time.time()-1
        self.assertEqual(self.client.get('/api/state').status_code,401)

    def test_cross_origin_login_and_logout_refused(self):
        self.assertEqual(self.client.post('/login',data={'username':'admin','password':'admin'},headers={'origin':'https://untrusted.example'}).status_code,403)
        self.sign_in()
        self.assertEqual(self.client.post('/logout',headers={'origin':'https://untrusted.example'}).status_code,403)

    def test_rate_limit(self):
        for _ in range(10):self.client.post('/login',data={'username':'admin','password':'wrong'})
        self.assertEqual(self.sign_in().status_code,429)

    def test_session_rotated_on_login(self):
        self.sign_in();old=set(api.local_sessions)
        self.sign_in();self.assertFalse(old.intersection(api.local_sessions))

    def test_websocket_rejects_signed_out_user(self):
        with self.client.websocket_connect('/ws/execution-requests') as socket:
            socket.send_json({'token':''})
            with self.assertRaises(WebSocketDisconnect):socket.receive_json()

    def test_feeder_keeps_dedicated_authentication(self):
        self.assertEqual(self.client.get('/api/feeder/ticks').status_code,401)

    def test_health_does_not_redirect_to_login(self):
        self.assertIn(self.client.get('/health').status_code,(200,503))

    def test_payload_limit(self):
        self.assertEqual(self.client.post('/login',content='x'*2049).status_code,413)
