import json
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from router.log_view import project_event,RuntimeLogs

class LogTests(unittest.TestCase):
    def test_projection_never_exposes_raw_settings_or_payloads(self):
        row=dict(id='1',created=1,event='operator_settings_changed',actor='secret',payload=json.dumps(dict(password='secret',token='secret',config=dict(password='secret'))))
        self.assertNotIn('secret',json.dumps(project_event(row)))
        row['payload']='invalid json';self.assertEqual(project_event(row)['level'],'info')
        row['event']='trade_mode_refused';self.assertEqual(project_event(row)['level'],'warning')

    def test_transition_log_is_bounded_and_does_not_log_every_tick(self):
        logs=RuntimeLogs(capacity=3)
        connections=dict(mt5=dict(status='connected'),bridge=dict(status='connected'))
        source=dict(symbols=[dict(name='XAUFUT',reason='Receiving',receiving=True)])
        for stamp in range(100):logs.observe(connections,source,{},stamp)
        self.assertEqual(len(logs.recent()),3)
        connections['bridge']['status']='disconnected';logs.observe(connections,source,{},101)
        self.assertEqual(len(logs.recent()),3)
        self.assertEqual(logs.recent()[-1]['level'],'warning')

    def test_logs_require_authentication_and_project_audit(self):
        import router.api as api
        client=TestClient(api.app)
        with patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'logs-unit','ROUTER_LOCAL_AUTO_CONNECT':'0'}):
            self.assertEqual(client.get('/api/logs').status_code,401)
            with patch.object(api.engine,'recent_events',return_value=[dict(id='x',created=9999999999,event='bridge_settings_changed',payload='{"password":"fixture-secret"}')]):
                response=client.get('/api/logs',headers={'Authorization':'Bearer logs-unit'})
                self.assertEqual(response.status_code,200)
                self.assertNotIn('fixture-secret',response.text)
                self.assertEqual(response.json()['events'][0]['message'],'Bridge connection settings saved')
                self.assertEqual(client.get('/api/logs?limit=201',headers={'Authorization':'Bearer logs-unit'}).status_code,422)
