from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock,patch
from fastapi.testclient import TestClient

from router.arbitrage import ArbitrageEngine,ArbitrageJournal
from router.connections import ConnectionSettings
from router.tests.test_arbitrage import config,risk


class ApiTests(unittest.TestCase):
    def test_config_revision_auth_capability_block_and_feed_sources(self):
        import router.api as api
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'config.json')
            bridge=NS(state=lambda:{'status':'connected'},
                      book=NS(lock=threading.RLock(),server_clock={'offset':0,'uncertainty':0,'observed':time.monotonic()}),
                      catalog=NS(directory=lambda:{'ONE':{'GOLD'},'TWO':{'XAU'}}),refresh_subscriptions=Mock(),settings_changed=Mock())
            strategy=ArbitrageEngine(settings,bridge,ArbitrageJournal(Path(tmp)/'journal.db'),NS(snapshot=lambda:risk()),lambda:False)
            with patch.object(api,'settings',settings),patch.object(api,'bridge',bridge),patch.object(api,'arbitrage',strategy),patch.object(api,'audit_change'),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'arb-operator','ROUTER_VIEWER_TOKEN':'arb-viewer'}):
                client=TestClient(api.app);auth={'Authorization':'Bearer arb-operator'}
                payload={'revision':0,'config':config().model_dump(mode='json')}
                self.assertEqual(client.post('/api/arbitrage',json=payload).status_code,401)
                self.assertEqual(client.post('/api/arbitrage',json=payload,headers={'Authorization':'Bearer arb-viewer'}).status_code,403)
                result=client.post('/api/arbitrage',json=payload,headers=auth)
                self.assertEqual(result.status_code,200,result.text)
                self.assertEqual(result.json()['revision'],1)
                self.assertEqual(client.post('/api/arbitrage',json=payload,headers=auth).status_code,409)
                arm=client.post('/api/arbitrage/arm',json={'revision':1,'enabled':True},headers=auth)
                self.assertEqual(arm.status_code,422)
                self.assertIn('not verified',arm.json()['detail'])
                self.assertEqual(client.get('/api/arbitrage/trades',headers=auth).json()['trades'],[])
                with client.websocket_connect('/ws/arbitrage') as ws:
                    ws.send_json({'token':'arb-viewer'})
                    packet=ws.receive_json()
                    self.assertEqual(packet['type'],'arbitrage')
                    self.assertFalse(packet['armed'])
                    self.assertTrue(all(not row['executable'] for row in packet['directions']))
                from router.bridge_live import BridgeLive
                wrapper=BridgeLive(settings)
                self.assertEqual(wrapper.arbitrage_sources(),[{'provider':'ONE','symbol':'GOLD'},{'provider':'TWO','symbol':'XAU'}])
