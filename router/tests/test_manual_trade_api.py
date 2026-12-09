from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from router.connections import ConnectionSettings
from router.dual_trade import DualTradeDispatcher, OrderAck, TradePair
from router.engine import Engine
from router.tests.test_dual_trade import Transport


class FakeTrading(Transport):
    def state(self):return {'status':'connected','error':None}
    async def submit(self,leg,identity):
        self.calls.append(identity)
        return OrderAck(status='filled',order_id=identity,filled_lots=str(leg.lots))


class ManualTradeApiTests(unittest.TestCase):
    def test_execution_status_socket_closes_bad_and_expired_sessions_cleanly(self):
        import router.api as api
        from starlette.websockets import WebSocketDisconnect
        client=TestClient(api.app)
        for hello in ({'token':'wrong-access-token'},[],{'token':''}):
            with patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'valid-execution-token','ROUTER_VIEWER_TOKEN':'viewer-execution-token','ROUTER_LOCAL_AUTO_CONNECT':'0'}):
                with client.websocket_connect('/ws/execution-requests') as ws:
                    ws.send_json(hello)
                    with self.assertRaises(WebSocketDisconnect) as closed:ws.receive_json()
                    self.assertEqual(closed.exception.code,1008)


    def test_per_order_lots_do_not_change_enabled_accounts_or_direction(self):
        import router.api as api
        saved=TradePair(request_id='size_test_001',legs=[
            dict(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.01'),
            dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='0.01')])
        larger=TradePair.model_validate({**saved.model_dump(mode='json'),'legs':[{**leg.model_dump(mode='json'),'lots':'0.20'} for leg in saved.legs]})
        with patch.object(api,'manual_trade_state',return_value={'live_ready':True,'legs':[leg.model_dump(mode='json') for leg in saved.legs]}):
            api.admit_manual_trade(larger)
            limits=TradePair.model_validate({**saved.model_dump(mode='json'),'legs':[{**leg.model_dump(mode='json'),'order_type':'limit','limit_price':'1900' if leg.side=='buy' else '2100'} for leg in saved.legs]})
            api.admit_manual_trade(limits)
            forged=larger.model_copy(update={'legs':(larger.legs[0].model_copy(update={'side':'sell'}),larger.legs[1])})
            with self.assertRaisesRegex(ValueError,'Save and enable'):api.admit_manual_trade(forged)

    def test_save_enable_websocket_duplicate_and_readback(self):
        import router.api as api
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'settings.json')
            adapters={'mt5-1':FakeTrading(),'mt5-2':FakeTrading()}
            dispatcher=DualTradeDispatcher(Path(tmp)/'live.db',adapters,admit=api.admit_manual_trade)
            engine=Engine('sqlite:///'+str(Path(tmp)/'engine.db'))
            payload=TradePair(request_id='live_request_001',legs=[
                dict(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.1'),
                dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='0.2')]).model_dump(mode='json')
            try:
                with patch.object(api,'settings',settings),patch.object(api,'live_trades',dispatcher),patch.object(api,'trading_connections',adapters),patch.object(api,'engine',engine),patch.object(api,'manual_enabled_revision',None),patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'test-manual','ROUTER_VIEWER_TOKEN':'test-viewer'}):
                    client=TestClient(api.app)
                    auth={'Authorization':'Bearer test-manual'}
                    preset={'revision':0,'legs':payload['legs']}
                    self.assertEqual(client.post('/api/manual-trade',json=preset,headers=auth).status_code,200)
                    self.assertEqual(client.post('/api/manual-trade',json=preset,headers=auth).status_code,409)
                    self.assertEqual(client.post('/api/manual-trade',json=preset,headers={'Authorization':'Bearer test-viewer'}).status_code,403)
                    self.assertEqual(client.get('/api/manual-trade').status_code,401)
                    with client.websocket_connect('/ws/dual-trade') as ws:
                        ws.send_json({'token':'test-manual'})
                        self.assertFalse(ws.receive_json()['live_ready'])
                        ws.send_json({'mode':'live','pair':payload})
                        self.assertEqual(ws.receive_json()['type'],'error')
                        self.assertEqual(adapters['mt5-1'].calls,[])
                        client.post('/api/kill',json={'enabled':True},headers=auth)
                        enable=client.post('/api/operator/mode',json={'revision':1,'mode':'trade'},headers=auth)
                        self.assertEqual(enable.status_code,200,enable.text)
                        current=client.get('/api/state',headers=auth).json()
                        self.assertEqual(current['trading']['effective_mode'],'trade')
                        self.assertFalse(current['killed'])
                        self.assertFalse(any('synthetic' in row['name'].lower() for row in current['trading']['checks']))
                        ws.send_json({'mode':'paper','pair':payload})
                        self.assertEqual(ws.receive_json()['type'],'error')
                        ws.send_json({'mode':'live','pair':payload})
                        result=ws.receive_json()
                        self.assertEqual(result['status'],'filled')
                        ws.send_json({'mode':'live','pair':payload})
                        self.assertEqual(ws.receive_json(),result)
                        self.assertEqual(len(adapters['mt5-1'].calls),1)
                    saved=client.get('/api/manual-trade/live/'+payload['request_id'],headers=auth).json()
                    self.assertEqual(saved['legs'],result['legs'])
                    close_pair={**payload,'request_id':'close_request_001','legs':[
                        {**payload['legs'][0],'position_id':'987','side':'sell'},
                        {**payload['legs'][1],'position_id':'988','side':'buy'}]}
                    with client.websocket_connect('/ws/dual-trade') as ws:
                        ws.send_json({'token':'test-manual'});ws.receive_json()
                        ws.send_json({'mode':'live','pair':close_pair})
                        closed=ws.receive_json()
                        self.assertEqual((closed['operation'],closed['status']),('close','filled'))
                        ws.send_json({'mode':'live','pair':close_pair})
                        self.assertEqual(ws.receive_json(),closed)
                        self.assertEqual(len(adapters['mt5-1'].calls),2)
                        forged={**close_pair,'request_id':'close_forged_001','legs':[
                            {**close_pair['legs'][0],'account':'300'},close_pair['legs'][1]]}
                        ws.send_json({'mode':'live','pair':forged})
                        self.assertEqual(ws.receive_json()['type'],'error')
                        self.assertEqual(len(adapters['mt5-1'].calls),2)
                    batch={'batch_id':'api_batch_001','count':3,'legs':payload['legs']}
                    with client.websocket_connect('/ws/dual-trade') as ws:
                        ws.send_json({'token':'test-manual'});ws.receive_json()
                        ws.send_json({'mode':'live','batch':batch})
                        batched=ws.receive_json()
                        self.assertEqual((batched['type'],batched['status'],batched['completed']),('batch_result','completed',3))
                        ws.send_json({'mode':'live','batch':batch})
                        self.assertEqual(ws.receive_json(),batched)
                        self.assertEqual(len(adapters['mt5-1'].calls),5)
                    self.assertEqual(client.get('/api/manual-trade/batches/api_batch_001',headers=auth).json()['completed'],3)
                    self.assertEqual(len(client.get('/api/manual-trade/history',headers=auth).json()['items']),5)
                    self.assertEqual(client.get('/api/manual-trade/history',headers={'Authorization':'Bearer test-viewer'}).status_code,403)
                    all_legs=[{**leg,'position_id':str(900+index),'side':'sell' if leg['side']=='buy' else 'buy'} for index,leg in enumerate(payload['legs'])]
                    with client.websocket_connect('/ws/dual-trade') as ws:
                        ws.send_json({'token':'test-manual'});ws.receive_json()
                        ws.send_json({'mode':'live','close_all':{'batch_id':'api_close_all_001','legs':all_legs}})
                        closed=ws.receive_json()
                        self.assertEqual((closed['status'],closed['completed']),('completed',1))
                        self.assertEqual(closed['results'][0]['operation'],'close')
                        before=sum(len(adapter.calls) for adapter in adapters.values())
                        ws.send_json({'mode':'live','close_all':{'batch_id':'api_close_all_001','legs':all_legs}})
                        self.assertEqual(ws.receive_json(),closed)
                        self.assertEqual(sum(len(adapter.calls) for adapter in adapters.values()),before)
                        ws.send_json({'mode':'live','close_all':{'batch_id':'api_close_forged_001','legs':[{**all_legs[0],'account':'300'}]}})
                        self.assertEqual(ws.receive_json()['type'],'error')
                        self.assertEqual(sum(len(adapter.calls) for adapter in adapters.values()),before)
                    bridge_preset={**preset,'revision':1,'execution_mode':'bridge'}
                    bridge_state=client.post('/api/manual-trade',json=bridge_preset,headers=auth)
                    self.assertEqual(bridge_state.status_code,200,bridge_state.text)
                    self.assertEqual(bridge_state.json()['execution_mode'],'bridge')
                    self.assertFalse(bridge_state.json()['can_enable'])
                    self.assertFalse(bridge_state.json()['live_ready'])
                    self.assertFalse(bridge_state.json()['enabled'])
                    refused=client.post('/api/manual-trade/enable',json={'revision':2,'enabled':True,'release_stop':True},headers=auth)
                    self.assertEqual(refused.status_code,422,refused.text)
                    self.assertIn('Bridge',refused.text)
                    refused=client.post('/api/operator/mode',json={'revision':2,'mode':'trade'},headers=auth)
                    self.assertEqual(refused.status_code,409)
                    with client.websocket_connect('/ws/dual-trade') as ws:
                        ws.send_json({'token':'test-manual'});ws.receive_json()
                        ws.send_json({'mode':'live','pair':{**payload,'request_id':'bridge_request_002'}})
                        error=ws.receive_json()
                        self.assertEqual(error['type'],'error')
                        self.assertIn('Bridge',error['detail'])
                    self.assertEqual(len(adapters['mt5-1'].calls),6)
                    normal=client.post('/api/manual-trade',json={**preset,'revision':2,'execution_mode':'normal'},headers=auth)
                    self.assertEqual(normal.status_code,200)
                    self.assertFalse(normal.json()['enabled'])
                    client.post('/api/kill',json={'enabled':True},headers=auth)
                    self.assertFalse(client.get('/api/manual-trade',headers=auth).json()['live_ready'])
            finally:engine.db.dispose()

    def test_cross_origin_and_viewer_websocket_rejected(self):
        import router.api as api
        from starlette.websockets import WebSocketDisconnect
        with patch.dict('os.environ',{'ROUTER_OPERATOR_TOKEN':'test-manual','ROUTER_VIEWER_TOKEN':'test-viewer'}):
            client=TestClient(api.app)
            for token,headers in [('test-viewer',{}),('test-manual',{'origin':'https://untrusted.invalid'})]:
                with self.assertRaises(WebSocketDisconnect):
                    with client.websocket_connect('/ws/dual-trade',headers=headers) as ws:
                        ws.send_json({'token':token});ws.receive_json()


class TradingMonitorSchedulingTests(unittest.IsolatedAsyncioTestCase):
    async def test_heartbeats_defer_while_pair_owns_dispatcher(self):
        import asyncio
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        import router.api as api
        lock=asyncio.Lock()
        transport=SimpleNamespace(heartbeat=AsyncMock(),state=lambda:{'status':'connected'})
        with patch.object(api,'live_trades',SimpleNamespace(lock=lock)),patch.object(api,'trading_connections',{'one':transport}),patch.object(api.asyncio,'sleep',side_effect=asyncio.CancelledError):
            await lock.acquire()
            with self.assertRaises(asyncio.CancelledError):await api.monitor_trading()
            transport.heartbeat.assert_not_awaited()
            lock.release()
            with self.assertRaises(asyncio.CancelledError):await api.monitor_trading()
            transport.heartbeat.assert_awaited_once()
