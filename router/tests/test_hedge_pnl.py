from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from router.connections import ConnectionSettings
from router.dual_trade import TradePair
from router.hedge_pnl import HedgePnLMonitor,summarize,request_rows


def pair():
    return TradePair(request_id='pnl_test_001',legs=[
        dict(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.01'),
        dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='0.01')])


def positions():
    return [NS(Position=1,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=1000000,Profit='125.25',Storage='-1'),
            NS(Position=2,Login=200,Symbol='GOLD',Action=1,VolumeExt=1000000,Profit='-100.10',Storage='-.50'),
            NS(Position=3,Login=100,Symbol='OTHER',Action=0,VolumeExt=1000000,Profit='999',Storage='-1')]


class PnlTests(unittest.TestCase):
    def test_streamed_pnl_advances_while_authoritative_rpc_is_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'settings.json')
            settings.save('manual_trade',{'revision':1,'legs':[leg.model_dump(mode='json') for leg in pair().legs]})
            settings.credentials=lambda kind:dict(server='fake',login=1,password='fake')
            entered=threading.Event();release=threading.Event();block=threading.Event()
            class API:
                EnPumpModes=NS(PUMP_MODE_SYMBOLS=512,PUMP_MODE_GROUPS=256,PUMP_MODE_USERS=1,PUMP_MODE_POSITIONS=128)
                profit='125.25'
                def PositionSubscribe(self,sink):self.sink=sink;return True
                def PositionUnsubscribe(self,sink):return True
                def Connect(self,*args):
                    if hasattr(self,'sink'):self.sink.OnPositionSync()
                    return True
                def Disconnect(self):pass
                def UserRequest(self,login):return NS(Login=login,Group='USD')
                def GroupRequest(self,group):return NS(Currency='USD',CurrencyDigits=2)
                def PositionRequestByLogins(self,logins):
                    if block.is_set():entered.set();release.wait(3)
                    return positions()
                def PositionGetByLogins(self,logins):
                    rows=positions();rows[0].Profit=API.profit;return rows
            monitor=HedgePnLMonitor(settings,NS(ManagerAPI=API))
            monitor.add_listener(lambda:None);monitor.start()
            try:
                deadline=time.monotonic()+2
                while time.monotonic()<deadline and monitor.snapshot().get('valuation_source')!='MT5 position stream':time.sleep(.01)
                self.assertEqual(monitor.snapshot().get('valuation_source'),'MT5 position stream')
                block.set();self.assertTrue(entered.wait(1))
                API.profit='126.25'
                deadline=time.monotonic()+.3
                while time.monotonic()<deadline and monitor.snapshot()['accounts'][0]['profit']!='126.25':time.sleep(.005)
                data=monitor.snapshot()
                self.assertEqual(data['accounts'][0]['profit'],'126.25')
                self.assertEqual(data['combined_net'],'24.65')
                self.assertEqual(data['difference'],'225.85')
                self.assertLess(data['valuation_age_ms'],100)
            finally:release.set();monitor.stop()

    def test_stream_never_changes_authoritative_membership_or_uses_old_session(self):
        monitor=HedgePnLMonitor(NS())
        monitor.version=('server',1,'fake');now=time.monotonic()
        data=summarize(pair().legs,positions(),{100:('USD',2),200:('USD',2)})
        monitor._publish(dict(data,status='live',revision=1,received_monotonic=now-.1))
        streamed=summarize(pair().legs,[],{100:('USD',2),200:('USD',2)})
        monitor.position_current=dict(streamed,revision=1,version=monitor.version,observed=now)
        self.assertEqual(monitor.snapshot()['accounts'][0]['positions'],1)
        changed=positions();changed[0].Profit='999'
        streamed=summarize(pair().legs,changed,{100:('USD',2),200:('USD',2)})
        monitor.position_current=dict(streamed,revision=1,version=('old',1,'fake'),observed=now)
        self.assertEqual(monitor.snapshot()['accounts'][0]['profit'],'125.25')
        monitor.position_current.update(version=monitor.version,observed=now-2)
        self.assertEqual(monitor.snapshot()['accounts'][0]['profit'],'125.25')

    def test_slow_position_rpc_does_not_block_independent_quote_stream(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'settings.json')
            settings.save('manual_trade',{'revision':1,'legs':[leg.model_dump(mode='json') for leg in pair().legs]})
            settings.credentials=lambda kind:{'server':'fake','login':1,'password':'not-real'}
            block=threading.Event();entered=threading.Event();release=threading.Event()
            class API:
                EnPumpModes=NS(PUMP_MODE_SYMBOLS=512,PUMP_MODE_GROUPS=256)
                def __init__(self):self.began=time.perf_counter()
                def stamp(self):return 1796110000000+int((time.perf_counter()-self.began)*1000)
                def Connect(self,*args):return True
                def Disconnect(self):pass
                def TimeServerRequest(self):return self.stamp()
                def UserRequest(self,login):return NS(Login=login,Group='group')
                def GroupRequest(self,group):return NS(Currency='USD',CurrencyDigits=2)
                def SelectedAdd(self,symbol):return True
                def TickLast(self,*args):return NS(bid=2000.,ask=2000.2,datetime_msc=self.stamp())
                def PositionRequestByLogins(self,logins):
                    if block.is_set():entered.set();release.wait(3)
                    return []
            monitor=HedgePnLMonitor(settings,NS(ManagerAPI=API))
            listener=lambda:None
            monitor.add_listener(listener);monitor.start()
            try:
                deadline=time.perf_counter()+3
                while time.perf_counter()<deadline and monitor.snapshot().get('quote_status')!='live':time.sleep(.01)
                self.assertEqual(monitor.snapshot().get('quote_status'),'live')
                block.set();self.assertTrue(entered.wait(2))
                before=monitor.snapshot()['quote_sequence'];time.sleep(.15)
                after=monitor.snapshot()
                self.assertGreater(after['quote_sequence'],before)
                self.assertEqual(after['quote_status'],'live')
                self.assertTrue(all(row['quote']['status']=='fresh' for row in after['accounts']))
            finally:release.set();monitor.remove_listener(listener);monitor.stop()
    def test_sdk_not_found_is_empty_but_permission_and_connection_errors_are_not(self):
        self.assertEqual(request_rows(False,NS(LastError=lambda:(-1,13,'Not found')),'Positions'),[])
        for code in (7,8,10031):
            with self.assertRaises(ValueError):request_rows(False,NS(LastError=lambda:(-1,code,'Failure')),'Positions')
        with self.assertRaises(ValueError):request_rows(None,NS(LastError=lambda:(-1,13,'Not found')),'Positions')
    def test_exact_net_difference_and_symbol_scope(self):
        data=summarize(pair().legs,positions(),{100:('USD',2),200:('USD',2)})
        self.assertEqual(data['combined_net'],'23.65')
        self.assertEqual(data['difference'],'224.85')
        self.assertEqual(data['accounts'][0]['positions'],1)
        self.assertEqual(data['accounts'][1]['sell_lots'],'0.01')

    def test_currency_mismatch_never_adds_unlike_money(self):
        data=summarize(pair().legs,positions(),{100:('USD',2),200:('EUR',2)})
        self.assertIsNone(data['combined_net'])
        self.assertIsNone(data['difference'])
        self.assertEqual(data['accounts'][0]['net'],'124.25')

    def test_empty_positions_are_zero_but_invalid_data_is_not(self):
        data=summarize(pair().legs,[],{100:('USD',2),200:('USD',2)})
        self.assertEqual(data['combined_net'],'0')
        bad=positions();bad[0].Profit=float('nan')
        with self.assertRaises(ValueError):summarize(pair().legs,bad,{100:('USD',2),200:('USD',2)})
        duplicate=positions()
        with self.assertRaises(ValueError):summarize(pair().legs,duplicate+[duplicate[0]],{100:('USD',2),200:('USD',2)})

    def test_old_successful_snapshot_becomes_stale(self):
        monitor=HedgePnLMonitor(NS())
        monitor._publish({'status':'live','revision':1,'accounts':[],'sampled_at':time.time()-2,'received_monotonic':time.monotonic()-2})
        self.assertEqual(monitor.snapshot()['status'],'stale')

    def test_sampler_batches_only_configured_logins_and_discards_changed_preset(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings=ConnectionSettings(Path(tmp)/'settings.json')
            settings.save('manual_trade',{'revision':1,'legs':[leg.model_dump(mode='json') for leg in pair().legs]})
            settings.credentials=lambda kind:{'server':'fake','login':1,'password':'not-real'}
            class API:
                EnPumpModes=NS(PUMP_MODE_SYMBOLS=512,PUMP_MODE_GROUPS=256)
                calls=[]
                user_batches=[]
                change=False
                def Connect(self,*args):return True
                def Disconnect(self):pass
                def UserRequest(self,login):return NS(Login=login,Group='USD')
                def UserRequestByLogins(self,logins):self.user_batches.append(logins);return [self.UserRequest(login) for login in logins]
                def GroupGet(self,group):return NS(Currency='USD',CurrencyDigits=2)
                def GroupRequest(self,group):raise AssertionError('Pumped group metadata should avoid this RPC')
                def PositionRequestByLogins(self,logins):
                    self.calls.append(logins)
                    if self.change:settings.save('manual_trade',{'revision':2,'legs':[]})
                    return positions()
            monitor=HedgePnLMonitor(settings,NS(ManagerAPI=API))
            try:
                self.assertEqual(monitor._sample()['status'],'live')
                self.assertEqual(API.calls,[[100,200]])
                self.assertEqual(API.user_batches,[[100,200]])
                monitor.api.change=True
                result=monitor._sample()
                self.assertEqual(result['status'],'refreshing')
                self.assertEqual(result['accounts'],[])
            finally:monitor._disconnect()

    def test_monitor_socket_authentication_and_cleanup(self):
        import router.api as api
        class Monitor:
            def __init__(self):self.listeners=set()
            def add_listener(self,callback):self.listeners.add(callback)
            def remove_listener(self,callback):self.listeners.discard(callback)
            def snapshot(self):return {'status':'live','accounts':[],'revision':1,'sequence':1,'age_ms':0}
        monitor=Monitor()
        from starlette.websockets import WebSocketDisconnect
        with patch.object(api,'hedge_pnl',monitor),patch.dict('os.environ',{'ROUTER_VIEWER_TOKEN':'pnl-viewer'}):
            client=TestClient(api.app)
            with client.websocket_connect('/ws/hedge-pnl') as ws:
                ws.send_json({'token':'pnl-viewer'})
                self.assertEqual(ws.receive_json()['type'],'hedge_pnl')
                self.assertEqual(len(monitor.listeners),1)
            self.assertEqual(len(monitor.listeners),0)
            with self.assertRaises(WebSocketDisconnect):
                with client.websocket_connect('/ws/hedge-pnl',headers={'origin':'https://untrusted.invalid'}) as ws:
                    ws.send_json({'token':'pnl-viewer'});ws.receive_json()
