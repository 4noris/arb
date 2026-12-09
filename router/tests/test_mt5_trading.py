import asyncio
from decimal import Decimal
from types import SimpleNamespace as NS
import time
import unittest

from router.dual_trade import TradeLeg,TradePair
from router.mt5_trading import MT5TradeTransport,DealerResult,broker_comment


class FakeAPI:
    EnPumpModes=NS(PUMP_MODE_SYMBOLS=512,PUMP_MODE_GROUPS=256)
    def __init__(self):
        self.sent=[]
        self.spec=NS(Symbol='XAUUSD',TradeMode=4,VolumeMinExt=1000000,VolumeMaxExt=10000000000,VolumeStepExt=1000000,FillFlags=1,ExecMode=2,Digits=2)
        self.rights=1
        self.stale=False
        self.epoch=time.time();self.counter=time.perf_counter()
    def Connect(self,*args):self.pump=args[3];return True
    def Disconnect(self):pass
    def ManagerCurrent(self):return NS(Right=lambda right:True)
    def timestamp(self):return int((self.epoch+time.perf_counter()-self.counter)*1000)
    def TimeServerRequest(self):return self.timestamp()
    def UserRequest(self,login):return NS(Login=login,Group='group',Rights=self.rights)
    def SymbolRequest(self,*args):return self.spec
    def SelectedAdd(self,symbol):return True
    def TickLast(self,*args):return [NS(bid=2000.,ask=2000.2,datetime_msc=self.timestamp()-(10000 if self.stale else 0))]
    def DealerUnsubscribe(self,sink):return True
    def DealerSend(self,request,sink):
        self.sent.append(request)
        sink.OnDealerAnswer(NS(Retcode=10002))
        sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=request.VolumeExt,ResultOrder=123,ResultDeal=456,ResultPrice=request.PriceOrder))
        return 99


def module():
    return NS(ManagerAPI=FakeAPI,MTRequest=NS(EnTradeActions=NS(TA_DEALER_POS_EXECUTE=200),EnTradeActionFlags=NS(TA_FLAG_MARKET=2)),
              MTConManager=NS(EnManagerRights=NS(RIGHT_TRADES_DEALER=37)),
              MTOrder=NS(EnOrderType=NS(OP_BUY=0,OP_SELL=1),EnOrderFilling=NS(ORDER_FILL_FOK=0,ORDER_FILL_IOC=1)))


class TradingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        mod=module()
        class Request:
            EnTradeActions=mod.MTRequest.EnTradeActions
            EnTradeActionFlags=mod.MTRequest.EnTradeActionFlags
            def __init__(self,api):pass
        mod.MTRequest=Request
        self.transport=MT5TradeTransport(NS(credentials=lambda kind:{'server':'server','login':10,'password':'not-real'}),'test-owner',mod)
        self.leg=TradeLeg(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.1')
        await self.transport.heartbeat()

    async def asyncTearDown(self):await self.transport.close()

    async def test_reconciled_callbacks_are_released_and_read_only_owner_cannot_send(self):
        from router.dual_trade import OrderAck
        sink=DealerResult(asyncio.get_running_loop(),10000000)
        self.transport.sinks.append(sink);self.transport.pending_sinks['cleanup-test']=sink
        self.transport._reconcile=lambda *args:OrderAck(status='filled',order_id='123',deal_id='456',filled_lots='.1',fill_price='2000')
        await self.transport.reconcile(self.leg,'cleanup-test',time.time())
        self.assertEqual(self.transport.sinks,[]);self.assertEqual(self.transport.pending_sinks,{})
        self.transport.read_only=True
        with self.assertRaisesRegex(ValueError,'Read-only'):self.transport._submit(self.leg,'no-send',sink)
        self.assertEqual(self.transport.api.sent,[])

    async def test_recovery_inspection_requires_hedging_and_exact_attributable_volume(self):
        from router.dual_trade import OrderAck
        api=self.transport.api;identity='recovery-inspect-001'
        ack=dict(status='filled',order_id='123',deal_id='456',client_order_id=identity)
        self.transport._reconcile=lambda *args:OrderAck(status='filled',order_id='123',deal_id='456')
        api.OrderRequestByLogins=lambda logins:[]
        api.HistoryRequest=lambda *args:[NS(Order=123,Login=100,Symbol='XAUUSD',Type=0,Comment=broker_comment(identity),VolumeInitialExt=10000000,VolumeCurrentExt=0,State=4)]
        api.DealRequest=lambda *args:[NS(Deal=456,Order=123,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,PositionID=999,Entry=0)]
        api.GroupRequest=lambda group:NS(MarginMode=2)
        p=NS(Position=999,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=5000000)
        api.PositionRequestByTickets=lambda ids:[p]
        state=await self.transport.inspect_entry(self.leg,ack,time.time())
        self.assertTrue(state['terminal']);self.assertEqual(state['positions'][0]['lots'],'0.05')
        p.VolumeExt=20000000
        with self.assertRaisesRegex(ValueError,'unattributable'):await self.transport.inspect_entry(self.leg,ack,time.time())
        p.VolumeExt=5000000;api.GroupRequest=lambda group:NS(MarginMode=0)
        with self.assertRaisesRegex(ValueError,'hedging account'):await self.transport.inspect_entry(self.leg,ack,time.time())
        self.assertEqual(api.sent,[])

    async def test_recovery_inspection_uses_broker_clock_when_readonly_clock_is_missing_or_expired(self):
        from router.dual_trade import OrderAck
        api=self.transport.api;identity='recovery-clock-proof-001';created=time.time()
        ack=dict(status='filled',order_id='123',deal_id='456',client_order_id=identity)
        self.transport._reconcile=lambda *args:OrderAck(status='filled',order_id='123',deal_id='456')
        api.OrderRequestByLogins=lambda logins:[]
        api.TimeServerRequest=lambda:int((time.time()+7200)*1000)
        order=NS(Order=123,Login=100,Symbol='XAUUSD',Type=0,Comment=broker_comment(identity),VolumeInitialExt=10000000,VolumeCurrentExt=0,State=4)
        deal=NS(Deal=456,Order=123,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,PositionID=999,Entry=0)
        def history(login,begin,end):
            self.assertLessEqual(begin.timestamp(),created+7200)
            return [order] if end.timestamp()>=created+7200 else []
        def deals(login,begin,end):
            return [deal] if end.timestamp()>=created+7200 else []
        api.HistoryRequest=history;api.DealRequest=deals
        api.GroupRequest=lambda group:NS(MarginMode=2)
        api.PositionRequestByTickets=lambda ids:[]
        for clock in (None,(int(created*1000),time.perf_counter()-60,1)):
            self.transport.clock=clock
            result=await self.transport.inspect_entry(self.leg,ack,created)
            self.assertTrue(result['known']);self.assertTrue(result['terminal'])
            self.assertEqual(result['positions'],[])
        self.assertEqual(api.sent,[])

    async def test_recovery_cancel_has_exact_order_identity_and_no_margin_bypass(self):
        self.transport.module.MTRequest.EnTradeActions.TA_DEALER_ORD_REMOVE=204
        api=self.transport.api;comment=broker_comment('cancel-original-001')
        order=NS(Order=123,Login=100,Symbol='XAUUSD',Comment=comment,Type=2,State=1,VolumeCurrentExt=10000000)
        api.OrderRequestByLogins=lambda ids:[order]
        def send(request,sink):
            api.sent.append(request);sink.OnDealerResult(NS(ResultRetcode=10009));return 77
        api.DealerSend=send
        pending=dict(ticket='123',comment=comment,type=2)
        result=await self.transport.cancel_pending(self.leg,pending)
        self.assertEqual(result['status'],'acknowledged')
        request=api.sent[0];self.assertEqual((request.Action,request.Order,request.Login,request.Flags),(204,123,100,0))
        order.Login=200
        with self.assertRaisesRegex(ValueError,'identity changed'):await self.transport.cancel_pending(self.leg,pending)
        order.Login=100
        with self.assertRaisesRegex(ValueError,'controls stopped'):await self.transport.cancel_pending(self.leg,pending,lambda:False)
        self.assertEqual(len(api.sent),1)

    async def test_opening_exposure_uses_exact_deal_position_and_retains_pending_orders(self):
        api=self.transport.api
        api.DealRequestByTickets=lambda ids:[NS(Deal=456,Order=123,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,PositionID=999)]
        api.OrderRequestByLogins=lambda ids:[]
        api.PositionRequestByTickets=lambda ids:[]
        ack=dict(status='filled',order_id='123',deal_id='456')
        self.assertEqual(await self.transport.opening_exposure(self.leg,ack),[])
        api.PositionRequestByTickets=lambda ids:[NS(Position=999,Login=100,Symbol='XAUUSD',VolumeExt=10000000)]
        self.assertEqual((await self.transport.opening_exposure(self.leg,ack))[0]['ticket'],'999')
        api.OrderRequestByLogins=lambda ids:[NS(Order=123)]
        with self.assertRaisesRegex(ValueError,'still pending'):await self.transport.opening_exposure(self.leg,ack)
        api.OrderRequestByLogins=lambda ids:[]
        api.DealRequestByTickets=lambda ids:[NS(Deal=456,Order=777,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,PositionID=999)]
        with self.assertRaisesRegex(ValueError,'further reconciliation'):await self.transport.opening_exposure(self.leg,ack)
        with self.assertRaisesRegex(ValueError,'Reconcile'):await self.transport.opening_exposure(self.leg,dict(status='placed',order_id='123'))
        self.assertEqual(api.sent,[])

    async def test_limit_preflight_preserves_price_and_confirms_pending_ticket(self):
        from decimal import Decimal
        mod=self.transport.module
        mod.MTRequest.EnTradeActions.TA_DEALER_ORD_PENDING=201
        mod.MTOrder.EnOrderType.OP_BUY_LIMIT=2;mod.MTOrder.EnOrderType.OP_SELL_LIMIT=3
        mod.MTOrder.EnOrderFilling.ORDER_FILL_RETURN=2
        self.transport.api.spec.OrderFlags=2;self.transport.api.spec.TickSize=0;self.transport.api.spec.StopsLevel=5
        leg=self.leg.model_copy(update={'order_type':'limit','limit_price':Decimal('1999.50')})
        await self.transport.prepare(leg);await self.transport.validate_prepared(leg)
        request=self.transport.prepared[1]
        self.assertEqual((request.Action,request.Type,request.TypeFill,request.PriceOrder,request.Flags),(201,2,2,1999.5,0))
        def send(request,sink):
            self.transport.api.sent.append(request)
            sink.OnDealerResult(NS(ResultRetcode=10008,ResultOrder=123,ResultDeal=0))
            return 99
        self.transport.api.DealerSend=send
        self.transport.api.OrderRequest=lambda ticket:NS(Order=ticket,Login=100,Symbol='XAUUSD',Comment=broker_comment('limit-test-001'),Type=2,State=1,VolumeInitialExt=10000000,VolumeCurrentExt=10000000,PriceOrder=1999.5)
        ack=await self.transport.submit(leg,'limit-test-001')
        self.assertEqual(ack.status,'placed');self.assertEqual(ack.filled_lots,'0')
        self.assertEqual(len(self.transport.api.sent),1)
        auto=leg.model_copy(update={'limit_price':None})
        await self.transport.prepare(auto);await self.transport.validate_prepared(auto)
        self.transport.api.OrderRequest=lambda ticket:NS(Order=ticket,Login=100,Symbol='XAUUSD',Comment=broker_comment('limit-test-002'),Type=2,State=1,VolumeInitialExt=10000000,VolumeCurrentExt=10000000,PriceOrder=1999.75)
        ack=await self.transport.submit(auto,'limit-test-002')
        self.assertEqual(ack.status,'placed')
        self.assertEqual(self.transport.api.sent[-1].PriceOrder,1999.75)

    async def test_invalid_limit_prices_refuse_before_send(self):
        from decimal import Decimal
        mod=self.transport.module;mod.MTRequest.EnTradeActions.TA_DEALER_ORD_PENDING=201
        mod.MTOrder.EnOrderType.OP_BUY_LIMIT=2;mod.MTOrder.EnOrderFilling.ORDER_FILL_RETURN=2
        self.transport.api.spec.OrderFlags=2;self.transport.api.spec.TickSize=.01
        for price in ('2000.20','2001','1999.501'):
            with self.assertRaises(ValueError):await self.transport.prepare(self.leg.model_copy(update={'order_type':'limit','limit_price':Decimal(price)}))
        self.assertEqual(self.transport.api.sent,[])

    async def test_auto_limit_prices_round_outward_and_stay_fixed_after_selection(self):
        from decimal import Decimal
        mod=self.transport.module;mod.MTRequest.EnTradeActions.TA_DEALER_ORD_PENDING=201
        mod.MTOrder.EnOrderType.OP_BUY_LIMIT=2;mod.MTOrder.EnOrderType.OP_SELL_LIMIT=3
        mod.MTOrder.EnOrderFilling.ORDER_FILL_RETURN=2
        self.transport.api.spec.OrderFlags=2;self.transport.api.spec.TickSize=.25;self.transport.api.spec.StopsLevel=5
        buy=self.leg.model_copy(update={'order_type':'limit','limit_price':None})
        report=await self.transport.prepare(buy)
        self.assertEqual(Decimal(report['limit_price']),Decimal('1999.50'))
        original=self.transport.api.TickLast
        self.transport.api.TickLast=lambda *args:[NS(bid=2001.,ask=2001.2,datetime_msc=self.transport.api.timestamp())]
        await self.transport.validate_prepared(buy)
        self.assertEqual(self.transport.prepared[1].PriceOrder,1999.50)
        self.transport.api.TickLast=original
        sell=buy.model_copy(update={'side':'sell'})
        report=await self.transport.prepare(sell)
        self.assertEqual(Decimal(report['limit_price']),Decimal('2000.75'))
        self.transport.api.TickLast=lambda *args:[NS(bid=2001.,ask=2001.2,datetime_msc=self.transport.api.timestamp())]
        with self.assertRaisesRegex(ValueError,'Buy limit'):await self.transport.validate_prepared(sell)
        self.assertEqual(self.transport.api.sent,[])

    async def test_warm_metadata_avoids_order_thread_rpcs_and_still_checks_rights(self):
        from router.execution_metadata import ExecutionMetadata
        settings=NS(credentials=self.transport.settings.credentials,
                    read=lambda:dict(manual_trade=dict(legs=[dict(account=100,symbol='XAUUSD'),dict(account=200,symbol='XAUUSD')])))
        warmer=ExecutionMetadata(settings,module())
        warmer._sample()
        self.transport.metadata_source=warmer.get
        def unexpected(*args):raise AssertionError('Cold metadata RPC on order thread')
        self.transport.api.UserRequest=unexpected;self.transport.api.SymbolRequest=unexpected
        try:
            await self.transport.prepare(self.leg)
            warmer.api.rights=0;warmer._sample()
            with self.assertRaises(ValueError):await self.transport.prepare(self.leg)
            self.assertEqual(self.transport.api.sent,[])
        finally:warmer._disconnect()

    async def test_native_owner_slots_support_three_inflight_pairs_without_cross_account_switch(self):
        import tempfile
        from pathlib import Path
        from router.dual_trade import DualTradeDispatcher
        other=MT5TradeTransport(self.transport.settings,'second-owner',self.transport.module)
        await other.heartbeat()
        captured=[];arrived=asyncio.Event();loop=asyncio.get_running_loop()
        def capture(request,sink):
            captured.append((request,sink));loop.call_soon_threadsafe(arrived.set);return 99
        self.transport.api.DealerSend=capture;other.api.DealerSend=capture
        self.transport.api.PositionRequestByTickets=lambda ids:[NS(Position=ids[0],Login=100,Symbol='XAUUSD',Action=1,VolumeExt=10000000)]
        other.api.PositionRequestByTickets=lambda ids:[NS(Position=ids[0],Login=200,Symbol='XAUUSD',Action=0,VolumeExt=10000000)]
        tasks=[]
        try:
            with tempfile.TemporaryDirectory() as tmp:
                dispatcher=DualTradeDispatcher(Path(tmp)/'pairs.db',{'mt5-1':self.transport,'mt5-2':other})
                for number in (5,7,8):
                    request=TradePair(request_id=f'native_parallel_{number:03d}',legs=[
                        dict(connection='mt5-1',account='100',symbol='XAUUSD',side='buy',lots='0.1',position_id=str(number*10+1)),
                        dict(connection='mt5-2',account='200',symbol='XAUUSD',side='sell',lots='0.1',position_id=str(number*10+2))])
                    tasks.append(asyncio.create_task(dispatcher.execute(request)))
                async def all_sent():
                    while len(captured)<6:
                        arrived.clear();await arrived.wait()
                await asyncio.wait_for(all_sent(),3)
                self.assertTrue(all(not task.done() for task in tasks))
                self.assertEqual({(request.Login,request.Position) for request,_ in captured},{(100,51),(200,52),(100,71),(200,72),(100,81),(200,82)})
                self.assertEqual(len({request.Comment for request,_ in captured}),6)
                self.transport.api.PositionRequestByTickets=lambda ids:[]
                other.api.PositionRequestByTickets=lambda ids:[]
                for request,sink in captured:sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=request.VolumeExt,ResultOrder=request.Position+100,ResultDeal=request.Position+200,ResultPrice=request.PriceOrder))
                results=await asyncio.wait_for(asyncio.gather(*tasks),3)
                self.assertEqual([result['status'] for result in results],['filled']*3)
        finally:
            for request,sink in captured:sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=request.VolumeExt,ResultOrder=request.Position+100,ResultDeal=request.Position+200,ResultPrice=request.PriceOrder))
            if tasks:await asyncio.gather(*tasks,return_exceptions=True)
            await other.close()

    async def test_tick_is_read_after_clock_refresh_and_genuine_staleness_still_refuses(self):
        self.transport.clock=None
        self.transport.api.stale=True
        original=self.transport.api.TimeServerRequest
        def refresh():
            self.transport.api.stale=False
            return original()
        self.transport.api.TimeServerRequest=refresh
        await self.transport.prepare(self.leg)
        self.assertIsNotNone(self.transport.prepared)
        self.transport.api.TimeServerRequest=original
        self.transport.api.stale=True
        with self.assertRaisesRegex(ValueError,'stale'):await self.transport.prepare(self.leg)
        self.assertEqual(self.transport.api.sent,[])

    async def test_delayed_quote_refreshes_calibration_once_without_sending(self):
        stamp,midpoint,uncertainty=self.transport.clock
        self.transport.clock=(stamp-2000,midpoint-2,uncertainty)
        self.transport.api.stale=True
        original=self.transport.api.TimeServerRequest;calls=[]
        def refreshed():
            calls.append(True);self.transport.api.stale=False;return original()
        self.transport.api.TimeServerRequest=refreshed
        await self.transport.prepare(self.leg)
        self.assertEqual(len(calls),1)
        self.assertEqual(self.transport.api.sent,[])

    async def test_recent_clock_still_gets_one_refresh_when_quote_fails_freshness(self):
        self.transport.api.stale=True
        original=self.transport.api.TimeServerRequest;calls=[]
        def refresh():
            calls.append(True);self.transport.api.stale=False;return original()
        self.transport.api.TimeServerRequest=refresh
        await self.transport.prepare(self.leg)
        self.assertEqual(len(calls),1)
        self.assertEqual(self.transport.api.sent,[])

    async def test_genuinely_old_quote_reports_age_and_is_never_sent(self):
        stamp,midpoint,uncertainty=self.transport.clock
        self.transport.clock=(stamp-2000,midpoint-2,uncertainty)
        self.transport.api.stale=True
        with self.assertRaisesRegex(ValueError,'stale.*age.*2000 ms'):await self.transport.prepare(self.leg)
        self.assertEqual(self.transport.api.sent,[])

    async def test_ticket_confirmations_query_both_owner_threads_concurrently(self):
        import tempfile,threading
        from pathlib import Path
        from router.dual_trade import DualTradeDispatcher
        other=MT5TradeTransport(self.transport.settings,'confirmation-owner',self.transport.module)
        await other.heartbeat()
        barrier=threading.Barrier(2)
        def wire(api):
            def send(request,sink):
                api.sent.append(request)
                sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=request.VolumeExt,ResultOrder=0,ResultDeal=0,ResultPrice=request.PriceOrder))
                return 99
            def deals(*args):
                barrier.wait(timeout=2)
                request=api.sent[-1]
                return [NS(Comment=request.Comment,Login=request.Login,Symbol=request.Symbol,Action=request.Type,VolumeExt=request.VolumeExt,Price=request.PriceOrder,Deal=request.Login+1000,Order=request.Login+2000)]
            api.DealerSend=send;api.DealRequest=deals
        wire(self.transport.api);wire(other.api)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                dispatcher=DualTradeDispatcher(Path(tmp)/'confirmations.db',{'mt5-1':self.transport,'mt5-2':other})
                request=TradePair(request_id='parallel_confirm_001',legs=[self.leg,dict(connection='mt5-2',account='200',symbol='XAUUSD',side='sell',lots='0.1')])
                result=await asyncio.wait_for(dispatcher.execute(request),5)
                self.assertEqual(result['status'],'filled')
                self.assertTrue(all(row['deal_id'] for row in result['legs']))
        finally:await other.close()

    async def test_manager_dealer_order_and_final_fill(self):
        await self.transport.prepare(self.leg)
        result=await self.transport.submit(self.leg,'request_001-1')
        self.assertEqual(result.status,'filled')
        request=self.transport.api.sent[0]
        self.assertEqual((request.Action,request.Login,request.VolumeExt,request.Type,request.TypeFill),(200,100,10000000,0,0))
        self.assertEqual(request.Flags,2)
        self.assertFalse(request.Flags&1024)  # Never skip the server margin check.
        self.assertEqual(request.PriceOrder,2000.2)
        self.assertEqual(self.transport.api.pump,768)
        self.assertEqual(request.Comment,broker_comment('request_001-1'))
        self.assertLessEqual(len(request.Comment),31)
        self.assertEqual(self.transport.sinks,[])

    async def test_invalid_steps_permissions_and_stale_quotes_send_nothing(self):
        for patch in ({'lots':'0.015'},{'lots':'101'}):
            with self.assertRaises(ValueError):await self.transport.prepare(TradeLeg.model_validate({**self.leg.model_dump(),**patch}))
        self.transport.api.rights=5
        self.transport.metadata.clear()
        with self.assertRaises(ValueError):await self.transport.prepare(self.leg)
        self.transport.api.rights=1;self.transport.api.stale=True
        with self.assertRaises(ValueError):await self.transport.prepare(self.leg)
        self.assertEqual(self.transport.api.sent,[])

    async def test_ioc_only_symbol_uses_its_supported_policy(self):
        self.transport.api.spec.FillFlags=2
        await self.transport.prepare(self.leg)
        result=await self.transport.submit(self.leg,'request_ioc-1')
        self.assertEqual(result.status,'filled')
        self.assertEqual(self.transport.api.sent[0].TypeFill,1)

    async def test_quote_can_expire_or_jump_after_preflight_without_being_sent(self):
        await self.transport.prepare(self.leg)
        self.transport.api.stale=True
        report=await self.transport.submit(self.leg,'stale_after_preflight')
        self.assertEqual((report.status,report.sent,report.filled_lots),('rejected',False,'0'))
        self.transport.api.stale=False
        await self.transport.prepare(self.leg)
        self.transport.api.TickLast=lambda *args:[NS(bid=2001.,ask=2001.2,datetime_msc=self.transport.api.timestamp())]
        report=await self.transport.submit(self.leg,'jump_after_preflight')
        self.assertEqual((report.status,report.sent),('rejected',False))
        self.assertIn('deviation',report.message)
        self.assertEqual(self.transport.api.sent,[])

    async def test_bulk_snapshot_refreshes_only_owned_remaining_volume_and_distinguishes_rpc_failure(self):
        api=self.transport.api
        position=NS(Position=987,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=5000000)
        api.PositionRequestByTickets=lambda ids:[position]
        close=self.leg.model_copy(update={'position_id':'987'})
        refreshed=await self.transport.refresh_close(close)
        self.assertEqual(refreshed.lots,Decimal('.05'))
        self.assertEqual(refreshed.position_id,'987');self.assertEqual(refreshed.side,close.side)
        position.VolumeExt=20000000
        with self.assertRaisesRegex(ValueError,'increased'):await self.transport.refresh_close(close)
        position.VolumeExt=5000000;position.Login=200
        with self.assertRaisesRegex(ValueError,'ownership'):await self.transport.refresh_close(close)
        api.PositionRequestByTickets=lambda ids:[]
        self.assertIsNone(await self.transport.refresh_close(close))
        api.PositionRequestByTickets=lambda ids:None
        with self.assertRaisesRegex(ValueError,'unavailable'):await self.transport.refresh_close(close)
        self.assertEqual(api.sent,[])

    async def test_close_fill_never_implies_zero_remaining_position(self):
        from router.dual_trade import OrderAck
        leg=self.leg.model_copy(update={'position_id':'987'})
        ack=OrderAck(status='filled',order_id='123',deal_id='456',filled_lots=str(leg.lots))
        self.transport.api.PositionRequestByTickets=lambda ids:[NS(Position=987,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=5000000)]
        report=self.transport._verify_close(leg,ack)
        self.assertEqual(report.status,'partial');self.assertFalse(report.close_verified)
        self.assertEqual(report.remaining_lots,'0.05');self.assertEqual(report.execution_status,'filled')
        self.transport.api.PositionRequestByTickets=lambda ids:None
        self.assertEqual(self.transport._verify_close(leg,ack).status,'unknown')
        self.transport.api.PositionRequestByTickets=lambda ids:[]
        report=self.transport._verify_close(leg,ack)
        self.assertEqual(report.status,'filled');self.assertTrue(report.close_verified)
        self.assertEqual(report.remaining_lots,'0');self.assertEqual(self.transport.api.sent,[])

    async def test_owner_thread_rechecks_controls_immediately_before_dispatch(self):
        await self.transport.prepare(self.leg)
        self.transport.can_dispatch=lambda:False
        report=await self.transport.submit(self.leg,'owner_stop_race_001')
        self.assertEqual(report.status,'rejected');self.assertFalse(report.sent)
        self.assertEqual(self.transport.api.sent,[])

    async def test_owner_thread_fences_stop_rearm_generation_changes(self):
        version=[1];self.transport.control_version=lambda:version[0]
        await self.transport.prepare(self.leg)
        version[0]+=1
        report=await self.transport.submit(self.leg,'owner_rearm_race_001')
        self.assertEqual(report.status,'rejected');self.assertFalse(report.sent)
        self.assertEqual(self.transport.api.sent,[])

    async def test_ticket_close_checks_position_and_uses_close_flag(self):
        position=NS(Position=987,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=10000000)
        self.transport.api.PositionRequestByTickets=lambda ids:[position]
        close=self.leg.model_copy(update={'position_id':'987'})
        await self.transport.prepare(close)
        await self.transport.validate_prepared(close)
        request=self.transport.prepared[1]
        self.assertEqual(request.Position,987)
        self.assertEqual(request.Flags,3)
        self.assertEqual(request.Type,0)
        self.assertFalse(request.Flags&1024)
        position.VolumeExt=5000000
        with self.assertRaisesRegex(ValueError,'changed'):
            await self.transport.validate_prepared(close)
        self.assertEqual(self.transport.api.sent,[])

    async def test_close_refreshes_quote_after_ticket_check_but_keeps_final_deviation_guard(self):
        position=NS(Position=987,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=10000000)
        self.transport.api.PositionRequestByTickets=lambda ids:[position]
        close=self.leg.model_copy(update={'position_id':'987'})
        await self.transport.prepare(close)
        leg,request,stamp=self.transport.prepared
        self.transport.prepared=(leg,request,stamp-1.5)
        self.transport.api.TickLast=lambda *args:[NS(bid=2001.,ask=2001.2,datetime_msc=self.transport.api.timestamp())]
        await self.transport.validate_prepared(close)
        self.assertEqual(self.transport.prepared[1].PriceOrder,2001.2)
        self.transport.api.TickLast=lambda *args:[NS(bid=2002.,ask=2002.2,datetime_msc=self.transport.api.timestamp())]
        report=await self.transport.submit(close,'close_late_move_001')
        self.assertEqual((report.status,report.sent),('rejected',False))
        self.assertEqual(self.transport.api.sent,[])

    async def test_close_refresh_never_accepts_stale_quote_or_expired_preparation(self):
        self.transport.api.PositionRequestByTickets=lambda ids:[NS(Position=987,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=10000000)]
        close=self.leg.model_copy(update={'position_id':'987'})
        await self.transport.prepare(close)
        self.transport.api.stale=True
        with self.assertRaisesRegex(ValueError,'stale'):await self.transport.validate_prepared(close)
        self.assertIsNone(self.transport.close_validated)
        self.transport.api.stale=False
        leg,request,stamp=self.transport.prepared
        self.transport.prepared=(leg,request,stamp-6)
        with self.assertRaisesRegex(ValueError,'expired'):await self.transport.validate_prepared(close)
        self.assertEqual(self.transport.api.sent,[])

    async def test_close_refuses_wrong_account_and_open_direction(self):
        position=NS(Position=987,Login=200,Symbol='XAUUSD',Action=1,VolumeExt=10000000)
        self.transport.api.PositionRequestByTickets=lambda ids:[position]
        close=self.leg.model_copy(update={'position_id':'987'})
        await self.transport.prepare(close)
        with self.assertRaises(ValueError):await self.transport.validate_prepared(close)
        position.Login=100;position.Action=0
        await self.transport.prepare(close)
        with self.assertRaises(ValueError):await self.transport.validate_prepared(close)
        self.assertEqual(self.transport.api.sent,[])

    async def test_unsupported_fill_policy_sends_nothing(self):
        self.transport.api.spec.FillFlags=0
        with self.assertRaisesRegex(ValueError,'FOK or IOC'):await self.transport.prepare(self.leg)
        self.assertEqual(self.transport.api.sent,[])

    async def test_absent_and_incomplete_broker_history_remain_unknown(self):
        api=self.transport.api
        api.HistoryRequest=lambda *args:[]
        api.DealRequest=lambda *args:[]
        report=await self.transport.reconcile(self.leg,'request_001-1',time.time()-10)
        self.assertEqual(report.status,'unknown')

        order=NS(Comment=broker_comment('request_001-1'),Login=100,Symbol='XAUUSD',Type=0,
                 Order=123,VolumeInitialExt=10000000,VolumeCurrentExt=0,State=4)
        api.HistoryRequest=lambda *args:[order]
        report=await self.transport.reconcile(self.leg,'request_001-1',time.time()-10)
        self.assertEqual(report.status,'unknown')

    async def test_request_cache_requires_exact_identity_for_rejection(self):
        api=self.transport.api
        api.HistoryRequest=lambda *args:[]
        api.DealRequest=lambda *args:[]
        row=NS(Comment=broker_comment('request_001-1'),Login=100,Symbol='XAUUSD',Type=0,
               VolumeExt=10000000,ResultRetcode=10013,ResultDeal=0)
        api.RequestGetAll=lambda:[row]
        report=await self.transport.reconcile(self.leg,'request_001-1',time.time()-10)
        self.assertEqual((report.status,report.retcode),('rejected',10013))
        row.Comment='unrelated'
        report=await self.transport.reconcile(self.leg,'request_001-1',time.time()-10)
        self.assertEqual(report.status,'unknown')

    async def test_history_search_covers_broker_clock_and_recovers_real_tickets(self):
        api=self.transport.api
        self.transport.clock=None
        server=time.time()+7200
        api.TimeServerRequest=lambda:int(server*1000)
        order=NS(Comment=broker_comment('clock_request-1'),Login=100,Symbol='XAUUSD',Type=0,
                 Order=123,VolumeInitialExt=10000000,VolumeCurrentExt=0,State=4)
        deal=NS(Order=123,Deal=456,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,Price=2000)
        def history(login,begin,end):
            self.assertLess(begin.timestamp(),server-5)
            self.assertGreater(end.timestamp(),server)
            return [order]
        api.HistoryRequest=history
        api.DealRequest=lambda *args:[deal]
        report=await self.transport.reconcile(self.leg,'clock_request-1',time.time()-10)
        self.assertEqual((report.status,report.order_id,report.deal_id),('filled','123','456'))

    async def test_done_confirmation_uses_exact_deals_without_extra_requests(self):
        api=self.transport.api
        identity='fast-confirm-1'
        deal=NS(Comment=broker_comment(identity),Order=123,Deal=456,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=10000000,Price=2000)
        api.DealRequest=lambda *args:[deal]
        def unexpected(*args):raise AssertionError('Unnecessary remote lookup')
        api.HistoryRequest=unexpected;api.RequestGetAll=unexpected;api.TimeServerRequest=unexpected
        report=await self.transport._run(self.transport._reconcile,self.leg,identity,time.time()-1,True)
        self.assertEqual((report.status,report.order_id,report.deal_id),('filled','123','456'))
        api.HistoryRequest=lambda *args:[]
        deal.Comment='unrelated'
        report=await self.transport._run(self.transport._reconcile,self.leg,identity,time.time()-1,True)
        self.assertEqual(report.status,'unknown')

    async def test_incomplete_done_answer_does_not_hide_final_ticket_result(self):
        sink=DealerResult(asyncio.get_running_loop(),1000000)
        sink.OnDealerAnswer(NS(Retcode=10009,VolumeExt=1000000,OrderID=0,DealID=0,Price=2000))
        await asyncio.sleep(0)
        self.assertFalse(sink.future.done())
        sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=1000000,ResultOrder=123,ResultDeal=456,ResultPrice=2000))
        self.assertEqual((await sink.future).status,'filled')

    async def test_partial_and_timeout_are_never_full_fills(self):
        sink=DealerResult(asyncio.get_running_loop(),10000000)
        sink.OnDealerResult(NS(ResultRetcode=10010,ResultVolumeExt=5000000,ResultOrder=1,ResultDeal=2,ResultPrice=2000))
        self.assertEqual((await sink.future).status,'partial')
        sink=DealerResult(asyncio.get_running_loop(),10000000)
        sink.OnDealerResult(NS(ResultRetcode=10012,ResultVolumeExt=0,ResultOrder=0,ResultDeal=0,ResultPrice=0))
        self.assertEqual((await sink.future).status,'unknown')

    async def test_native_confirmation_rejection_does_not_echo_requested_fill(self):
        sink=DealerResult(asyncio.get_running_loop(),1000000)
        sink.OnDealerAnswer(NS(Retcode=10002))
        self.assertFalse(sink.future.done())
        sink.OnDealerResult(NS(Retcode=10013,VolumeExt=1000000,OrderID=0,DealID=0,Price=0))
        ack=await sink.future
        self.assertEqual((ack.status,ack.retcode,ack.filled_lots),('rejected',10013,'0'))

    async def test_native_confirmation_final_answer_and_conflicting_rejection(self):
        sink=DealerResult(asyncio.get_running_loop(),1000000)
        sink.OnDealerAnswer(NS(Retcode=10009,VolumeExt=1000000,OrderID=123,DealID=456,Price=2000))
        self.assertEqual((await sink.future).status,'filled')
        sink=DealerResult(asyncio.get_running_loop(),1000000)
        sink.OnDealerResult(NS(Retcode=10013,VolumeExt=1000000,OrderID=123,DealID=456,Price=2000))
        self.assertEqual((await sink.future).status,'unknown')

    async def test_same_mt5_login_cannot_use_both_connection_slots(self):
        with self.assertRaises(ValueError):
            TradePair(request_id='request_001',legs=[self.leg,self.leg.model_copy(update={'connection':'mt5-2','account':'0100'})])
