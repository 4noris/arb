"""Persistent Manager dealer execution sessions, one owner thread per account.

This route is direct Manager execution, not a terminal/Bridge client route.
No dealer queue is started and margin-check bypass is never requested.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal,localcontext,ROUND_FLOOR,ROUND_CEILING
import hashlib
import importlib
import math
import threading
import time

from router.dual_trade import OrderAck


def broker_comment(identity):
    return 'DT-' + hashlib.sha256(identity.encode()).hexdigest()[:24]


class NotSent(ValueError):
    """Local validation rejected the request before DealerSend was invoked."""


def average_fill(deals,volume):
    with localcontext() as context:
        context.prec=80
        return sum(Decimal(str(deal.Price))*int(deal.VolumeExt) for deal in deals)/volume if volume else None


class DealerResult:
    def __init__(self, loop, expected_volume,pending=False):
        self.loop, self.expected_volume = loop, expected_volume
        self.pending=pending
        self.future = loop.create_future()

    def OnDealerAnswer(self, *args):
        for result in args:
            # An answer may say DONE before the result reports deal tickets.
            if not self.pending and int(getattr(result,'Retcode',getattr(result,'ResultRetcode',0))) in (10009,10010) and not getattr(result,'DealID',getattr(result,'ResultDeal',0)):
                continue
            self.OnDealerResult(result)

    def OnDealerResult(self, result):
        try:
            confirmation=hasattr(result,'Retcode') and not hasattr(result,'ResultRetcode')
            code = int(result.Retcode if confirmation else result.ResultRetcode)
            ticket=getattr(result,'OrderID' if confirmation else 'ResultOrder',0)
            if self.pending and code in (10008,10009) and ticket and not getattr(result,'DealID' if confirmation else 'ResultDeal',0):
                self.loop.call_soon_threadsafe(self._finish,OrderAck(status='placed',order_id=str(ticket),retcode=code,filled_lots='0',ack_received_ns=time.perf_counter_ns()))
                return
            if code in (10001,10002,10003,10008):
                return  # Queue admission/progress is not execution.
            volume = int(result.VolumeExt if confirmation else result.ResultVolumeExt)
            order = getattr(result,'OrderID' if confirmation else 'ResultOrder',0)
            deal = getattr(result,'DealID' if confirmation else 'ResultDeal',0)
            price = getattr(result,'Price' if confirmation else 'ResultPrice',0)
            try:valid_price=math.isfinite(float(price)) and float(price)>0
            except (TypeError,ValueError,OverflowError):valid_price=False
            status = 'unknown'
            if code == 10009 and volume == self.expected_volume and order and deal and valid_price:
                status = 'filled'
            elif deal and 0 < volume < self.expected_volume and code in (10009,10010) and valid_price:
                status = 'partial'
            elif code in {10004,10006,10007,10013,10014,10015,10016,10017,10018,
                          10019,10020,10021,10022,10024,10026,10027,10030,10032,
                          10033,10034,10035,10040,10042,10043,10044,10045,10046}:
                status = 'rejected'
                # MTConfirm may echo requested volume on a rejection.
                if deal:
                    status = 'unknown'
                else:
                    volume = 0
            ack = OrderAck(status=status, order_id=str(order or '') or None,
                           deal_id=str(deal or '') or None, retcode=code,
                           filled_lots=str(Decimal(volume) / 100000000),
                           fill_price=str(price),message=({10013:'Invalid request',10014:'Invalid volume',10017:'Trading disabled',10030:'Invalid filling policy',10015:'Invalid price',10016:'Invalid stops',10019:'Not enough margin',10018:'Market closed',10006:'Broker rejected the request'}.get(code) if status=='rejected' else None))
            self.loop.call_soon_threadsafe(self._finish, ack.model_copy(update={'ack_received_ns':time.perf_counter_ns()}))
        except (AttributeError, TypeError, ValueError, RuntimeError):
            # An undecodable callback must never become a successful fill.
            pass

    def _finish(self, ack):
        if not self.future.done():
            self.future.set_result(ack)


class CancelResult:
    def __init__(self,loop):self.loop=loop;self.future=loop.create_future()
    def OnDealerAnswer(self,*rows):
        for row in rows:self.OnDealerResult(row)
    def OnDealerResult(self,row):
        try:code=int(getattr(row,'ResultRetcode',getattr(row,'Retcode',0)))
        except (TypeError,ValueError):return
        if code in (0,10001,10002,10003,10008):return
        def finish():
            if not self.future.done():self.future.set_result(dict(status='acknowledged' if code==10009 else 'rejected',retcode=code))
        try:self.loop.call_soon_threadsafe(finish)
        except RuntimeError:pass


class MT5TradeTransport:
    def __init__(self, settings, name, module=None,metadata_source=None,read_only=False):
        self.settings, self.name, self.module = settings, name, module
        self.metadata_source=metadata_source
        self.read_only=read_only
        self.owner = ThreadPoolExecutor(max_workers=1, thread_name_prefix=name)
        self.api = None
        self.version = None
        self.prepared = None
        self.prepared_control_version=None
        self.close_validated=None
        self.quote_guard=None
        self.sinks = []  # Keep SDK callbacks alive, including uncertain sends.
        self.pending_sinks={}
        self.lock = threading.Lock()
        self.health = {'status':'disconnected','error':None}
        self.clock = None
        self.execution_gate=None
        self.can_dispatch=lambda:True
        self.control_version=lambda:None
        self.prepared_control_version=None
        self.metadata = {}
        self.selected = set()

    def state(self):
        with self.lock:
            health=dict(self.health)
            if health['status']=='connected' and time.monotonic()-health.get('updated_at',0)>15:
                health.update(status='disconnected',error='MT5 trading heartbeat expired')
            return health

    def _status(self, status, error=None):
        with self.lock:
            self.health = {'status':status,'error':error,'updated_at':time.monotonic()}

    async def _run(self, function, *args):
        return await asyncio.get_running_loop().run_in_executor(self.owner, function, *args)

    def _disconnect(self):
        self.prepared = None
        self.close_validated=None
        self.quote_guard=None
        if self.api:
            try:
                self.api.Disconnect()
            except Exception:
                pass
        self.api = None
        self.clock = None
        self.metadata.clear()
        self.selected.clear()
        self.sinks.clear()
        self.pending_sinks.clear()

    def _connect(self):
        cfg = self.settings.credentials('mt5')
        version = (cfg.get('server'), cfg.get('login'), cfg.get('password'))
        if self.api and version == self.version:
            return
        self._disconnect()
        if not all(version):
            raise ValueError('Configure the MT5 Manager connection first')
        self.module = self.module or importlib.import_module('MT5Manager')
        api = self.module.ManagerAPI()
        try:
            modes=self.module.ManagerAPI.EnPumpModes
            pump=int(modes.PUMP_MODE_SYMBOLS)|int(modes.PUMP_MODE_GROUPS)
            if self.read_only:pump=0
            if api.Connect(version[0], int(version[1]), version[2],pump,5000) is not True:
                raise ValueError('MT5 trading connection was refused')
            manager = api.ManagerCurrent()
            if manager is None or not manager.Right(self.module.MTConManager.EnManagerRights.RIGHT_TRADES_DEALER):
                raise ValueError('MT5 Manager does not have trading dealer permission')
        except Exception:
            api.Disconnect()
            raise
        self.api, self.version = api, version
        self._status('connected')

    def _heartbeat(self):
        try:
            self._connect()
            started = time.perf_counter()
            stamp = self.api.TimeServerRequest()
            ended = time.perf_counter()
            if isinstance(stamp,bool) or not isinstance(stamp,int) or not 10**12 <= stamp < 10**14 or ended-started > 2:
                raise ValueError('MT5 trading clock is unavailable')
            self.clock = (stamp, (started+ended)/2,(ended-started)*500+1)
            self._status('connected')
        except Exception:
            self._disconnect()
            self._status('disconnected','MT5 trading connection or permissions unavailable')

    async def heartbeat(self):
        await self._run(self._heartbeat)

    async def close(self):
        await self._run(self._disconnect)
        self.owner.shutdown(wait=False)

    def _prepare(self, leg):
        self.prepared=None;self.close_validated=None;self.quote_guard=None
        self._connect()
        self.prepared_control_version=self.control_version()
        if len(self.sinks)>=256:
            raise ValueError('Trading callback cleanup requires reconnect before more orders')
        if not leg.account.isascii() or not leg.account.isdecimal() or not 0 < int(leg.account) < 2**64:
            raise ValueError('Use a positive MT5 account login')
        key=(int(leg.account),leg.symbol)
        warmed=self.metadata_source(int(leg.account),leg.symbol,self.version) if self.metadata_source else None
        cached=warmed or self.metadata.get(key)
        if cached and time.monotonic()-cached[0]<5:
            _,user,spec=cached
        else:
            user=self.api.UserRequest(int(leg.account))
            if user is None or user is False or int(user.Login)!=int(leg.account):
                raise ValueError('MT5 trading account is unavailable')
            spec=self.api.SymbolRequest(leg.symbol,user.Group)
            self.metadata[key]=(time.monotonic(),user,spec)
        if user is None or user is False or int(user.Login) != int(leg.account):
            raise ValueError('MT5 trading account is unavailable')
        rights = int(user.Rights)
        if not rights & 1 or rights & (4 | 8 | 512):
            raise ValueError('Trading is disabled for the MT5 account')
        if spec is None or spec is False or spec.Symbol != leg.symbol:
            raise ValueError('Symbol is unavailable for this MT5 account group')
        mode = int(spec.TradeMode)
        if (mode not in (1,2,3,4) if leg.position_id else
            mode not in (1,2,4) or (mode == 1 and leg.side != 'buy') or (mode == 2 and leg.side != 'sell')):
            raise ValueError('Symbol does not allow the selected trade direction')
        volume = leg.lots * 100000000
        minimum, maximum, step = (int(spec.VolumeMinExt), int(spec.VolumeMaxExt), int(spec.VolumeStepExt))
        if volume != volume.to_integral_value() or step <= 0 or not minimum <= volume <= maximum or int(volume) % step:
            raise ValueError('Lots must match the symbol volume minimum, maximum and step')
        filling=self.module.MTOrder.EnOrderFilling
        if leg.order_type=='limit':fill_policy=filling.ORDER_FILL_RETURN
        elif int(spec.FillFlags)&1:fill_policy=filling.ORDER_FILL_FOK
        elif int(spec.FillFlags)&2:fill_policy=filling.ORDER_FILL_IOC
        else:raise ValueError('Symbol must support FOK or IOC for this paired-order route')
        if int(spec.ExecMode) not in (1,2):
            raise ValueError('This route supports MT5 Instant and Market execution symbols')
        if leg.symbol not in self.selected:
            if self.api.SelectedAdd(leg.symbol) is not True:
                raise ValueError('MT5 symbol selection failed')
            self.selected.add(leg.symbol)
        # Clock synchronization can take a network round trip. Read the tick
        # afterwards so validation uses the newest available observation.
        if not self.clock or time.perf_counter()-self.clock[1] > 15:
            self._heartbeat()
        def latest_quote():
            raw=self.api.TickLast(leg.symbol,user.Group) if self.api else None
            rows=raw if isinstance(raw,(list,tuple)) else [raw]
            return next((row for row in reversed(rows) if hasattr(row,'bid') and hasattr(row,'ask')),None)
        quote=latest_quote()
        if not self.api or not self.clock or quote is None:
            raise ValueError('A fresh MT5 quote is required')
        age=self.clock[0]+(time.perf_counter()-self.clock[1])*1000-int(quote.datetime_msc)
        uncertainty=self.clock[2]
        # Refresh time calibration once before refusing a delayed observation.
        # This is a read-only preflight, never a repeat order submission.
        if age < -uncertainty or age+uncertainty>2000:
            self._heartbeat();quote=latest_quote()
            if not self.api or not self.clock or quote is None:raise ValueError('A fresh MT5 quote is required')
            age=self.clock[0]+(time.perf_counter()-self.clock[1])*1000-int(quote.datetime_msc)
            uncertainty=self.clock[2]
        if not all(math.isfinite(value) for value in (quote.bid,quote.ask)) or not 0<quote.bid<=quote.ask:
            raise ValueError(f'{leg.symbol}: MT5 quote is invalid or crossed')
        if age < -uncertainty:
            raise ValueError(f'{leg.symbol}: MT5 quote clock is not aligned (age {age:.0f} ms, uncertainty {uncertainty:.0f} ms)')
        if age+uncertainty>2000:
            raise ValueError(f'{leg.symbol}: MT5 quote is stale (age {age:.0f} ms + clock uncertainty {uncertainty:.0f} ms exceeds 2000 ms)')
        request = self.module.MTRequest(self.api)
        request.Action = int(self.module.MTRequest.EnTradeActions.TA_DEALER_POS_EXECUTE)
        request.Flags = int(self.module.MTRequest.EnTradeActionFlags.TA_FLAG_MARKET) if int(spec.ExecMode)==2 else 0
        request.Login = int(leg.account)
        request.SourceLogin = int(self.version[1])
        request.Symbol = leg.symbol
        request.Type = int(self.module.MTOrder.EnOrderType.OP_BUY if leg.side=='buy' else self.module.MTOrder.EnOrderType.OP_SELL)
        if leg.order_type=='limit':
            if not int(getattr(spec,'OrderFlags',0))&2:raise ValueError('Symbol does not support limit orders')
            if not int(getattr(spec,'ExpirFlags',1))&1:raise ValueError('Symbol does not support GTC limit orders')
            request.Action=int(self.module.MTRequest.EnTradeActions.TA_DEALER_ORD_PENDING)
            request.Type=int(self.module.MTOrder.EnOrderType.OP_BUY_LIMIT if leg.side=='buy' else self.module.MTOrder.EnOrderType.OP_SELL_LIMIT)
            request.Flags=0
            request.TypeTime=0  # GTC, with expiry rules enforced by the broker.
        request.TypeFill = int(fill_policy)
        request.VolumeExt = int(volume)
        request.PriceOrder = float(quote.ask if leg.side=='buy' else quote.bid)
        request.PriceDeviation = leg.deviation_points
        request.Digits = int(spec.Digits)
        if leg.position_id:
            request.Position = int(leg.position_id)
            request.Flags |= 1  # TA_FLAG_CLOSE: target the ticket, never open a hedge.
        self.close_validated=None
        self.prepared = (leg, request, time.monotonic())
        point=Decimal(str(getattr(spec,'Point',10**-int(spec.Digits))))
        if not point.is_finite() or point<=0:raise ValueError('Symbol point size is invalid')
        self.quote_guard={'group':user.Group,'anchor':Decimal(str(request.PriceOrder)),'point':point}
        if leg.order_type=='limit':
            tick=Decimal(str(getattr(spec,'TickSize',0)))
            self.quote_guard.update(tick=tick if tick>0 else point,stops=int(getattr(spec,'StopsLevel',0)))
            request.PriceOrder=self._validate_limit_price(leg,quote)
        contract=Decimal(str(getattr(spec,'ContractSize',0)))
        self._status('connected')
        return {'contract_size':str(contract) if contract.is_finite() and contract>0 else None,
                'base_currency':getattr(spec,'CurrencyBase',None),'profit_currency':getattr(spec,'CurrencyProfit',None),
                **({'limit_price':str(self.quote_guard['limit_price'])} if leg.order_type=='limit' else {})}

    async def refresh_close(self,leg):
        return await self._exclusive_run(self._refresh_close,leg)

    def _refresh_close(self,leg):
        from router.hedge_pnl import request_rows
        if not leg.position_id:raise ValueError('A close ticket is required')
        self._connect()
        rows=request_rows(self.api.PositionRequestByTickets([int(leg.position_id)]),self.module,'MT5 close snapshot')
        if not rows:return None
        if len(rows)!=1:raise ValueError('Ambiguous close ticket snapshot')
        p=rows[0]
        if (int(p.Position)!=int(leg.position_id) or int(p.Login)!=int(leg.account) or p.Symbol!=leg.symbol
            or int(p.Action)!=(1 if leg.side=='buy' else 0)):
            raise ValueError('Close ticket ownership or direction changed')
        current=Decimal(p.VolumeExt)/100000000
        if current<=0 or current>leg.lots:raise ValueError('Close volume increased or is invalid; refresh positions')
        return leg.model_copy(update={'lots':current})

    def _verify_close(self,leg,report):
        """A full-fill callback is execution evidence, not an empty-position snapshot."""
        try:
            remaining=self._refresh_close(leg)
        except Exception as error:
            return report.model_copy(update={'status':'unknown','execution_status':report.status,'close_verified':None,
                'message':'Close fill received; position verification unavailable: '+str(error)})
        if remaining is not None:
            return report.model_copy(update={'status':'partial','execution_status':report.status,'close_verified':False,
                'remaining_lots':str(remaining.lots),'message':'Close fill received but the ticket still has '+str(remaining.lots)+' lots; reconcile before retrying'})
        return report.model_copy(update={'close_verified':True,'remaining_lots':'0','execution_status':report.status})

    def _validate_close_position(self,leg):
        from router.hedge_pnl import request_rows
        rows=request_rows(self.api.PositionRequestByTickets([int(leg.position_id)]),self.module,'MT5 position')
        if len(rows)!=1:
            raise ValueError('Position is no longer open')
        position=rows[0]
        if (int(position.Position)!=int(leg.position_id) or int(position.Login)!=int(leg.account)
            or position.Symbol!=leg.symbol or int(position.VolumeExt)!=int(leg.lots*100000000)
            or int(position.Action)!=(1 if leg.side=='buy' else 0)):
            raise ValueError('Position changed; refresh before closing')

    async def prepare(self, leg):
        return await self._run(self._prepare, leg)

    def _validate_prepared(self,leg):
        self.close_validated=None
        if not self.prepared or self.prepared[0]!=leg or time.monotonic()-self.prepared[2]>5:
            raise ValueError('Trade preparation expired; neither order should be sent')
        if leg.position_id:
            self._validate_close_position(leg)
        price=self._validate_quote(leg,refresh_close_anchor=bool(leg.position_id))
        self.prepared[1].PriceOrder=price
        self.prepared=(leg,self.prepared[1],time.monotonic())
        if leg.position_id:self.close_validated=(leg,time.perf_counter())

    def _validate_quote(self,leg,refresh_close_anchor=False):
        if not self.quote_guard or not self.clock:raise NotSent('Quote validation is unavailable')
        raw=self.api.TickLast(leg.symbol,self.quote_guard['group'])
        rows=raw if isinstance(raw,(list,tuple)) else [raw]
        quote=next((row for row in reversed(rows) if hasattr(row,'bid') and hasattr(row,'ask')),None)
        if quote is None:raise NotSent('Quote is unavailable before dispatch')
        age=self.clock[0]+(time.perf_counter()-self.clock[1])*1000-int(quote.datetime_msc)
        uncertainty=self.clock[2]
        if time.perf_counter()-self.clock[1]>15 or not -uncertainty<=age or age+uncertainty>2000 or not all(math.isfinite(v) for v in (quote.bid,quote.ask)) or not 0<quote.bid<=quote.ask:
            raise NotSent('Quote became stale or invalid before dispatch')
        if leg.order_type=='limit':return self._validate_limit_price(leg,quote)
        price=Decimal(str(quote.ask if leg.side=='buy' else quote.bid))
        if refresh_close_anchor and leg.position_id:self.quote_guard['anchor']=price
        if abs(price-self.quote_guard['anchor'])>Decimal(leg.deviation_points)*self.quote_guard['point']:
            raise NotSent('Quote moved beyond allowed deviation before dispatch')
        return float(price)

    def _validate_limit_price(self,leg,quote):
        tick=self.quote_guard['tick'];distance=self.quote_guard['point']*self.quote_guard['stops']
        with localcontext() as context:
            context.prec=80
            if not tick.is_finite() or tick<=0:raise NotSent('Symbol price tick is invalid')
            price=leg.limit_price if leg.limit_price is not None else self.quote_guard.get('limit_price')
            if price is None:
                # Select a passive price outside the spread, with additional
                # room for movement while the broker processes the request.
                market=Decimal(str(quote.bid if leg.side=='buy' else quote.ask))
                offset=max(tick,distance)+Decimal(leg.deviation_points)*self.quote_guard['point']
                target=market-offset if leg.side=='buy' else market+offset
                price=(target/tick).to_integral_value(rounding=ROUND_FLOOR if leg.side=='buy' else ROUND_CEILING)*tick
            if price<=0:raise NotSent('A positive limit price could not be selected')
            if not tick.is_finite() or tick<=0 or price%tick!=0:raise NotSent('Limit price must match the symbol price tick')
        market=Decimal(str(quote.ask if leg.side=='buy' else quote.bid))
        gap=market-price if leg.side=='buy' else price-market
        if gap<=0 or gap<distance:raise NotSent('Buy limit must be below Ask; sell limit above Bid, respecting the minimum stop distance')
        if leg.limit_price is None:
            passive_gap=Decimal(str(quote.bid))-price if leg.side=='buy' else price-Decimal(str(quote.ask))
            if passive_gap<max(tick,distance):raise NotSent('Market moved too close to the automatic limit price; neither price is chased')
        self.quote_guard['limit_price']=price
        return float(price)

    async def validate_prepared(self,leg):
        await self._run(self._validate_prepared,leg)

    def _submit(self, leg, identity, sink):
        if self.read_only:raise NotSent('Read-only reconciliation session cannot send orders')
        try:
            if not self.can_dispatch() or self.prepared_control_version!=self.control_version():raise NotSent('Trading controls changed before dispatch')
        except NotSent:raise
        except Exception as error:raise NotSent('Trading controls unavailable before dispatch') from error
        cfg=self.settings.credentials('mt5')
        if self.version != (cfg.get('server'),cfg.get('login'),cfg.get('password')):
            raise NotSent('MT5 connection settings changed before dispatch')
        if not self.prepared or self.prepared[0] != leg or time.monotonic()-self.prepared[2] > 1:
            raise NotSent('Trade preparation expired before dispatch')
        request = self.prepared[1]
        if leg.position_id and (not self.close_validated or self.close_validated[0]!=leg or time.perf_counter()-self.close_validated[1]>1):
            raise NotSent('Close position validation is required before dispatch')
        try:request.PriceOrder=self._validate_quote(leg)
        except NotSent:raise
        except Exception as error:raise NotSent('Quote check failed before dispatch') from error
        self.prepared = None
        request.Comment = broker_comment(identity)
        self.sinks.append(sink)
        self.pending_sinks[identity]=sink
        started = time.perf_counter_ns()
        outcome = self.api.DealerSend(request, sink)
        sdk_call_us=(time.perf_counter_ns()-started)/1000
        # The return value only admits the request; final status comes via callback.
        if outcome is False or outcome is None:
            return started, False,sdk_call_us,request.PriceOrder
        return started, True,sdk_call_us,request.PriceOrder

    async def dispatch(self, leg, client_order_id):
        created_at=time.time()
        sink = DealerResult(asyncio.get_running_loop(), int(leg.lots*100000000),pending=leg.order_type=='limit')
        try:started, submitted,sdk_call_us,selected_price = await self._run(self._submit, leg, client_order_id, sink)
        except NotSent as error:
            return asyncio.create_task(self._immediate(OrderAck(status='rejected',filled_lots='0',sent=False,message='Not sent: '+str(error))))
        if not submitted:
            return asyncio.create_task(self._immediate(OrderAck(status='unknown',send_started_ns=started,sdk_call_us=sdk_call_us,sent=True)))
        proof_leg=leg.model_copy(update={'limit_price':Decimal(str(selected_price))}) if leg.order_type=='limit' else leg
        return asyncio.create_task(self._finish_submission(proof_leg,client_order_id,created_at,sink,started,sdk_call_us))

    async def _immediate(self,ack):return ack

    async def submit(self,leg,client_order_id):
        return await (await self.dispatch(leg,client_order_id))

    async def _finish_submission(self,leg,client_order_id,created_at,sink,started,sdk_call_us):
        try:
            ack = await asyncio.wait_for(asyncio.shield(sink.future), 10)
            if ack.status=='placed':
                try:
                    confirmed=await self._exclusive_run(self._confirm_limit,leg,client_order_id,ack.order_id)
                    if not confirmed:
                        report=await self._exclusive_run(self._reconcile,leg,client_order_id,created_at)
                        ack=report.model_copy(update={'ack_received_ns':ack.ack_received_ns})
                except Exception:ack=ack.model_copy(update={'status':'unknown'})
            if ack.status=='unknown' and ack.retcode in (10009,10010):
                try:
                    terminal_done=ack.retcode==10009 and Decimal(ack.filled_lots or '0')==leg.lots
                    report=await self._exclusive_run(self._reconcile,leg,client_order_id,created_at,terminal_done)
                    if report.status!='unknown':ack=report.model_copy(update={'ack_received_ns':ack.ack_received_ns})
                except Exception:pass
            if leg.position_id and ack.status=='filled':
                ack=await self._exclusive_run(self._verify_close,leg,ack)
            if ack.status in ('filled','placed','rejected') or ack.execution_status=='filled':
                await self._exclusive_run(self._release,sink)
            return ack.model_copy(update={'send_started_ns':started,'sdk_call_us':sdk_call_us,'sent':True})
        except asyncio.TimeoutError:
            return OrderAck(status='unknown',send_started_ns=started,sdk_call_us=sdk_call_us,sent=True)

    async def _exclusive_run(self,function,*args):
        # Confirmation RPCs cannot enter between another pair's validation and
        # DealerSend. Waiting for the broker result itself never holds this gate.
        if self.execution_gate:
            gate=self.execution_gate.confirmation() if hasattr(self.execution_gate,'confirmation') else self.execution_gate
            async with gate:return await self._run(function,*args)
        return await self._run(function,*args)

    def _confirm_limit(self,leg,identity,ticket):
        if not ticket:return False
        order=self.api.OrderRequest(int(ticket))
        return bool(order and int(order.Order)==int(ticket) and int(order.Login)==int(leg.account)
                    and order.Symbol==leg.symbol and order.Comment==broker_comment(identity)
                    and int(order.Type)==(2 if leg.side=='buy' else 3) and int(order.State)==1
                    and int(order.VolumeInitialExt)==int(leg.lots*100000000)
                    and int(order.VolumeCurrentExt)==int(leg.lots*100000000)
                    and Decimal(str(order.PriceOrder))==leg.limit_price)

    def _release(self,sink):
        try:
            if self.api and self.api.DealerUnsubscribe(sink) is True:
                self.sinks.remove(sink)
                for identity,retained in tuple(self.pending_sinks.items()):
                    if retained is sink:self.pending_sinks.pop(identity,None)
        except (ValueError,AttributeError):
            pass

    def _history_window(self,created_at):
        from datetime import datetime,timezone
        local_now=time.time()
        server_now=local_now
        # MT5 history timestamps can use the broker's server clock (e.g. UTC+2).
        # Search both clock domains; exact account/comment/order matching still
        # establishes identity, never proximity in time.
        clock_reader=getattr(self.api,'TimeServerRequest',None)
        if self.clock and time.perf_counter()-self.clock[1]<=15:
            server_now=self.clock[0]/1000+(time.perf_counter()-self.clock[1])
        elif callable(clock_reader):
            stamp=clock_reader()
            if isinstance(stamp,int) and not isinstance(stamp,bool) and 10**12<=stamp<10**14:
                server_now=stamp/1000
        offset=server_now-local_now
        begin=datetime.fromtimestamp(min(created_at,created_at+offset)-60,timezone.utc)
        end=datetime.fromtimestamp(max(local_now,server_now)+60,timezone.utc)
        return begin,end

    def _reconcile(self, leg, identity, created_at,terminal_done=False):
        from datetime import datetime, timezone
        self._connect()
        comment=broker_comment(identity)
        expected_type=(2 if leg.side=='buy' else 3) if leg.order_type=='limit' else (0 if leg.side=='buy' else 1)
        if leg.order_type=='limit':
            from router.hedge_pnl import request_rows
            pending=request_rows(self.api.OrderRequestByLogins([int(leg.account)]),self.module,'MT5 pending orders')
            matching=[order for order in pending if order.Comment==comment and int(order.Login)==int(leg.account) and order.Symbol==leg.symbol and int(order.Type)==expected_type]
            if len(matching)==1 and self._confirm_limit(leg,identity,str(matching[0].Order)):
                return OrderAck(status='placed',order_id=str(matching[0].Order),filled_lots='0',retcode=10008)
        # A rejected request need not create an order/deal. Recover its exact
        # result from the server's request cache when available; never match
        # solely by symbol, time or the absence of positions.
        getter=getattr(self.api,'RequestGetAll',None)
        try:requests=getter() if callable(getter) and not terminal_done else None
        except Exception:requests=None
        if isinstance(requests,(list,tuple)):
            matches=[row for row in requests if getattr(row,'Comment',None)==comment
                     and int(getattr(row,'Login',0))==int(leg.account)
                     and getattr(row,'Symbol',None)==leg.symbol
                     and int(getattr(row,'Type',-1))==expected_type
                     and int(getattr(row,'VolumeExt',0))==int(leg.lots*100000000)]
            if len(matches)==1:
                row=matches[0]
                code=int(getattr(row,'ResultRetcode',0))
                if code in {10004,10006,10007,10013,10014,10015,10016,10017,10018,
                            10019,10020,10021,10022,10024,10026,10027,10030,10032,
                            10033,10034,10035,10040,10042,10043,10044,10045,10046} and not getattr(row,'ResultDeal',0):
                    return OrderAck(status='rejected',retcode=code,filled_lots='0')
        begin,end=self._history_window(created_at)
        from router.hedge_pnl import request_rows
        deals=request_rows(self.api.DealRequest(int(leg.account),begin,end),self.module,'MT5 deal history')
        if terminal_done:
            matched=[deal for deal in deals if getattr(deal,'Comment',None)==comment and int(deal.Login)==int(leg.account)
                     and deal.Symbol==leg.symbol and int(deal.Action)==(0 if leg.side=='buy' else 1)
                     and int(deal.VolumeExt)>0 and int(getattr(deal,'Deal',0))>0 and int(deal.Order)>0
                     and (not leg.position_id or int(getattr(deal,'PositionID',0))==int(leg.position_id) and int(getattr(deal,'Entry',0)) in (1,2,3))]
            volume=sum(int(deal.VolumeExt) for deal in matched)
            if volume==int(leg.lots*100000000) and len({int(deal.Order) for deal in matched})==1 and len({int(deal.Deal) for deal in matched})==len(matched):
                average=average_fill(matched,volume)
                if average.is_finite() and average>0:
                    return OrderAck(status='filled',order_id=str(matched[0].Order),deal_id=str(matched[-1].Deal),
                                    retcode=10009,filled_lots=str(Decimal(volume)/100000000),fill_price=str(average))
        orders=request_rows(self.api.HistoryRequest(int(leg.account),begin,end),self.module,'MT5 order history')
        if terminal_done and not deals:
            deals=request_rows(self.api.DealRequest(int(leg.account),begin,end),self.module,'MT5 deal history')
        matches=[order for order in orders if order.Comment==comment and int(order.Login)==int(leg.account)
                 and order.Symbol==leg.symbol and int(order.Type)==expected_type]
        if len(matches)!=1:
            return OrderAck(status='unknown')
        order=matches[0]
        if int(order.VolumeInitialExt)!=int(leg.lots*100000000):
            return OrderAck(status='unknown',order_id=str(order.Order))
        matched=[deal for deal in deals if int(deal.Order)==int(order.Order) and int(deal.Login)==int(leg.account)
                 and deal.Symbol==leg.symbol and int(deal.Action)==(0 if leg.side=='buy' else 1)]
        if (len({int(getattr(deal,'Deal',0)) for deal in matched})!=len(matched)
            or any(int(getattr(deal,'Deal',0))<=0 or int(deal.VolumeExt)<=0 or
                   leg.position_id and (int(getattr(deal,'PositionID',0))!=int(leg.position_id) or int(getattr(deal,'Entry',0)) not in (1,2,3))
                   for deal in matched)):
            return OrderAck(status='unknown',order_id=str(order.Order),message='Deal identity or close target requires reconciliation')
        volume=sum(int(deal.VolumeExt) for deal in matched)
        expected=int(leg.lots*100000000)
        status='unknown'
        remaining=int(order.VolumeCurrentExt)
        if int(order.State)==4 and volume==expected and remaining==0:
            status='filled'
        elif int(order.State) in (2,5,6) and volume==0 and remaining==expected:
            status='rejected'
        elif int(order.State) in (2,5,6) and 0<volume<expected and remaining==expected-volume:
            status='partial'
        average=average_fill(matched,volume)
        if status in ('filled','partial') and (average is None or not average.is_finite() or average<=0):status='unknown'
        return OrderAck(status=status,order_id=str(order.Order),
                        deal_id=str(matched[-1].Deal) if matched and getattr(matched[-1],'Deal',0) else None,
                        retcode=10009 if status=='filled' else 10010 if status=='partial' else None,
                        filled_lots=str(Decimal(volume)/100000000),fill_price=str(average) if average else None)

    async def reconcile(self, leg, identity, created_at):
        report=await self._exclusive_run(self._reconcile,leg,identity,created_at)
        if leg.position_id and report.status=='filled':report=await self._exclusive_run(self._verify_close,leg,report)
        if report.status in ('filled','placed','rejected','partial') or report.execution_status=='filled':
            def cleanup():
                sink=self.pending_sinks.get(identity)
                if sink:self._release(sink)
            await self._exclusive_run(cleanup)
        return report

    async def source_positions(self,sources):
        def read():
            from router.hedge_pnl import request_rows
            self._connect()
            tickets=[int(source['deal_id']) for source in sources]
            deals=request_rows(self.api.DealRequestByTickets(tickets),self.module,'Opening position attribution')
            if len({int(deal.Deal) for deal in deals})!=len(deals):raise ValueError('Duplicate opening attribution deals')
            indexed={str(deal.Deal):deal for deal in deals};proofs=[]
            for source in sources:
                deal=indexed.get(str(source['deal_id']))
                if (deal is not None and int(deal.Order)==int(source['order_id']) and int(deal.Login)==int(source['account'])
                    and deal.Symbol==source['symbol'] and int(deal.Action)==(0 if source['side']=='buy' else 1)
                    and int(deal.Entry)==0 and int(deal.PositionID)>0 and 0<int(deal.VolumeExt)<=int(Decimal(source['lots'])*100000000)):
                    proofs.append(dict(client_id=source['client_id'],ticket=str(deal.PositionID)))
            return proofs
        return await self._exclusive_run(read)

    async def open_tickets(self,tickets):
        def read():
            from router.hedge_pnl import request_rows
            self._connect()
            rows=request_rows(self.api.PositionRequestByTickets([int(ticket) for ticket in tickets]),self.module,'MT5 positions')
            return [{'account':str(p.Login),'ticket':str(p.Position),'symbol':p.Symbol,'lots':str(Decimal(p.VolumeExt)/100000000)} for p in rows]
        return await self._exclusive_run(read)

    async def opening_exposure(self,leg,ack):
        def read():
            from router.hedge_pnl import request_rows
            self._connect()
            if ack['status']=='rejected':return []
            if ack['status']!='filled' or not ack.get('deal_id') or not ack.get('order_id'):
                raise ValueError('Reconcile the pending or uncertain order before checking exposure')
            deals=request_rows(self.api.DealRequestByTickets([int(ack['deal_id'])]),self.module,'MT5 opening deal')
            if len(deals)!=1:raise ValueError('Opening deal proof unavailable')
            deal=deals[0]
            if (int(deal.Deal)!=int(ack['deal_id']) or int(deal.Order)!=int(ack['order_id'])
                or int(deal.Login)!=int(leg.account) or deal.Symbol!=leg.symbol
                or int(deal.Action)!=(0 if leg.side=='buy' else 1)
                or int(deal.VolumeExt)!=int(leg.lots*100000000) or int(deal.PositionID)<=0):
                raise ValueError('Opening deal requires further reconciliation')
            pending=request_rows(self.api.OrderRequestByLogins([int(leg.account)]),self.module,'MT5 pending orders')
            if any(int(order.Order)==int(ack['order_id']) for order in pending):raise ValueError('The original order is still pending')
            positions=request_rows(self.api.PositionRequestByTickets([int(deal.PositionID)]),self.module,'MT5 opening position')
            if any(int(p.Login)!=int(leg.account) or p.Symbol!=leg.symbol or int(p.Position)!=int(deal.PositionID) for p in positions):
                raise ValueError('Position identity differs from the original opening deal')
            return [{'account':str(p.Login),'ticket':str(p.Position),'symbol':p.Symbol,'lots':str(Decimal(p.VolumeExt)/100000000)} for p in positions]
        return await self._exclusive_run(read)

    async def inspect_entry(self,leg,ack,created_at):
        return await self._exclusive_run(self._inspect_entry,leg,ack,created_at)

    async def disconnect_idle(self):
        if not self.read_only:raise ValueError('Only the read-only recovery session can be released on idle')
        await self._run(self._disconnect)

    def _inspect_entry(self,leg,ack,created_at):
        from datetime import datetime,timezone
        from router.hedge_pnl import request_rows
        self._connect()
        if ack['status']=='rejected':return dict(known=True,terminal=True,pending=None,positions=[],outcome='rejected',report=ack)
        identity=ack['client_order_id'];comment=broker_comment(identity)
        report=self._reconcile(leg,identity,created_at)
        if report.status=='rejected':return dict(known=True,terminal=True,pending=None,positions=[],outcome='rejected',report=report.model_dump())
        ticket=report.order_id or ack.get('order_id')
        if not ticket:return dict(known=False,terminal=False,pending=None,positions=[])
        active=request_rows(self.api.OrderRequestByLogins([int(leg.account)]),self.module,'Recovery pending orders')
        pending=[order for order in active if int(order.Order)==int(ticket)]
        begin,end=self._history_window(created_at)
        historical=request_rows(self.api.HistoryRequest(int(leg.account),begin,end),self.module,'Recovery order history') if not pending else []
        orders=pending or [order for order in historical if int(order.Order)==int(ticket)]
        if len(orders)!=1:return dict(known=False,terminal=False,pending=None,positions=[])
        order=orders[0];expected_type=(2 if leg.side=='buy' else 3) if leg.order_type=='limit' else (0 if leg.side=='buy' else 1)
        if (int(order.Login)!=int(leg.account) or order.Symbol!=leg.symbol or int(order.Type)!=expected_type
            or order.Comment!=comment or int(order.VolumeInitialExt)!=int(leg.lots*100000000)):
            raise ValueError('Recovery order identity differs from the original request')
        if not pending and int(order.State) not in (2,4,5,6):return dict(known=False,terminal=False,pending=None,positions=[])
        deals=request_rows(self.api.DealRequest(int(leg.account),begin,end),self.module,'Recovery deal history')
        matched=[deal for deal in deals if int(deal.Order)==int(ticket)]
        if any(int(d.Login)!=int(leg.account) or d.Symbol!=leg.symbol or int(d.Action)!=(0 if leg.side=='buy' else 1)
               or int(d.VolumeExt)<=0 or int(d.PositionID)<=0 or int(d.Entry)!=0 for d in matched):
            raise ValueError('Recovery cannot safely attribute the original fill')
        if len({int(d.Deal) for d in matched})!=len(matched):raise ValueError('Duplicate recovery deals')
        filled=sum(int(d.VolumeExt) for d in matched)
        if filled+int(order.VolumeCurrentExt)!=int(leg.lots*100000000):
            return dict(known=False,terminal=False,pending=None,positions=[])
        if pending:
            if int(order.Type) not in (2,3) or int(order.State) not in (1,3):return dict(known=False,terminal=False,pending=None,positions=[])
            return dict(known=True,terminal=False,pending=dict(ticket=str(order.Order),comment=comment,type=int(order.Type)),positions=[],outcome='placed',report=report.model_dump())
        positions=[]
        if matched:
            user=self.api.UserRequest(int(leg.account));group=self.api.GroupRequest(user.Group) if user else None
            if not group or int(group.MarginMode)!=2:raise ValueError('Automatic closing requires a verified hedging account; netting needs operator review')
            volumes={}
            for deal in matched:volumes[int(deal.PositionID)]=volumes.get(int(deal.PositionID),0)+int(deal.VolumeExt)
            if any(int(getattr(d,'PositionID',0)) in volumes and int(d.Order)!=int(ticket) and int(d.Entry) in (0,2) for d in deals):
                raise ValueError('Recovery position includes another opening order')
            current=request_rows(self.api.PositionRequestByTickets(list(volumes)),self.module,'Recovery positions')
            for p in current:
                if (int(p.Position) not in volumes or int(p.Login)!=int(leg.account) or p.Symbol!=leg.symbol
                    or int(p.Action)!=(0 if leg.side=='buy' else 1) or not 0<int(p.VolumeExt)<=volumes[int(p.Position)]):
                    raise ValueError('Recovery position changed or contains unattributable volume')
                positions.append(dict(account=str(p.Login),symbol=p.Symbol,ticket=str(p.Position),side=leg.side,lots=str(Decimal(p.VolumeExt)/100000000)))
        return dict(known=True,terminal=True,pending=None,positions=positions,outcome=report.status,report=report.model_dump())

    async def cancel_pending(self,leg,pending,allowed=lambda:True):
        if self.read_only:raise NotSent('Read-only reconciliation session cannot cancel orders')
        sink=CancelResult(asyncio.get_running_loop())
        def send():
            from router.hedge_pnl import request_rows
            self._connect()
            rows=request_rows(self.api.OrderRequestByLogins([int(leg.account)]),self.module,'Pending cancellation check')
            matches=[o for o in rows if int(o.Order)==int(pending['ticket'])]
            if not matches:return False
            if len(matches)!=1:raise NotSent('Duplicate pending-order ticket')
            order=matches[0]
            if (int(order.Login)!=int(leg.account) or order.Symbol!=leg.symbol or order.Comment!=pending['comment']
                or int(order.Type)!=pending['type'] or int(order.Type) not in (2,3) or int(order.State) not in (1,3)):
                raise NotSent('Pending order identity changed before cancellation')
            request=self.module.MTRequest(self.api)
            request.Action=int(self.module.MTRequest.EnTradeActions.TA_DEALER_ORD_REMOVE)
            request.Login=int(leg.account);request.SourceLogin=int(self.version[1]);request.Symbol=leg.symbol
            request.Order=int(order.Order);request.Type=int(order.Type);request.VolumeExt=int(order.VolumeCurrentExt)
            request.Comment=pending['comment'];request.Flags=0
            if not allowed():raise NotSent('Trading controls stopped recovery cancellation')
            self.sinks.append(sink)
            self.api.DealerSend(request,sink)
            return True
        if self.execution_gate:
            async with self.execution_gate:sent=await self._run(send)
        else:sent=await self._run(send)
        if not sent:return dict(status='no_longer_pending',sent=False)
        try:
            outcome=await asyncio.wait_for(asyncio.shield(sink.future),10)
            await self._exclusive_run(self._release,sink)
            return {**outcome,'sent':True}
        except asyncio.TimeoutError:return dict(status='unknown',sent=True)
