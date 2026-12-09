"""Demand-driven, two-account MT5 P&L sampling, independent of order sessions."""
from decimal import Decimal, InvalidOperation, localcontext
import importlib
import os
import threading
import time

from router.dual_trade import TradePair
from router.precision_clock import epoch_time


def number(value):
    try:
        result=Decimal(str(value))
    except (ValueError,InvalidOperation):
        raise ValueError('MT5 returned an invalid numeric value')
    if not result.is_finite():raise ValueError('MT5 returned a nonfinite value')
    return result


def request_rows(value,module,description):
    if isinstance(value,(list,tuple)):return value
    # Native Manager requests return False + MT_RET_ERR_NOTFOUND for a valid
    # empty result. Other failures must never masquerade as zero positions/P&L.
    if value is False and callable(getattr(module,'LastError',None)):
        error=module.LastError()
        if isinstance(error,(list,tuple)) and len(error)>1 and int(error[1])==13:
            return []
    raise ValueError(description+' are unavailable')


def summarize(legs,positions,currencies):
    with localcontext() as context:
        context.prec=80
        return _summarize(legs,positions,currencies)


def _summarize(legs,positions,currencies):
    """P&L is in account deposit currency; no implicit cross-currency conversion."""
    rows=[]
    seen=set()
    for position in positions:
        identity=int(position.Position)
        if identity in seen:raise ValueError('Duplicate MT5 position in snapshot')
        seen.add(identity)
    for leg in legs:
        matched=[p for p in positions if int(p.Login)==int(leg.account) and p.Symbol==leg.symbol]
        if any(int(p.Action) not in (0,1) or number(p.VolumeExt)<=0 for p in matched):
            raise ValueError('Invalid open-position direction or volume')
        profit=sum((number(p.Profit) for p in matched),Decimal(0))
        swap=sum((number(p.Storage) for p in matched),Decimal(0))
        buy=sum((number(p.VolumeExt)/100000000 for p in matched if int(p.Action)==0),Decimal(0))
        sell=sum((number(p.VolumeExt)/100000000 for p in matched if int(p.Action)==1),Decimal(0))
        currency,digits=currencies[int(leg.account)]
        rows.append({'account':leg.account,'symbol':leg.symbol,'currency':currency,'currency_digits':digits,
                     'positions':len(matched),'buy_lots':str(buy),'sell_lots':str(sell),
                     'position_details':[{'leg_id':str(leg.account)+'-'+str(p.Position),'ticket':str(p.Position),'side':'buy' if int(p.Action)==0 else 'sell',
                                          'lots':str(number(p.VolumeExt)/100000000),
                                          'entry_price':str(number(p.PriceOpen)) if getattr(p,'PriceOpen',None) is not None else None,
                                          'mark_price':str(number(p.PriceCurrent)) if getattr(p,'PriceCurrent',None) is not None else None,
                                          'profit':str(number(p.Profit)),'swap':str(number(p.Storage)),
                                          'net':str(number(p.Profit)+number(p.Storage)),
                                          'comment':str(getattr(p,'Comment',''))} for p in matched],
                     'profit':str(profit),'swap':str(swap),'net':str(profit+swap)})
    comparable=bool(rows[0]['currency']) and rows[0]['currency']==rows[1]['currency']
    a,b=(number(row['net']) for row in rows)
    return {'accounts':rows,'currency':rows[0]['currency'] if comparable else None,
            'combined_net':str(a+b) if comparable else None,'difference':str(a-b) if comparable else None,
            'comparison_reason':None if comparable else 'Account currencies differ; combined P&L and difference are unavailable.'}


class HedgePnLMonitor:
    def __init__(self,settings,module=None,interval_ms=None,include_quotes=True,position_stream=False):
        self.settings,self.module=settings,module
        self.interval_ms=max(50,min(2000,int(interval_ms or os.getenv('ROUTER_HEDGE_PNL_INTERVAL_MS','100'))))
        self.lock=threading.RLock()
        self.listeners=set()
        self.wake=threading.Event()
        self.stopping=threading.Event()
        self.quote_wake=threading.Event()
        self.keep_warm=lambda:False
        self.thread=None
        self.quote_thread=None
        self.position_thread=None;self.position_stream=position_stream
        self.position_current=None;self.position_mapping=None
        self.api=None
        self.version=None
        self.metadata=None
        self.sequence=0
        self.include_quotes=include_quotes;self.account_groups={};self.selected=set();self.server_clock=None
        self.current={'status':'idle','accounts':[],'revision':None,'sampled_at':None}
        self.last_good=None;self.quote_current=None;self.quote_mapping=None;self.quote_sequence=0

    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stopping.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name='hedge-pnl-monitor')
        self.thread.start()
        if self.include_quotes:
            self.quote_thread=threading.Thread(target=self._run_quotes,daemon=True,name='mt5-account-quotes')
            self.quote_thread.start()
            self.position_thread=threading.Thread(target=self._run_positions,daemon=True,name='mt5-position-stream')
            self.position_thread.start()

    def stop(self):
        self.stopping.set();self.wake.set();self.quote_wake.set()
        if self.thread:self.thread.join(timeout=10)
        if self.quote_thread:self.quote_thread.join(timeout=10)
        if self.position_thread:self.position_thread.join(timeout=10)

    def add_listener(self,listener):
        with self.lock:self.listeners.add(listener)
        self.wake.set()
        self.quote_wake.set()

    def remove_listener(self,listener):
        with self.lock:self.listeners.discard(listener)
        self.wake.set()
        self.quote_wake.set()

    def snapshot(self):
        with self.lock:
            data={**self.current,'sequence':self.sequence,'target_interval_ms':self.interval_ms}
            quote_data=self.quote_current
            quote_sequence=self.quote_sequence
            previous=self.last_good
            streamed=self.position_current
        stored=self.settings.read().get('manual_trade',{}) if self.include_quotes and callable(getattr(self.settings,'read',None)) else {}
        if stored is not None and not data.get('accounts') and previous and previous['revision']==stored.get('revision',0):
            data={**previous,**data,'accounts':previous['accounts'],'revision':previous['revision'],
                  'received_monotonic':previous['received_monotonic']}
        data['server_now']=time.time()
        received=data.get('received_monotonic',0)
        age=(time.monotonic()-data.pop('received_monotonic'))*1000 if 'received_monotonic' in data else None
        data['age_ms']=age
        # Pumped valuation may advance existing positions, but membership and
        # close confirmation remain tied to the authoritative server request.
        if (streamed and self.version==streamed['version'] and data.get('status')=='live' and streamed['revision']==data.get('revision')
            and time.monotonic()-streamed['observed']<.5
            and streamed['observed']>=received
            and age is not None and age<1000):
            def membership(accounts):
                return {(row['account'],row['symbol'],p['ticket'],p['side'],p['lots'],p.get('entry_price'))
                        for row in accounts for p in row.get('position_details',[])}
            if membership(data.get('accounts',[]))==membership(streamed['accounts']):
                data.update({key:streamed[key] for key in ('accounts','currency','combined_net','difference','comparison_reason')})
                data['valuation_age_ms']=(time.monotonic()-streamed['observed'])*1000
                data['valuation_source']='MT5 position stream'
        if data['status']=='live' and (age is None or age>max(1000,self.interval_ms*5)):
            data['status']='stale'
        if self.quote_thread and self.quote_thread.is_alive():
            valid=quote_data and quote_data['revision']==data.get('revision') and quote_data['revision']==stored.get('revision',0)
            quote_age=(time.perf_counter()-quote_data['observed'])*1000 if valid else None
            data.update(quote_status='live' if valid and quote_age<=1000 else 'unavailable',quote_age_ms=quote_age,
                        quote_sequence=quote_sequence,quote_target_interval_ms=self.quote_interval_ms)
            quotes={(row['account'],row['symbol']):row['quote'] for row in quote_data['accounts']} if valid else {}
            if valid and not any(row['status'] in ('fresh','stale') for row in quotes.values()):data['quote_status']='unavailable'
            accounts=[]
            for account in data.get('accounts',[]):
                quote=dict(quotes.get((account['account'],account['symbol']),{'status':'unavailable'}))
                if quote.get('source_age_ms') is not None:
                    quote['source_age_ms']+=quote_age
                    if quote['status']=='fresh' and quote['source_age_ms']+quote.get('clock_uncertainty_ms',0)>2000:quote['status']='stale'
                if quote_age is None or quote_age>1000:quote['status']='unavailable'
                accounts.append({**account,'quote':quote})
            data['accounts']=accounts
            if valid:data.update(quote_read_ms=quote_data['read_ms'],quote_interval_ms=quote_data['interval_ms'],
                                 quote_target_interval_ms=quote_data.get('target_interval_ms',self.quote_interval_ms))
        return data

    def _publish(self,data):
        with self.lock:
            self.sequence+=1
            self.current=data
            if data.get('status')=='live' and len(data.get('accounts',[]))==2:self.last_good=data
            listeners=tuple(self.listeners)
        for callback in listeners:
            try:callback()
            except RuntimeError:pass

    @property
    def quote_interval_ms(self):
        try:requested=int(os.getenv('ROUTER_ACCOUNT_QUOTE_INTERVAL_MS','20'))
        except ValueError:requested=20
        return max(10,min(1000,requested))

    def _run_quotes(self):
        # Independent Manager owner: position/group RPCs cannot block TickLast.
        reader=HedgePnLMonitor(self.settings,self.module,include_quotes=True)
        previous_identity=None;last_publish=0.;last_read=None;unavailable_since=None
        try:
            while not self.stopping.is_set():
                self.quote_wake.clear()
                with self.lock:mapping=self.quote_mapping;active=bool(self.listeners)
                if not (active or self.keep_warm()) or not mapping:
                    last_read=None;previous_identity=None
                    self.stopping.wait(.05);continue
                began=time.perf_counter()
                try:
                    stored=self.settings.read().get('manual_trade',{})
                    cfg=self.settings.credentials('mt5')
                    version=(cfg.get('server'),cfg.get('login'),cfg.get('password'))
                    if (stored.get('revision',0)!=mapping['revision'] or version!=mapping['version']
                        or time.monotonic()-mapping['verified_at']>10):
                        with self.lock:self.quote_current=None
                        reader._disconnect();self.stopping.wait(.05);continue
                    reader.module=reader.module or self.module
                    reader._connect();reader.account_groups=dict(mapping['groups'])
                    accounts=[{'account':leg.account,'symbol':leg.symbol,'quote':reader._quote(leg)} for leg in mapping['legs']]
                    identity=tuple((row['account'],row['symbol'],row['quote'].get('bid'),row['quote'].get('ask'),
                                    row['quote'].get('source_time_msc'),row['quote']['status']) for row in accounts)
                    ended=time.perf_counter()
                    if all(row['quote']['status']=='unavailable' for row in accounts):
                        unavailable_since=unavailable_since or ended
                        if ended-unavailable_since>2:raise ValueError('Quote session requires reconnect')
                    else:unavailable_since=None
                    if identity!=previous_identity or ended-last_publish>=.25:
                        with self.lock:
                            self.quote_current={'revision':mapping['revision'],'observed':ended,'accounts':accounts,
                                                'read_ms':(ended-began)*1000,
                                                'target_interval_ms':self.quote_interval_ms if active else 250,
                                                'interval_ms':(began-last_read)*1000 if last_read else None}
                            self.quote_sequence+=1;self.sequence+=1;listeners=tuple(self.listeners)
                        for callback in listeners:
                            try:callback()
                            except RuntimeError:pass
                        previous_identity=identity;last_publish=ended
                    last_read=began
                    self.quote_wake.wait(max(.001,(self.quote_interval_ms if active else 250)/1000-(time.perf_counter()-began)))
                except Exception:
                    reader._disconnect();previous_identity=None;unavailable_since=None;self.stopping.wait(1)
        finally:reader._disconnect()

    def _disconnect(self):
        if self.api:
            try:self.api.Disconnect()
            except Exception:pass
        self.api=None;self.metadata=None;self.version=None
        self.account_groups.clear();self.selected.clear();self.server_clock=None

    def _run_positions(self):
        # A separate native owner keeps read-only streamed valuation independent
        # of position reconciliation, metadata RPCs, quotes and order execution.
        reader=HedgePnLMonitor(self.settings,self.module,include_quotes=True,position_stream=True)
        synced=threading.Event();changed=threading.Event()
        class Sink:
            def OnPositionSync(self,*args):synced.set();changed.set()
            def OnPositionAdd(self,*args):changed.set()
            def OnPositionUpdate(self,*args):changed.set()
            def OnPositionDelete(self,*args):changed.set()
            def OnPositionClean(self,*args):synced.clear();changed.set()
        sink=Sink();subscribed=None;previous=None;last_publish=0
        try:
            while not self.stopping.is_set():
                with self.lock:mapping=self.position_mapping;active=bool(self.listeners)
                if not (active or self.keep_warm()) or not mapping:
                    self.stopping.wait(.05);continue
                try:
                    cfg=self.settings.credentials('mt5')
                    version=(cfg.get('server'),cfg.get('login'),cfg.get('password'))
                    if version!=mapping['version'] or self.settings.read().get('manual_trade',{}).get('revision',0)!=mapping['revision']:
                        with self.lock:self.position_current=None
                        self.stopping.wait(.05);continue
                    if reader.api is None or reader.version!=version:
                        if subscribed:
                            subscribed.PositionUnsubscribe(sink);subscribed=None
                        reader._disconnect();synced.clear()
                        reader._connect(position_sink=sink);subscribed=reader.api
                    if not synced.is_set():
                        self.stopping.wait(.02);continue
                    began=time.monotonic();changed.clear()
                    rows=request_rows(reader.api.PositionGetByLogins([int(leg.account) for leg in mapping['legs']]),reader.module,'Streamed MT5 positions')
                    summary=summarize(mapping['legs'],rows,mapping['currencies'])
                    with self.lock:
                        self.position_current={**summary,'revision':mapping['revision'],'version':version,'observed':began}
                        publish=summary!=previous or began-last_publish>=.25
                        if publish:self.sequence+=1
                        listeners=tuple(self.listeners) if publish else ()
                    if publish:previous=summary;last_publish=began
                    for callback in listeners:
                        try:callback()
                        except RuntimeError:pass
                    changed.wait(.02 if active else .25)
                except Exception:
                    with self.lock:self.position_current=None
                    if subscribed:
                        try:subscribed.PositionUnsubscribe(sink)
                        except Exception:pass
                        subscribed=None
                    reader._disconnect();synced.clear();self.stopping.wait(1)
        finally:
            if subscribed:
                try:subscribed.PositionUnsubscribe(sink)
                except Exception:pass
            reader._disconnect()

    def _quote(self,leg):
        try:
            if self.server_clock is None or time.perf_counter()-self.server_clock[1]>5:
                began=time.perf_counter();stamp=self.api.TimeServerRequest();ended=time.perf_counter()
                if isinstance(stamp,bool) or not isinstance(stamp,int) or not 10**12<=stamp<10**14 or ended-began>2:
                    return {'status':'unavailable'}
                self.server_clock=(stamp,(began+ended)/2,(ended-began)*500+1)
            if leg.symbol not in self.selected:
                if self.api.SelectedAdd(leg.symbol) is not True:return {'status':'unavailable'}
                self.selected.add(leg.symbol)
            raw=self.api.TickLast(leg.symbol,self.account_groups[int(leg.account)])
            rows=raw if isinstance(raw,(list,tuple)) else [raw]
            tick=next((row for row in reversed(rows) if hasattr(row,'bid') and hasattr(row,'ask')),None)
            if tick is None:return {'status':'unavailable'}
            bid,ask=number(tick.bid),number(tick.ask)
            age=self.server_clock[0]+(time.perf_counter()-self.server_clock[1])*1000-int(tick.datetime_msc)
            if not 0<bid<=ask:return {'status':'invalid'}
            fresh=-self.server_clock[2]<=age and age+self.server_clock[2]<=2000
            return {'status':'fresh' if fresh else 'stale','bid':str(bid),'ask':str(ask),'spread':str(ask-bid),
                    'source_time_msc':int(tick.datetime_msc),
                    'source_age_ms':age,'clock_uncertainty_ms':self.server_clock[2],'source':'MT5 account-group quote'}
        except Exception:return {'status':'unavailable'}

    def _connect(self,position_sink=None):
        cfg=self.settings.credentials('mt5')
        version=(cfg.get('server'),cfg.get('login'),cfg.get('password'))
        if self.api and self.version==version:return
        self._disconnect()
        if not all(version):raise ValueError('Configure the MT5 Manager connection first')
        self.module=self.module or importlib.import_module('MT5Manager')
        api=self.module.ManagerAPI()
        modes=self.module.ManagerAPI.EnPumpModes
        pump=int(modes.PUMP_MODE_SYMBOLS)|(int(modes.PUMP_MODE_GROUPS) if self.include_quotes else 0)
        if self.position_stream:
            pump|=int(modes.PUMP_MODE_POSITIONS)|int(modes.PUMP_MODE_USERS)
            if position_sink is None or api.PositionSubscribe(position_sink) is not True:
                raise ValueError('MT5 position stream subscription unavailable')
        if api.Connect(version[0],int(version[1]),version[2],pump,5000) is not True:
            api.Disconnect()
            raise ValueError('The MT5 P&L connection was refused')
        self.api,self.version=api,version

    def _sample(self):
        stored=self.settings.read().get('manual_trade',{})
        revision=stored.get('revision',0)
        try:pair=TradePair(request_id='hedge_monitor',legs=stored.get('legs',[]))
        except ValueError:
            return {'status':'not_configured','accounts':[],'revision':revision,'sampled_at':None,
                    'reason':'Save two MT5 accounts and symbols to monitor hedge P&L.'}
        self._connect()
        started=time.monotonic()
        key=(revision,tuple((leg.account,leg.symbol) for leg in pair.legs))
        if not self.metadata or self.metadata[0]!=key or started-self.metadata[1]>5:
            currencies={}
            users=None
            user_batch=getattr(self.api,'UserRequestByLogins',None)
            if callable(user_batch):
                rows=request_rows(user_batch([int(leg.account) for leg in pair.legs]),self.module,'MT5 account metadata')
                users={int(user.Login):user for user in rows}
                if len(rows)!=2 or set(users)!={int(leg.account) for leg in pair.legs}:
                    raise ValueError('Configured MT5 account metadata is unavailable')
            for leg in pair.legs:
                user=users[int(leg.account)] if users is not None else self.api.UserRequest(int(leg.account))
                if user is None or user is False or int(user.Login)!=int(leg.account):raise ValueError('A configured MT5 account is unavailable')
                group_get=getattr(self.api,'GroupGet',None) if self.include_quotes else None
                group=group_get(user.Group) if callable(group_get) else None
                if group is None or group is False:group=self.api.GroupRequest(user.Group)
                if group is None or group is False or not group.Currency:raise ValueError('MT5 account currency is unavailable')
                digits=int(group.CurrencyDigits)
                if not 0<=digits<=8:raise ValueError('MT5 account currency precision is unavailable')
                currencies[int(leg.account)]=(str(group.Currency),digits)
                self.account_groups[int(leg.account)]=str(user.Group)
            self.metadata=(key,started,currencies)
        position_read_started_at=epoch_time()
        positions=request_rows(self.api.PositionRequestByLogins([int(leg.account) for leg in pair.legs]),self.module,'MT5 positions')
        self._on_positions(positions)
        # Discard an in-flight sample if credentials/preset changed while the SDK was reading.
        latest=self.settings.read().get('manual_trade',{})
        credentials=self.settings.credentials('mt5')
        if latest!=stored or self.version!=(credentials.get('server'),credentials.get('login'),credentials.get('password')):
            return {'status':'refreshing','accounts':[],'revision':latest.get('revision',0),'sampled_at':None}
        ended=time.monotonic()
        sampled_at=time.time()
        summary=summarize(pair.legs,positions,self.metadata[2])
        if self.include_quotes:
            with self.lock:
                self.quote_mapping={'revision':revision,'version':self.version,'legs':pair.legs,'groups':dict(self.account_groups),'verified_at':self.metadata[1]}
                self.position_mapping={'revision':revision,'version':self.version,'legs':pair.legs,'currencies':dict(self.metadata[2])}
            if not self.quote_thread or not self.quote_thread.is_alive():
                for leg,row in zip(pair.legs,summary['accounts']):row['quote']=self._quote(leg)
        return {'status':'live','revision':revision,'sampled_at':sampled_at,'received_monotonic':ended,
                'position_read_started_at':position_read_started_at,
                'fetch_ms':(time.monotonic()-started)*1000,'scope':'Saved accounts and configured symbols; open positions only',
                **summary}

    def _on_positions(self,positions):
        pass

    def run(self):
        last_sample=None
        try:
            while not self.stopping.is_set():
                self.wake.clear()
                with self.lock:active=bool(self.listeners)
                warming=self.include_quotes and self.keep_warm()
                if not active and not warming:
                    self.wake.wait(.5)
                    continue
                began=time.monotonic()
                try:
                    data=self._sample()
                    data['sample_interval_ms']=(began-last_sample)*1000 if last_sample is not None else None
                    last_sample=began
                    self._publish(data)
                    delay=max(.001,(self.interval_ms/1000 if active else 5)-(time.monotonic()-began))
                except Exception:
                    self._disconnect()
                    self._publish({'status':'unavailable','accounts':[],'revision':None,'sampled_at':None,
                                   'reason':'MT5 hedge P&L is unavailable. Check account access and connection.'})
                    delay=1
                self.wake.wait(delay)
        finally:self._disconnect()
