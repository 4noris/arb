"""Minimal MT5 connection and latest-quote publishing worker; never polls client positions."""
from decimal import Decimal
import queue
import threading
import time
from router.synthetic import source_time_seconds
from router.feeder import transport


class MT5Bridge:
    def __init__(self,settings,book):
        self.settings,self.book=settings,book
        self.lock=threading.RLock();self.wake=threading.Event();self.stop_event=threading.Event();self.reconnect=threading.Event()
        self.thread=None;self.last_progress=time.monotonic();self.jobs=queue.Queue(maxsize=16)
        self.status=dict(status='not_configured',error=None,last_update=None,auto_connect=True,next_retry_at=None)
        self.publishing={};self.directory={};self.sent={};self.failed=set();self.specs={}
        self.mt5_clock=None
        self.transport=transport()

    def set_server_clock(self,value,started,received):
        # Installed ManagerAPI.TimeServerRequest returns broker-clock milliseconds.
        if isinstance(value,bool) or not isinstance(value,int) or not 10**12<=value<10**14 or not 0<=received-started<=2:return False
        self.mt5_clock=dict(ms=value,observed=(started+received)/2)
        return True

    def target_time_ms(self):
        if self.mt5_clock is None:raise RuntimeError('MT5 clock unavailable')
        age=self.book.monotonic()-self.mt5_clock['observed']
        if not 0<=age<=15:raise RuntimeError('MT5 clock expired')
        return int(self.mt5_clock['ms']+age*1000)

    def start(self):
        if self.thread and self.thread.is_alive():return
        self.thread=threading.Thread(target=self.run,name='mt5-bridge-io',daemon=True);self.thread.start()

    def stop(self):
        self.stop_event.set();self.reconnect.set();self.wake.set()
        if self.thread:self.thread.join(timeout=10)

    def request_reconnect(self):self.reconnect.set();self.wake.set()
    def offer(self):
        if self.book.output_requested:self.wake.set()  # no price wake-ups when output is off

    def update(self,**values):
        with self.lock:self.last_progress=time.monotonic();self.status.update(values)

    def state(self):
        with self.lock:
            state=dict(self.status)
            if state['status']=='connected' and state['last_update'] and time.time()-state['last_update']>15:
                state.update(status='stale',error='MT5 heartbeat is stale')
            return state

    def publisher_state(self):
        with self.lock:
            connected=self.state()['status']=='connected'
            return {name:{**value,**({} if connected else {'status':'MT5 disconnected; last acknowledgment retained'})} for name,value in self.publishing.items()}

    def options(self,kind,query='',limit=50):
        key=(kind,query,limit);now=time.monotonic()
        with self.lock:cached=self.directory.get(key)
        if cached and now-cached[0]<60:return {**cached[1],'connection':self.state()['status']}
        if self.state()['status']!='connected':return dict(items=[],total=0,matched=0,has_more=False,updated_at=None,error='Connect MT5 to search its directory',connection=self.state()['status'])
        done=threading.Event();job=dict(kind=kind,query=query,limit=limit,done=done,result=None)
        try:self.jobs.put_nowait(job)
        except queue.Full:raise ValueError('MT5 directory is busy. Retry shortly.')
        self.wake.set()
        if not done.wait(6):raise ValueError('MT5 directory request timed out')
        return job['result']

    def _directory(self,api,job):
        if job['kind']=='tick':
            try:
                selection=api.SelectedAdd(job['symbol'])
                response=api.TickLast(job['symbol'])
                import MT5Manager
                native_error=MT5Manager.LastError()
                records=response if isinstance(response,(list,tuple)) else [response]
                quote=next((row for row in records if hasattr(row,'bid') and hasattr(row,'ask')),None)
                bid=Decimal(str(quote.bid)) if quote is not None else None
                ask=Decimal(str(quote.ask)) if quote is not None else None
                available=bid is not None and ask is not None and bid.is_finite() and ask.is_finite() and 0<bid<=ask
                job['result']=dict(symbol=job['symbol'],available=available,
                                   bid=str(quote.bid) if quote is not None else None,
                                   ask=str(quote.ask) if quote is not None else None,
                                   time_msc=getattr(quote,'datetime_msc',None),response_type=type(response).__name__,selected=selection is True,
                                   error_code=int(native_error[1]) if native_error and len(native_error)>1 else None)
            except Exception:job['error']='MT5 quote read failed'
            finally:job['done'].set()
            return
        if job['kind']=='validate_symbols':
            try:
                for name in job['names']:
                    spec=api.SymbolRequest(name)
                    if spec is None or spec is False or getattr(spec,'Symbol',None)!=name:
                        raise ValueError('Select an existing MT5 symbol')
                job['result']=True
            except Exception:
                job['error']='Selected symbol could not be verified on MT5'
            finally:job['done'].set()
            return
        kind,q,limit=job['kind'],job['query'],job['limit']
        try:
            if kind=='accounts':
                users=[api.UserRequest(int(q))] if q.isascii() and q.isdigit() else api.UserRequestByGroup('*')
                rows=[dict(value=str(u.Login),label=str(u.Login),detail=str(getattr(u,'Name',''))) for u in users or [] if u]
            elif kind=='symbols':
                rows=[dict(value=str(s.Symbol),label=str(s.Symbol),detail=str(getattr(s,'Description',''))) for s in api.SymbolRequestArray('*','') or []]
            else:rows=[]  # group-allocation routing is retired from this bridge
            terms=q.casefold().split();rows=[r for r in rows if all(t in (r['value']+' '+r['detail']).casefold() for t in terms)]
            result=dict(items=rows[:limit],total=len(rows),matched=len(rows),has_more=len(rows)>limit,updated_at=time.time(),error=None,connection='connected')
            with self.lock:
                if len(self.directory)>=64:self.directory.pop(next(iter(self.directory)))
                self.directory[(kind,q,limit)]=(time.monotonic(),result)
            job['result']=result
        except Exception:job['result']=dict(items=[],total=0,matched=0,has_more=False,updated_at=None,error='MT5 directory read failed',connection=self.state()['status'])
        finally:job['done'].set()

    def validate_symbols(self,names):
        if not names:return
        if self.state()['status']!='connected':raise ValueError('Connect MT5 first')
        job=dict(kind='validate_symbols',names=names,done=threading.Event(),result=None,error=None)
        try:self.jobs.put_nowait(job)
        except queue.Full:raise ValueError('MT5 is busy. Retry shortly.')
        self.wake.set()
        if not job['done'].wait(6):raise ValueError('MT5 symbol check timed out')
        if job['error']:raise ValueError(job['error'])

    def last_tick(self,symbol):
        if self.state()['status']!='connected':raise ValueError('Connect MT5 first')
        job=dict(kind='tick',symbol=symbol,done=threading.Event(),result=None,error=None)
        try:self.jobs.put_nowait(job)
        except queue.Full:raise ValueError('MT5 is busy. Retry shortly.')
        self.wake.set()
        if not job['done'].wait(6):raise ValueError('MT5 quote request timed out')
        if job['error']:raise ValueError(job['error'])
        return job['result']

    def publish_latest(self,api,module,hub_connected):
        # This runs on the owner of ManagerAPI, never on the Hub receive thread or browser path.
        rows=self.book.snapshot(hub_connected)['symbols']
        names={row['name'] for row in rows}
        self.sent={name:value for name,value in self.sent.items() if name in names}
        self.specs={name:value for name,value in self.specs.items() if name in names}
        self.failed.intersection_update(names)
        with self.lock:self.publishing={name:value for name,value in self.publishing.items() if name in names}
        for row in rows:
            name=row['name'];definition=row['definition']
            if not definition['publish_to_mt5']:status='disabled'
            elif not row['can_publish']:status='blocked: '+row['reason'] if not row['receiving'] or row['crossed'] else 'blocked: unverified source timestamp'
            elif name in self.failed:status='blocked: publishing error; reconnect required'
            else:
                if self.transport=='native':
                    try:
                        if name not in self.specs:
                            spec=api.SymbolRequest(name)
                            if spec is None or spec is False or getattr(spec,'Symbol',None)!=name:raise RuntimeError('Unknown MT5 symbol')
                            self.specs[name]=spec
                        status='native feeder selected; delivery unverified'
                    except Exception:
                        status='blocked: existing MT5 symbol could not be verified'
                    with self.lock:self.publishing[name]={'status':status,'client_delivery_verified':False}
                    continue
                identity=(row['expected']['bid'],row['expected']['ask'],row['quotes']['bid']['source_time'],row['quotes']['ask']['source_time'])
                if self.sent.get(name)==identity:continue
                try:
                    spec=self.specs.get(name)
                    if spec is None:
                        spec=api.SymbolRequest(name)
                        if spec is None or spec is False:raise RuntimeError('Symbol must already exist on MT5')
                        self.specs[name]=spec
                    # A slow metadata request must not let an expired or unsubscribed quote escape.
                    latest=next((r for r in self.book.snapshot(hub_connected)['symbols'] if r['name']==name),None)
                    if not latest or not latest['can_publish']:
                        with self.lock:self.publishing[name]={'status':'blocked: source changed or expired','client_delivery_verified':False}
                        continue
                    row=latest;definition=row['definition']
                    identity=(row['expected']['bid'],row['expected']['ask'],row['quotes']['bid']['source_time'],row['quotes']['ask']['source_time'])
                    bid=round(float(row['expected']['bid']),int(spec.Digits));ask=round(float(row['expected']['ask']),int(spec.Digits))
                    if Decimal(str(bid))>=Decimal(str(ask))-Decimal(definition['min_spread_floor']):raise RuntimeError('Rounded quote is crossed or locked')
                    # MT5 uses its broker clock (which can differ from UTC); source age uses the independently calibrated Hub clock.
                    stamp_ms=self.target_time_ms()
                    tick=module.MTTick();tick.symbol=name;tick.bid=bid;tick.ask=ask;tick.datetime=stamp_ms//1000;tick.datetime_msc=stamp_ms
                    if api.TickAdd(tick) is not True:raise RuntimeError('MT5 TickAdd not acknowledged')
                    self.sent[name]=identity
                    with self.lock:
                        previous=self.publishing.get(name,{})
                        self.publishing[name]=dict(status='accepted by MT5',last_sent=time.time(),ticks=previous.get('ticks',0)+1,client_delivery_verified=False)
                    continue
                except Exception:
                    self.failed.add(name);status='blocked: verify existing symbol, quote format and MT5 tick permissions'
            with self.lock:self.publishing[name]={**self.publishing.get(name,{}),'status':status,'client_delivery_verified':False}

    def run(self):
        delay=1
        while not self.stop_event.is_set():
            api=None;self.reconnect.clear()
            try:
                cfg=self.settings.credentials('mt5')
                if not all(cfg.get(k) for k in ('server','login','password')):
                    self.update(status='not_configured',error=None);self.reconnect.wait(3);continue
                import MT5Manager
                api=MT5Manager.ManagerAPI();self.update(status='connecting',error=None)
                # Symbols only: no all-user/position pumping or automatic directory scans.
                if api.Connect(cfg['server'],int(cfg['login']),cfg['password'],int(MT5Manager.ManagerAPI.EnPumpModes.PUMP_MODE_SYMBOLS),5000) is not True:raise RuntimeError('Connect rejected')
                self.sent.clear();self.failed.clear();self.specs.clear();self.directory.clear()
                self.mt5_clock=None
                self.update(status='connected',error=None,last_update=time.time(),next_retry_at=None);delay=1;next_ping=0
                while not self.stop_event.is_set() and not self.reconnect.is_set():
                    self.wake.clear()
                    if time.monotonic()>=next_ping:
                        clock_started=self.book.monotonic()
                        response=api.TimeServerRequest()
                        if not self.set_server_clock(response,clock_started,self.book.monotonic()):raise RuntimeError('MT5 clock synchronization failed')
                        self.update(status='connected',last_update=time.time());next_ping=time.monotonic()+5
                    self.publish_latest(api,MT5Manager,self.hub_connected())
                    try:job=self.jobs.get_nowait()
                    except queue.Empty:job=None
                    if job:self._directory(api,job)
                    if not self.jobs.empty():self.wake.set()
                    self.last_progress=time.monotonic()
                    self.wake.wait(max(0,min(5,next_ping-time.monotonic())))
            except Exception:
                self.update(status='disconnected',error='MT5 connection unavailable. Check credentials and permissions.',next_retry_at=time.time()+delay)
                self.reconnect.wait(delay);delay=min(60,delay*2)
            finally:
                if api:
                    try:api.Disconnect()
                    except Exception:pass

    def hub_connected(self):return False  # Bound by the host; false until a verified Hub logon.
