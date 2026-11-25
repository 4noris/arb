"""Actual MT5 position monitoring. Never synthesizes executions from snapshots."""
import threading
import time
from decimal import Decimal

from reporting_core import connect_manager, request_groups


class MT5Live:
    def __init__(self, settings, publish):
        self.settings, self.publish = settings, publish
        self.lock = threading.RLock()
        self.stop_event, self.reconnect = threading.Event(), threading.Event()
        self.thread = None
        self.status = {'status':'not_configured','last_update':None,'error':None,'positions':0,'auto_connect':True,'next_retry_at':None}
        self.last_progress=time.monotonic()
        self.directory = {'accounts':[],'groups':[],'symbols':[]}
        self.directory_status = {kind:{'updated_at':None,'error':None} for kind in self.directory}

    def start(self):
        self.thread = threading.Thread(target=self.run, daemon=True, name='router-mt5-live')
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.reconnect.set()
        if self.thread:
            self.thread.join(timeout=10)

    def request_reconnect(self):
        with self.lock:
            self.directory = {'accounts':[],'groups':[],'symbols':[]}
            self.directory_status = {kind:{'updated_at':None,'error':None} for kind in self.directory}
        self.update(status='reconnecting',error=None)
        self.reconnect.set()

    def state(self):
        with self.lock:
            state = dict(self.status)
            if state['last_update'] and time.time() - state['last_update'] > 15 and state['status']=='connected':
                state.update(status='stale', error='MT5 data is stale; execution unavailable')
            return state

    def update(self, **fields):
        with self.lock:
            self.last_progress=time.monotonic()
            self.status.update(fields)

    def options(self, kind, query='', limit=50):
        with self.lock:
            rows=list(self.directory[kind])
            status=dict(self.directory_status[kind])
        terms=query.casefold().split()
        matches=[r for r in rows if all(term in (r['value']+' '+r['label']+' '+r['detail']).casefold() for term in terms)]
        return {'items':matches[:limit],'total':len(rows),'matched':len(matches),
                'has_more':len(matches)>limit,**status,'connection':self.state()['status']}

    def refresh_directory(self, api):
        """Read actual server directories, including accounts without positions."""
        account_groups={}
        for kind in ('accounts','groups','symbols'):
            try:
                if kind=='accounts':
                    users=api.UserRequestByGroup('*')
                    if users is None or users is False:raise ValueError()
                    rows=[dict(value=str(u.Login),label=str(u.Login),detail=f"{getattr(u,'Name','')} · {u.Group}") for u in users]
                    account_groups={int(u.Login):str(u.Group) for u in users}
                    rows.sort(key=lambda r:int(r['value']))
                elif kind=='groups':
                    names,error=request_groups(api)
                    if error:raise ValueError()
                    rows=[dict(value=g,label=g,detail='MT5 group') for g in names]
                else:
                    symbols=api.SymbolRequestArray('*','')
                    if symbols is None or symbols is False:raise ValueError()
                    rows=[dict(value=str(s.Symbol),label=str(s.Symbol),detail=str(getattr(s,'Description',''))) for s in symbols]
                    rows.sort(key=lambda r:r['value'].casefold())
                rows=list({r['value']:r for r in rows}.values())
                with self.lock:
                    self.directory[kind]=rows
                    self.directory_status[kind]={'updated_at':time.time(),'error':None}
            except Exception:
                with self.lock:
                    self.directory_status[kind]['error']=f'Could not read MT5 {kind}. Check manager permissions or retry after reconnecting.'
        return account_groups

    def run(self):
        retry_delay=1
        while not self.stop_event.is_set():
            api = None
            self.reconnect.clear()
            try:
                cfg = self.settings.credentials('mt5')
                if not cfg.get('server') or not cfg.get('login') or not cfg.get('password'):
                    self.update(status='not_configured',error=None)
                    self.reconnect.wait(3)
                    continue
                self.update(status='connecting',error=None,next_retry_at=None)
                api,error = connect_manager(cfg['server'],cfg['login'],cfg['password'],timeout_ms=5000)
                if error or api is None:
                    raise RuntimeError('MT5 login failed. Check server, password, permissions and connectivity.')
                groups = {}
                next_groups = 0
                while not self.stop_event.is_set() and not self.reconnect.is_set():
                    if time.monotonic() >= next_groups:
                        refreshed = self.refresh_directory(api)
                        if refreshed:
                            groups = refreshed
                        next_groups = time.monotonic()+60
                    native = api.PositionRequestByGroup('*')
                    if native is None or native is False:
                        raise RuntimeError('MT5 position request failed. Data is unavailable until reconnect.')
                    rows=[]
                    for p in native:
                        if int(p.Action) not in (0,1):
                            continue
                        ext=getattr(p,'VolumeExt',None)
                        lots=Decimal(str(ext))/Decimal(100000000) if ext is not None else Decimal(str(p.Volume))/Decimal(10000)
                        rows.append(dict(id=f"{cfg['server']}:{p.Login}:{p.Position}",ticket=str(p.Position),
                            account=str(p.Login),group_name=groups.get(int(p.Login)),symbol=str(p.Symbol),
                            volume=str(lots if int(p.Action)==0 else -lots),side='Buy' if int(p.Action)==0 else 'Sell',
                            contract_size=str(p.ContractSize),open_price=str(p.PriceOpen),current_price=str(p.PriceCurrent),
                            profit=str(p.Profit),opened_at=int(p.TimeCreate)))
                    stamp=time.time()
                    self.publish(rows,stamp)
                    self.update(status='connected',last_update=stamp,error=None,positions=len(rows))
                    retry_delay=1
                    self.reconnect.wait(2)
            except Exception as error:
                # Never surface vendor exceptions containing credentials/connection strings.
                message=str(error) if type(error) is RuntimeError else 'MT5 read failed. Check connection settings and manager permissions.'
                self.update(status='disconnected',error=message,next_retry_at=time.time()+retry_delay)
                self.reconnect.wait(retry_delay)
                retry_delay=min(retry_delay*2,60)
            finally:
                if api is not None:
                    try: api.Disconnect()
                    except Exception: pass
