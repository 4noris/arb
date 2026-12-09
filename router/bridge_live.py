"""Persistent FXCubic SDK connection with logon verification and health checks."""
import json
import subprocess
import threading
import time
from pathlib import Path
from router.market import LiveMarket
from router.synthetic import SyntheticBook, load_registry
from router.hub_catalog import HubCatalog
from router.precision_clock import epoch_time

ROOT=Path(__file__).resolve().parents[1]


class BridgeLive:
    def __init__(self,settings,clock=epoch_time):
        self.settings,self.clock=settings,clock
        self.market=LiveMarket(settings.read().get('market',{}),clock=clock)
        self.book=SyntheticBook(load_registry(settings),clock=clock)
        self.listeners=set()
        self.price_listeners=set()
        self.catalog=HubCatalog(self)
        self.lock=threading.RLock()
        self.operation=threading.RLock()
        self.proc=None
        self.thread=None
        self.stop_event,self.wake=threading.Event(),threading.Event()
        self.next_attempt=0
        self.retry_delay=1
        self.started_at=0
        self.last_ping=0
        self.last_reply=0
        self.status={'status':'not_configured','error':None,'last_update':None,
                     'execution_ready':False,'auto_connect':True,'next_retry_at':None}

    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name='router-bridge-watchdog')
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.wake.set()
        if self.thread:self.thread.join(timeout=10)
        self._close()

    def state(self):
        with self.lock:
            state=dict(self.status)
            if self.proc and self.proc.poll() is not None:
                state.update(status='disconnected',error=state['error'] or 'Bridge connector stopped; automatic retry pending')
            if state['status']=='connected' and self.clock()-self.last_reply>15:
                state.update(status='stale',error='Bridge status response is stale; reconnecting automatically')
            return state

    def _update(self,**values):
        with self.lock:self.status.update(values)

    def _close(self):
        self.notify_prices({'type':'feed_reset'})
        self.catalog.invalidate()
        with self.lock:proc,self.proc=self.proc,None
        if proc:
            try:
                proc.stdin.close()
                proc.wait(timeout=2)
            except Exception:
                try:proc.kill();proc.wait(timeout=3)
                except Exception:pass

    def disconnect(self):
        """An explicit operator pause survives restart; shutdown never changes it."""
        with self.operation:
            self.settings.save('bridge',{'auto_connect':False})
            self._close()
            self._update(status='paused',error=None,auto_connect=False,next_retry_at=None)
            self.wake.set()

    def settings_changed(self):
        with self.operation:
            self._close()
            self.market.configure(self.settings.read().get('market',{}))
            self.book.configure(load_registry(self.settings))
            self.next_attempt=0
            self.retry_delay=1
            self._update(status='connecting',error=None,next_retry_at=None)
            self.wake.set()

    def connect(self):
        cfg=self.settings.credentials('bridge')
        if not cfg.get('server') or not cfg.get('port'):
            raise ValueError('Enter the Bridge API host and API port first. The web dashboard address may use a different port.')
        if not cfg.get('username') or not cfg.get('password'):
            raise ValueError('Bridge username and password are required')
        self.settings.save('bridge',{'auto_connect':True})
        self.settings_changed()

    def _open(self,cfg):
        executable=ROOT/'router'/'bridge'/'bin'/'RouterBridge.exe'
        if not executable.exists():raise ValueError('Bridge SDK connector is missing')
        self.book.configure(self.book.registry)
        self.book.reset_clock()
        self.notify_prices({'type':'feed_reset'})
        proc=subprocess.Popen([str(executable)],cwd=executable.parent,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,text=True,encoding='utf-8',creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        with self.lock:
            self.proc=proc
            self.started_at=self.clock()
            self.last_reply=self.started_at
            self.last_ping=0
            self.status.update(status='connecting',error=None,next_retry_at=None)
        threading.Thread(target=self.read,args=(proc,),daemon=True,name='router-bridge-events').start()
        self._send({'type':'connect',**cfg,'market':self.market.config,'synthetics':self.book.registry['definitions'],'arbitrage_sources':self.arbitrage_sources()})

    def refresh_subscriptions(self):
        self.book.configure(load_registry(self.settings))
        if self.state()['status']=='connected':
            self._send({'type':'subscriptions','synthetics':self.book.registry['definitions'],'arbitrage_sources':self.arbitrage_sources()})
        self.notify_quotes()

    def add_listener(self,listener):
        with self.lock:self.listeners.add(listener)

    def arbitrage_sources(self):
        config=self.settings.read().get('arbitrage',{}).get('config',{})
        if not config.get('subscribed'):return []
        return [{'provider':config[key].get('provider',''),'symbol':config[key].get('symbol','')} for key in ('lp1','lp2')]

    def add_price_listener(self,listener):
        with self.lock:self.price_listeners.add(listener)

    def notify_prices(self,event):
        with self.lock:listeners=tuple(self.price_listeners)
        for listener in listeners:
            try:listener(event)
            except Exception:self._update(consumer_error='A price consumer rejected a feed event')

    def remove_listener(self,listener):
        with self.lock:self.listeners.discard(listener)

    def notify_quotes(self):
        with self.lock:listeners=tuple(self.listeners)
        for listener in listeners:listener()

    def market_state(self):
        rows=self.book.snapshot(self.state()['status']=='connected')['symbols']
        return rows[0] if rows else {'receiving':False,'crossed':None,'mismatch':None}

    def _send(self,message):
        with self.lock:
            if not self.proc or self.proc.poll() is not None:raise OSError('Connector is not running')
            self.proc.stdin.write(json.dumps(message)+'\n')
            self.proc.stdin.flush()

    def _retry(self,message):
        self._close()
        self.next_attempt=self.clock()+self.retry_delay
        self.retry_delay=min(self.retry_delay*2,60)
        self._update(status='disconnected',error=message,next_retry_at=self.next_attempt)

    def maintain(self):
        with self.operation:
            cfg=self.settings.credentials('bridge')
            auto=cfg.get('auto_connect',True)
            self._update(auto_connect=auto)
            if not auto:
                self._close();self._update(status='paused',error=None,next_retry_at=None);return
            if not all(cfg.get(k) for k in ('server','port','username','password')):
                self._close();self._update(status='not_configured',error=None,next_retry_at=None);return
            if self.proc:
                state=self.state()
                if state['status'] in ('disconnected','stale'):
                    self._retry(state['error'] or 'Bridge connection lost; retrying automatically');return
                if state['status']=='connecting' and self.clock()-self.started_at>15:
                    self._retry('Bridge logon timed out. Verify API host, port and APIUser permissions.');return
                if state['status']=='connected':
                    self.retry_delay=1
                    if self.clock()-self.last_ping>=5:
                        self._send({'type':'status'})
                        self.last_ping=self.clock()
                return
            if self.clock()>=self.next_attempt:
                try:self._open(cfg)
                except Exception:self._retry('Bridge connection failed. Automatic retry is enabled; verify API settings.')

    def run(self):
        while not self.stop_event.is_set():
            try:self.maintain()
            except Exception:
                with self.operation:self._retry('Bridge connection unavailable; retrying automatically')
            self.wake.wait(1)
            self.wake.clear()

    def read(self,proc):
        try:
            for line in proc.stdout:
                event=json.loads(line)
                if event.get('type')=='clock':
                    with self.lock:
                        if self.proc is proc:
                            self.status['clock']=event
                            self.book.synchronize_clock(event)
                    self.notify_quotes()
                    continue
                if event.get('type')=='catalog':
                    with self.lock:
                        if self.proc is not proc:return
                    self.catalog.receive(event)
                    continue
                if event.get('type')=='price':
                    with self.lock:
                        if self.proc is not proc:return
                    self.notify_prices(event)
                    if self.book.ingest(event):
                        self.notify_quotes()
                    continue
                with self.lock:
                    if self.proc is not proc:return
                    kind=event.get('type')
                    if kind=='connected' or kind=='status' and event.get('connected') is True:
                        self.last_reply=self.clock()
                        self.status.update(status='connected',last_update=self.clock(),error=None,next_retry_at=None)
                        if kind=='status':self.status['sdk']=event.get('diagnostics')
                    elif kind=='status' and self.status['status']=='connected' or kind in ('error','disconnected'):
                        self.status.update(status='disconnected',error='Bridge connection lost; retrying automatically')
        except Exception:pass
        finally:
            with self.lock:
                if self.proc is proc:self.status.update(status='disconnected',error='Bridge connector stopped; retrying automatically')
