"""Read-only MT5 execution metadata, refreshed off the order-owner threads."""
import importlib
import threading
import time
from types import SimpleNamespace

class ExecutionMetadata:
    def __init__(self,settings,module=None,clock=time.monotonic):
        self.settings=settings;self.module=module;self.clock=clock
        self.lock=threading.Lock();self.cache={};self.version=None;self.api=None
        self.stop_event=threading.Event();self.wake=threading.Event();self.thread=None
        self.keep_warm=lambda:False
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,name='execution-metadata',daemon=True);self.thread.start()
    def stop(self):
        self.stop_event.set();self.wake.set()
        if self.thread:self.thread.join(timeout=10)
    def get(self,account,symbol,version):
        with self.lock:
            if version!=self.version:return None
            row=self.cache.get((account,symbol))
            if not row or not 0<=self.clock()-row[0]<5:return None
            stamp,user,spec=row
            return stamp,SimpleNamespace(**user),SimpleNamespace(**spec)
    def _disconnect(self):
        if self.api:
            try:self.api.Disconnect()
            except Exception:pass
        self.api=None
        with self.lock:self.cache={};self.version=None
    def _sample(self):
        cfg=self.settings.credentials('mt5');version=(cfg.get('server'),cfg.get('login'),cfg.get('password'))
        legs=self.settings.read().get('manual_trade',{}).get('legs',[])
        if not all(version) or len(legs)!=2:
            self._disconnect();return
        if self.api is None or self.version!=version:
            self._disconnect();self.module=self.module or importlib.import_module('MT5Manager')
            api=self.module.ManagerAPI()
            if api.Connect(version[0],int(version[1]),version[2],0,5000) is not True:
                api.Disconnect();raise ValueError('Metadata connection unavailable')
            self.api=api
        started=self.clock();rows={}
        for leg in legs:
            account=int(leg['account']);symbol=leg['symbol']
            user=self.api.UserRequest(account)
            if user is None or user is False or int(user.Login)!=account:raise ValueError('Account metadata unavailable')
            spec=self.api.SymbolRequest(symbol,user.Group)
            if spec is None or spec is False or spec.Symbol!=symbol:raise ValueError('Symbol metadata unavailable')
            user_values={'Login':account,'Group':str(user.Group),'Rights':int(user.Rights)}
            spec_values={name:int(getattr(spec,name)) for name in ('TradeMode','VolumeMinExt','VolumeMaxExt','VolumeStepExt','FillFlags','ExecMode','Digits')}
            spec_values.update(Symbol=str(spec.Symbol),Point=str(getattr(spec,'Point',10**-int(spec.Digits))),
                               ContractSize=str(getattr(spec,'ContractSize',0)),CurrencyBase=getattr(spec,'CurrencyBase',None),CurrencyProfit=getattr(spec,'CurrencyProfit',None))
            spec_values.update(OrderFlags=int(getattr(spec,'OrderFlags',0)),ExpirFlags=int(getattr(spec,'ExpirFlags',1)),StopsLevel=int(getattr(spec,'StopsLevel',0)),TickSize=str(getattr(spec,'TickSize',getattr(spec,'Point',10**-int(spec.Digits)))))
            rows[(account,symbol)]=(started,user_values,spec_values)
        # Never publish metadata fetched across a connection/settings change.
        current=self.settings.credentials('mt5')
        if version!=(current.get('server'),current.get('login'),current.get('password')):self._disconnect();return
        if legs!=self.settings.read().get('manual_trade',{}).get('legs',[]):return
        with self.lock:self.cache=rows;self.version=version
    def run(self):
        try:
            while not self.stop_event.is_set():
                self.wake.clear()
                if not self.keep_warm():self.wake.wait(.25);continue
                try:self._sample()
                except Exception:self._disconnect()
                self.wake.wait(1)
        finally:self._disconnect()
