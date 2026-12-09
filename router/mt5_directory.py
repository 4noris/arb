"""On-demand account/group-symbol search on a dedicated Manager session."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import importlib
import threading
import time


class MT5Directory:
    def __init__(self,settings,module=None):
        self.settings,self.module=settings,module
        self.owner=ThreadPoolExecutor(max_workers=1,thread_name_prefix='mt5-directory')
        self.busy=threading.Lock();self.api=None;self.version=None
        self.logins=None;self.users={};self.symbols={}

    def _disconnect(self):
        if self.api:
            try:self.api.Disconnect()
            except Exception:pass
        self.api=None;self.version=None;self.logins=None;self.users.clear();self.symbols.clear()

    def _connect(self):
        cfg=self.settings.credentials('mt5');version=(cfg.get('server'),cfg.get('login'),cfg.get('password'))
        if self.api and self.version==version:return
        self._disconnect()
        if not all(version):raise ValueError('Configure the MT5 Manager connection first')
        self.module=self.module or importlib.import_module('MT5Manager')
        api=self.module.ManagerAPI()
        if api.Connect(version[0],int(version[1]),version[2],int(self.module.ManagerAPI.EnPumpModes.PUMP_MODE_SYMBOLS),5000) is not True:
            api.Disconnect();raise ValueError('The MT5 directory connection was refused')
        self.api,self.version=api,version

    def _user(self,login):
        if not login.isascii() or not login.isdecimal() or not 0<int(login)<2**64:raise ValueError('Use a positive MT5 login')
        key=int(login);cached=self.users.get(key)
        if cached and time.monotonic()-cached[0]<10:return cached[1]
        user=self.api.UserRequest(key)
        if user is None or user is False or int(user.Login)!=key:raise ValueError('MT5 account was not found or is outside Manager access')
        if len(self.users)>=128:self.users.pop(next(iter(self.users)))
        self.users[key]=(time.monotonic(),user)
        return user

    @staticmethod
    def _option(user):
        disabled=not int(user.Rights)&1 or bool(int(user.Rights)&(4|8|512))
        return {'value':str(user.Login),'label':str(user.Login),
                'detail':' · '.join(filter(None,(str(user.Name),str(user.Group),'trading disabled' if disabled else '')))}

    def _lookup(self,kind,query,account,limit):
        self._connect()
        if kind=='accounts':
            if not query:return {'items':[],'matched':0,'total':0,'hint':'Enter a full login or a prefix of at least 3 digits.'}
            prefix_only=query.endswith('*')
            if prefix_only:query=query[:-1]
            if not query.isascii() or not query.isdecimal() or len(query)>20:
                raise ValueError('Account search accepts numeric MT5 logins or prefixes')
            exact=[]
            if not prefix_only:
                try:exact=[self._user(query)]
                except ValueError:pass
            if exact:
                return {'items':[self._option(exact[0])],'matched':1,'total':1,'hint':None}
            exact_count=len(exact)
            ids=[]
            if len(query)>=3:
                if not self.logins or time.monotonic()-self.logins[0]>30:
                    values=self.api.UserLogins('*')
                    if not isinstance(values,(list,tuple)):raise ValueError('MT5 login directory is unavailable')
                    self.logins=(time.monotonic(),tuple(int(value) for value in values))
                ids=sorted(value for value in self.logins[1] if str(value).startswith(query))
            selected=ids[:max(0,limit-len(exact))]
            if selected:
                users=self.api.UserRequestByLogins(selected)
                if not isinstance(users,(list,tuple)):raise ValueError('MT5 account details are unavailable')
                mapped={int(user.Login):user for user in users if int(user.Login) in selected}
                exact.extend(mapped[key] for key in selected if key in mapped)
            return {'items':[self._option(user) for user in exact], 'total':len(ids)+exact_count,'matched':len(ids)+exact_count,
                    'has_more':len(ids)+exact_count>limit,'hint':'Use 3 or more digits for prefix matches.' if len(query)<3 else None}
        user=self._user(account)
        group=str(user.Group)
        cached=self.symbols.get(group)
        if not cached or time.monotonic()-cached[0]>30:
            specs=self.api.SymbolRequestArray('*',group)
            if not isinstance(specs,(list,tuple)):raise ValueError('Account symbol directory is unavailable')
            if len(self.symbols)>=16:self.symbols.pop(next(iter(self.symbols)))
            self.symbols[group]=(time.monotonic(),specs)
        else:specs=cached[1]
        terms=query.casefold().split()
        matches=[spec for spec in specs if int(spec.TradeMode) in (1,2,4) and
                 all(term in (str(spec.Symbol)+' '+str(spec.Description)).casefold() for term in terms)]
        matches.sort(key=lambda spec:str(spec.Symbol).casefold())
        return {'items':[{'value':str(spec.Symbol),'label':str(spec.Symbol),'detail':str(spec.Description)} for spec in matches[:limit]],
                'total':len(specs),'matched':len(matches),'has_more':len(matches)>limit,'account':str(user.Login),'group':group}

    def _spec(self,account,symbol):
        self._connect();user=self._user(account)
        spec=self.api.SymbolRequest(symbol,user.Group)
        if spec is None or spec is False or spec.Symbol!=symbol:raise ValueError('Symbol is not available to the selected account')
        def text(field):
            value=Decimal(str(getattr(spec,field)))
            if not value.is_finite() or value<=0:raise ValueError('Symbol contract or point specification is unavailable')
            return str(value)
        if not 0<int(spec.VolumeMinExt)<=int(spec.VolumeMaxExt) or int(spec.VolumeStepExt)<=0:
            raise ValueError('Symbol volume rules are unavailable')
        tick=Decimal(str(spec.TickSize))
        if tick<=0:tick=Decimal(str(spec.Point))
        if not tick.is_finite() or tick<=0:raise ValueError('Symbol price increment is unavailable')
        return {'account':str(user.Login),'symbol':symbol,'group':str(user.Group),
                'contract_size':text('ContractSize'),'lot_step':str(Decimal(spec.VolumeStepExt)/100000000),
                'minimum_lots':str(Decimal(spec.VolumeMinExt)/100000000),'maximum_lots':str(Decimal(spec.VolumeMaxExt)/100000000),
                'price_tick':str(tick),'point':text('Point'),'digits':int(spec.Digits),
                'base_currency':str(spec.CurrencyBase),'profit_currency':str(spec.CurrencyProfit),
                'trade_mode':int(spec.TradeMode),'execution_mode':int(spec.ExecMode),'filling_flags':int(spec.FillFlags)}

    async def _call(self,function,*args):
        if not self.busy.acquire(blocking=False):raise ValueError('MT5 directory is busy. Retry shortly.')
        def execute():
            try:return function(*args)
            finally:self.busy.release()
        try:future=asyncio.get_running_loop().run_in_executor(self.owner,execute)
        except Exception:self.busy.release();raise
        future.add_done_callback(lambda result:result.exception() if not result.cancelled() else None)
        try:return await asyncio.wait_for(asyncio.shield(future),6)
        except asyncio.TimeoutError:raise ValueError('MT5 directory request timed out. No orders were sent.')

    async def options(self,kind,query='',account='',limit=20):
        result=await self._call(self._lookup,kind,query.strip(),account,limit)
        return {'updated_at':time.time(),'error':None,'connection':'connected','has_more':False,**result}

    async def spec(self,account,symbol):return await self._call(self._spec,account,symbol)

    async def close(self):
        await asyncio.get_running_loop().run_in_executor(self.owner,self._disconnect)
        self.owner.shutdown(wait=False)
