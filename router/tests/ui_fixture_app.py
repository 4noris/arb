"""Isolated UI fixture only. Never imported by the production service."""
import time
import asyncio
import router.api as api
from router.dual_trade import OrderAck


POSITION_COMMENTS={}
POSITION_ROWS=None
CLOSE_RELEASE=asyncio.Event();CLOSE_RELEASE.set()
REJECT_TICKETS=set()
CLOSE_SENDS=[]
class FakeTradeTransport:
    def state(self):return {'status':'connected','error':None}
    async def heartbeat(self):pass
    async def close(self):pass
    async def prepare(self,leg):pass
    async def submit(self,leg,identity):
        from router.mt5_trading import broker_comment
        if leg.order_type=='limit':return OrderAck(status='placed',order_id='limit-'+leg.account,filled_lots='0')
        if leg.position_id:
            CLOSE_SENDS.append({'identity':identity,'account':leg.account,'ticket':leg.position_id})
            await CLOSE_RELEASE.wait()
            if leg.position_id in REJECT_TICKETS:return OrderAck(status='rejected',retcode=10006,filled_lots='0',message='Isolated rejection')
            if POSITION_ROWS is not None:POSITION_ROWS.pop(leg.position_id,None)
        if not leg.position_id:POSITION_COMMENTS[leg.account]=broker_comment(identity)
        return OrderAck(status='filled',order_id='1' if leg.account=='100' else '2',deal_id='fixture-deal',filled_lots=str(leg.lots),fill_price='2000')


# This module is only launched with temporary databases and empty credentials.
api.trading_connections.clear()
api.trading_connections.update({name:FakeTradeTransport() for name in ('mt5-1','mt5-2')})


class FakeDirectory:
    async def close(self):pass
    async def options(self,kind,query='',account='',limit=20):
        values=[str(value) for value in (100,101,200) if query and str(value).startswith(query)] if kind=='accounts' else ['XAUUSD'] if account=='100' else ['GOLD']
        values=[value for value in values if query.casefold() in value.casefold()]
        return {'items':[{'value':value,'label':value,'detail':'Isolated account/group symbol'} for value in values],
                'updated_at':time.time(),'matched':len(values),'total':len(values),'has_more':False,'error':None,'connection':'connected'}
    async def spec(self,account,symbol):
        return {'account':account,'symbol':symbol,'contract_size':'100','lot_step':'0.01','minimum_lots':'0.01','maximum_lots':'100','price_tick':'0.01'}
api.account_directory=FakeDirectory()


from types import SimpleNamespace
ACCOUNT_QUOTES={}
MONITOR_FAULT=False
class FakePnlAPI:
    EnPumpModes=SimpleNamespace(PUMP_MODE_SYMBOLS=512,PUMP_MODE_GROUPS=256)
    def __init__(self):self.epoch=time.time();self.counter=time.perf_counter()
    def timestamp(self):return int((self.epoch+time.perf_counter()-self.counter)*1000)
    def Connect(self,*args):return True
    def Disconnect(self):pass
    def UserRequest(self,login):return SimpleNamespace(Login=login,Group='USD')
    def GroupRequest(self,group):return SimpleNamespace(Currency='USD',CurrencyDigits=2)
    def TimeServerRequest(self):return self.timestamp()
    def SelectedAdd(self,symbol):return True
    def TickLast(self,symbol,group):
        bid,ask=getattr(self,'quote_snapshot',ACCOUNT_QUOTES).get(symbol,(2000,2000.2))
        return [SimpleNamespace(bid=bid,ask=ask,datetime_msc=self.timestamp())]
    def PositionRequestByLogins(self,logins):
        if MONITOR_FAULT:raise RuntimeError('Isolated monitoring fault')
        self.quote_snapshot=dict(ACCOUNT_QUOTES)
        if POSITION_ROWS is not None:return list(POSITION_ROWS.values())
        return [SimpleNamespace(Position=1,Login=logins[0],Symbol='XAUUSD',Action=0,VolumeExt=1000000,Profit=125.25,Storage=-1,Comment=POSITION_COMMENTS.get(str(logins[0]),'')),
                SimpleNamespace(Position=2,Login=logins[1],Symbol='GOLD',Action=1,VolumeExt=1000000,Profit=-100.10,Storage=-.5,Comment=POSITION_COMMENTS.get(str(logins[1]),''))]
api.hedge_pnl.module=SimpleNamespace(ManagerAPI=FakePnlAPI)
# Test fixture credentials are constants and cannot connect to a real server.
original_credentials=api.hedge_pnl.settings.credentials
api.hedge_pnl.settings.credentials=lambda kind:({'server':'isolated-fixture','login':1,'password':'not-real'} if kind=='mt5' else original_credentials(kind))

SYMBOLS=('XAUFUT','BASIS2','#GOLD')

def options(kind,query='',limit=50):
    if kind=='symbols':
        rows=[dict(value=name,label=name,detail='') for name in SYMBOLS if query.casefold() in name.casefold()]
        return dict(items=rows[:limit],total=len(rows),matched=len(rows),has_more=False,updated_at=time.time(),error=None,connection='connected')
    return dict(items=[],total=0,matched=0,has_more=False,updated_at=None,error=None,connection='not_configured')

def validate(names):
    if any(name not in SYMBOLS for name in names):raise ValueError('Select an existing MT5 symbol')

api.mt5.options=options
api.mt5.validate_symbols=validate
app=api.app

from datetime import datetime,timezone
from types import SimpleNamespace
from fastapi import Depends

api.bridge.state=lambda:dict(status='connected',error=None,last_update=time.time())
api.mt5.state=lambda:dict(status='connected',error=None,last_update=time.time())
TICKS=[]
class FakeNative:
    def SymbolRequest(self,name):return SimpleNamespace(Symbol=name,Digits=2) if name in SYMBOLS else None
    def TickAdd(self,tick):TICKS.append(dict(symbol=tick.symbol,bid=tick.bid,ask=tick.ask));return True

@app.post('/__test__/price')
def emit_price(payload:dict,actor=Depends(api.operator)):
    event=dict(type='price',feed='providerPrices',source_time=datetime.now(timezone.utc).isoformat(),**payload)
    api.bridge.book.server_clock={'offset':0,'uncertainty':.0001,'observed':api.bridge.book.monotonic()}
    api.bridge.book.ingest(event)
    api.bridge.notify_prices(event)
    api.bridge.notify_quotes()
    api.mt5.set_server_clock(int(time.time()*1000),api.bridge.book.monotonic(),api.bridge.book.monotonic())
    api.mt5.publish_latest(FakeNative(),SimpleNamespace(MTTick=lambda:SimpleNamespace()),True)
    return dict(ticks=TICKS)


@app.post('/__test__/account-price')
def emit_account_price(payload:dict,actor=Depends(api.operator)):
    updates=payload.get('quotes',[payload])
    ACCOUNT_QUOTES.update({row['symbol']:(float(row['bid']),float(row['ask'])) for row in updates})
    return {'ok':True}


@app.post('/__test__/monitor-fault')
def monitor_fault(payload:dict,actor=Depends(api.operator)):
    global MONITOR_FAULT
    MONITOR_FAULT=bool(payload['enabled'])
    return {'ok':True}

CATALOG={'BID_LP':{'BID_CONTRACT'},'ASK_LP':{'ASK_CONTRACT'}}
api.bridge.catalog.directory=lambda:CATALOG

def bridge_options(kind,provider='',query='',limit=50):
    values=CATALOG.keys() if kind=='providers' else CATALOG.get(provider,set())
    rows=[dict(value=value,label=value,detail='') for value in sorted(values) if query.casefold() in value.casefold()]
    return dict(items=rows[:limit],total=len(values),matched=len(rows),has_more=False,updated_at=time.time(),error=None,connection='connected')
api.bridge.catalog.options=bridge_options


@api.app.post('/__test__/seed-concurrent-trades')
async def seed_concurrent_trades():
    global POSITION_ROWS
    from router.dual_trade import TradePair
    from router.mt5_trading import broker_comment
    import json,hashlib
    POSITION_ROWS={};CLOSE_SENDS.clear();REJECT_TICKETS.clear();CLOSE_RELEASE.clear()
    saved=api.settings.read()['manual_trade']['legs']
    with api.live_trades._db() as db:
        for number in (5,7,8,9):
            identity=f'concurrent_trade_{number:03d}'
            pair=TradePair(request_id=identity,legs=saved)
            reports=[]
            for index,leg in enumerate(pair.legs):
                ticket=number*10+index+1
                POSITION_ROWS[str(ticket)]=SimpleNamespace(Position=ticket,Login=int(leg.account),Symbol=leg.symbol,Action=0 if leg.side=='buy' else 1,VolumeExt=1000000,Profit=1 if index==0 else -.3,Storage=0,PriceOpen=2000,PriceCurrent=2001,Comment=broker_comment(identity+'-'+str(index+1)))
                reports.append({'client_order_id':identity+'-'+str(index+1),'status':'filled','order_id':str(ticket),'deal_id':str(ticket+1000),'filled_lots':'0.01','fill_price':'2000'})
            result={'request_id':identity,'operation':'open','status':'filled','created_at':time.time(),'settings':pair.model_dump(mode='json'),'context':{'server':'isolated-fixture'},'legs':reports}
            db.execute('INSERT INTO manual_pairs VALUES (?,?,?,0)',(identity,hashlib.sha256(pair.model_dump_json().encode()).hexdigest(),json.dumps(result)))
    REJECT_TICKETS.add('72');api.hedge_pnl.wake.set()
    return {'seeded':8}

@api.app.post('/__test__/release-closes')
async def release_concurrent_closes():
    CLOSE_RELEASE.set();return {'released':True}

@api.app.post('/__test__/allow-remaining-close')
def allow_remaining_close():
    REJECT_TICKETS.discard('72');return {'allowed':True}


@api.app.get('/__test__/concurrent-state')
def concurrent_state():
    return {'sends':list(CLOSE_SENDS),'remaining':list(POSITION_ROWS or {})}

@api.app.post('/__test__/shift-pnl')
def shift_concurrent_pnl():
    for position in (POSITION_ROWS or {}).values():
        if int(position.Login)==100:position.Profit=4
    api.hedge_pnl.wake.set();return {'shifted':True}
