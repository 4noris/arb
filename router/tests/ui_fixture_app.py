"""Isolated UI fixture only. Never imported by the production service."""
import time
import router.api as api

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
    api.bridge.book.ingest(dict(type='price',feed='providerPrices',source_time=datetime.now(timezone.utc).isoformat(),**payload))
    api.bridge.notify_quotes()
    api.mt5.set_server_clock(int(time.time()*1000),api.bridge.book.monotonic(),api.bridge.book.monotonic())
    api.mt5.publish_latest(FakeNative(),SimpleNamespace(MTTick=lambda:SimpleNamespace()),True)
    return dict(ticks=TICKS)

CATALOG={'BID_LP':{'BID_CONTRACT'},'ASK_LP':{'ASK_CONTRACT'}}
api.bridge.catalog.directory=lambda:CATALOG

def bridge_options(kind,provider='',query='',limit=50):
    values=CATALOG.keys() if kind=='providers' else CATALOG.get(provider,set())
    rows=[dict(value=value,label=value,detail='') for value in sorted(values) if query.casefold() in value.casefold()]
    return dict(items=rows[:limit],total=len(values),matched=len(rows),has_more=False,updated_at=time.time(),error=None,connection='connected')
api.bridge.catalog.options=bridge_options
