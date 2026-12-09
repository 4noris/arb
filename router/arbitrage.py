"""Cross-LP price qualification and durable, capability-gated paired execution.

No terminal/account order is treated as proof of routing to a named LP. The
shipping Bridge adapter is unavailable until executable depth and LP reports are
verified; unsupported capabilities cannot be enabled through configuration.
"""
import asyncio
from decimal import Decimal,ROUND_FLOOR,ROUND_CEILING,localcontext
from functools import wraps
import hashlib
import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Annotated, Required, TypedDict

from pydantic import Field, model_validator
from router.operator_config import StrictModel
from router.synthetic import source_time_seconds
from router.precision_clock import epoch_time

Money=Annotated[Decimal,Field(ge=0,le=1000000000,max_digits=20,decimal_places=8,allow_inf_nan=False)]
Positive=Annotated[Decimal,Field(gt=0,le=1000000000,max_digits=20,decimal_places=8,allow_inf_nan=False)]


def precise(function):
    @wraps(function)
    def calculate(*args,**kwargs):
        with localcontext() as context:
            context.prec=80
            return function(*args,**kwargs)
    return calculate


class LPConfig(StrictModel):
    provider:str=Field(default='',max_length=100)
    symbol:str=Field(default='',max_length=100)
    instrument_id:str=Field(default='',max_length=100)
    quote_currency:str=Field(default='USD',pattern=r'^[A-Z]{3,8}$')
    account:str=Field(default='',max_length=20)
    mt5_symbol:str=Field(default='',max_length=100)
    contract_size:Positive=Decimal('100')
    lot_step:Positive=Decimal('0.01')
    price_tick:Positive=Decimal('0.00001')
    commission_per_lot:Money=Decimal('0')
    fees_per_lot:Money=Decimal('0')
    financing_per_lot:Money=Decimal('0')
    financing_buy_per_lot:Money|None=None
    financing_sell_per_lot:Money|None=None
    execution_cost_per_lot:Money=Decimal('0')
    slippage_per_unit:Money=Decimal('0')
    slippage_buy_per_unit:Money|None=None
    slippage_sell_per_unit:Money|None=None


class ArbitrageConfig(StrictModel):
    subscribed:bool=False
    lp1:LPConfig=Field(default_factory=LPConfig)
    lp2:LPConfig=Field(default_factory=LPConfig)
    lots:Positive=Decimal('0.01')
    minimum_profit:Positive=Decimal('1')
    close_cost_per_unit:Money=Decimal('0')
    costs_confirmed:bool=False
    max_quote_age_ms:int=Field(default=250,ge=10,le=5000)
    max_feed_latency_ms:int=Field(default=150,ge=1,le=5000)
    max_quote_skew_ms:int=Field(default=100,ge=1,le=5000)
    max_risk_age_ms:int=Field(default=1000,ge=100,le=5000)
    max_gross_exposure_units:Positive=Decimal('1000')
    daily_loss_limit:Positive=Decimal('100')
    cooldown_ms:int=Field(default=1000,ge=100,le=60000)
    max_pairs_per_minute:int=Field(default=5,ge=1,le=100)

    @model_validator(mode='after')
    @precise
    def validate_sources(self):
        if not self.subscribed:return self
        for lp in (self.lp1,self.lp2):
            if not all((lp.provider,lp.symbol)):
                raise ValueError('Each LP requires provider and symbol')
            if bool(lp.account)!=bool(lp.mt5_symbol):raise ValueError('Enter both the MT5 account and position symbol, or leave both blank for monitoring only')
            if lp.account and (not lp.account.isascii() or not lp.account.isdecimal() or not 0<int(lp.account)<2**64):
                raise ValueError('MT5 account mapping must use a positive numeric login')
            if any(ord(c)<32 for c in lp.provider+lp.symbol+lp.instrument_id):
                raise ValueError('LP identifiers cannot contain control characters')
        if self.lp1.provider==self.lp2.provider:raise ValueError('Choose two different LPs')
        if self.lp1.account and self.lp2.account and int(self.lp1.account)==int(self.lp2.account):raise ValueError('Map LPs to two different MT5 accounts')
        if self.lp1.quote_currency!=self.lp2.quote_currency:
            raise ValueError('An explicit FX conversion adapter is required for different quote currencies')
        units=self.lots*self.lp1.contract_size
        if self.lots%self.lp1.lot_step or units%(self.lp2.contract_size*self.lp2.lot_step):
            raise ValueError('Equal base-unit exposure must exactly match both LP lot steps')
        if units*2>self.max_gross_exposure_units:
            raise ValueError('One paired trade exceeds the gross exposure limit')
        return self


class ArbitrageInput(StrictModel):
    revision:int=Field(ge=0)
    config:ArbitrageConfig


class LiquidityInfo(TypedDict):
    bid_size_units:str|None
    ask_size_units:str|None
    firm:bool
    instrument_key:str|None


class ClockCalibration(TypedDict):
    offset:float
    uncertainty:float
    observed:float


class ExecutionReport(TypedDict,total=False):
    status:Required[str]
    filled_units:str
    order_id:str
    deal_id:str
    price:str
    retcode:int
    terminal:bool
    client_order_id:str


class ExecutionReplay(TypedDict):
    complete:bool
    legs:list[ExecutionReport]


class BridgeLPTransport:
    capabilities={name:False for name in ('lp_routing','liquidity','bounded_orders','execution_reports','reconciliation','mt5_account_mapping','exit_policy','source_clock')}
    reason='Raw Bridge sizes are available, but their executable units/firmness, LP routing, bounded orders, final reports, replay and exit policy are not verified.'

    def verified_liquidity(self,event)->LiquidityInfo|None:
        return None

    async def prepare(self,plan)->None:
        raise ValueError(self.reason)

    async def submit_leg(self,plan,index,identity)->ExecutionReport:
        raise ValueError(self.reason)

    async def reconcile(self,trade)->ExecutionReplay:
        raise ValueError(self.reason)



def capabilities_verified(capabilities):
    return all(capabilities.get(name) is True for name in BridgeLPTransport.capabilities) and all(value is True for value in capabilities.values())


def dec(value):
    number=Decimal(str(value))
    if not number.is_finite():raise ValueError('Nonfinite market value')
    return number


@precise
def finalize_trade(trade):
    rows=trade['legs'];statuses=[row['status'] for row in rows]
    trade['status']=statuses[0] if statuses[0]==statuses[1] else 'mixed'
    quantities=[dec(row.get('filled_units','0')) for row in rows]
    trade['matched_units']=str(min(quantities));trade['unmatched_units']=str(abs(quantities[0]-quantities[1]))
    if trade['status']=='filled':
        plan=trade['plan']
        buy=next(i for i,leg in enumerate(plan['legs']) if leg['side']=='buy');sell=1-buy
        buy_price,sell_price=dec(rows[buy]['price']),dec(rows[sell]['price'])
        gross=(sell_price-buy_price)*dec(trade['units'])
        modeled_net=gross-dec(plan['non_slippage_cost'])
        trade['fill_gross_edge']=str(gross);trade['fill_based_projected_net']=str(modeled_net)
        trade['fill_gross_profit']=str(gross);trade['fill_gross_edge_per_unit']=str(sell_price-buy_price)
        trade['profit_headroom']=str(modeled_net-dec(plan['config']['minimum_profit']))
        if plan.get('quotes'):
            quoted_gross=(dec(plan['quotes'][sell]['bid'])-dec(plan['quotes'][buy]['ask']))*dec(trade['units'])
            trade['observed_entry_slippage_cash']=str(quoted_gross-gross)
        if buy_price>dec(plan['entry_limits']['buy_price_cap']) or sell_price<dec(plan['entry_limits']['sell_price_floor']) or modeled_net<dec(plan['config']['minimum_profit']):
            trade['status']='execution_breach'


class ArbitrageBook:
    def __init__(self,clock=epoch_time,monotonic=time.perf_counter):
        self.clock,self.monotonic=clock,monotonic
        self.lock=threading.RLock();self.quotes={};self.sequence=0

    def clear(self):
        with self.lock:self.quotes.clear();self.sequence+=1

    def ingest(self,event,sources,liquidity=None):
        if event.get('feed')!='providerPrices':return False
        key=(event.get('provider'),event.get('symbol'))
        if key not in sources:return False
        try:
            bid,ask=dec(event['bid']),dec(event['ask'])
            if min(bid,ask)<=0:return False
            source=source_time_seconds(event.get('source_time'))
        except (ValueError,KeyError,ArithmeticError):return False
        # Raw SDK sizes have no verified unit/firmness contract. A supported
        # adapter must normalize them; zero is never interpreted as unlimited.
        sizes:LiquidityInfo={'bid_size_units':None,'ask_size_units':None,'firm':False,'instrument_key':None}
        if liquidity:
            try:
                bid_size=dec(liquidity['bid_size_units']);ask_size=dec(liquidity['ask_size_units'])
                if min(bid_size,ask_size)<0:return False
                instrument=liquidity.get('instrument_key')
                sizes={
                    'bid_size_units':str(bid_size),'ask_size_units':str(ask_size),
                    'firm':liquidity.get('firm') is True,
                    'instrument_key':instrument if isinstance(instrument,str) and 0<len(instrument)<=200 and not any(ord(c)<32 for c in instrument) else None,
                }
            except (ValueError,KeyError,ArithmeticError):return False
        raw={}
        for raw_field,target in (('bid_size','raw_bid_size'),('offer_size','raw_ask_size')):
            try:raw[target]=str(dec(event[raw_field])) if dec(event[raw_field])>=0 else None
            except (ValueError,KeyError,ArithmeticError,TypeError):raw[target]=None
        identity=(str(bid),str(ask),event.get('source_time'),sizes['bid_size_units'],sizes['ask_size_units'],sizes['firm'],sizes['instrument_key'],raw['raw_bid_size'],raw['raw_ask_size'])
        with self.lock:
            previous=self.quotes.get(key)
            if previous and (previous['identity']==identity or source is not None and previous['source_epoch'] is not None and source<previous['source_epoch']):return False
            self.sequence+=1
            self.quotes[key]={'bid':str(bid),'ask':str(ask),'source_epoch':source,
                'source_time':event.get('source_time'),'observed':self.monotonic(),'received_at':self.clock(),
                'identity':identity,'sequence':self.sequence,**sizes,**raw}
        return True

    def snapshot(self,config:ArbitrageConfig,connected:bool,calibration:ClockCalibration|None):
        output=[]
        clock=calibration if calibration is not None and self.monotonic()-calibration['observed']<=90 else None
        with self.lock:
            for lp in (config.lp1,config.lp2):
                stored=self.quotes.get((lp.provider,lp.symbol))
                if not stored:
                    output.append(None);continue
                age=max(0,(self.monotonic()-stored['observed'])*1000)
                if clock is not None and stored['source_epoch'] is not None:
                    source_age=(self.clock()+clock['offset']-stored['source_epoch'])*1000
                    uncertainty=clock['uncertainty']*1000
                    latency=(stored['received_at']+clock['offset']-stored['source_epoch'])*1000
                    fresh=connected and -uncertainty<=source_age and source_age+uncertainty<=config.max_quote_age_ms and age<=config.max_quote_age_ms
                else:
                    source_age=latency=None
                    uncertainty=clock['uncertainty']*1000 if clock is not None else None
                    fresh=False
                output.append({**{k:v for k,v in stored.items() if k not in ('observed','identity')},
                    'age_ms':age,'source_age_ms':source_age,'feed_latency_ms':latency,'clock_uncertainty_ms':uncertainty,
                    'fresh':bool(fresh),'clock_verified':clock is not None,'provider':lp.provider,'symbol':lp.symbol})
        return output


@precise
def evaluate(config,quotes,risk,capabilities,killed=False):
    units=config.lots*config.lp1.contract_size
    lots=[config.lots,units/config.lp2.contract_size]
    lps=(config.lp1,config.lp2)
    close_cost=config.close_cost_per_unit*units
    market=[]
    if not config.subscribed:market.append('LP monitoring is not configured')
    if not all(quotes):market.append('Waiting for both LP quotes')
    for index,q in enumerate(quotes):
        if not q:continue
        if not q['fresh']:market.append(f'LP{index+1} quote is stale or source clock is unverified')
        if dec(q['bid'])>dec(q['ask']):market.append(f'LP{index+1} market is crossed')
        if dec(q['bid'])%lps[index].price_tick or dec(q['ask'])%lps[index].price_tick:
            market.append(f'LP{index+1} quote does not match its price increment')
        latency=q['feed_latency_ms'];uncertainty=q['clock_uncertainty_ms']
        if latency is None or uncertainty is None or latency+uncertainty>config.max_feed_latency_ms or latency< -uncertainty:
            market.append(f'LP{index+1} feed latency is outside its limit')
    if all(quotes):
        stamps=[q['source_epoch'] for q in quotes]
        uncertainty=sum(q['clock_uncertainty_ms'] or 0 for q in quotes)
        if any(stamp is None for stamp in stamps) or abs(stamps[0]-stamps[1])*1000+uncertainty>config.max_quote_skew_ms:
            market.append('LP quote timestamps are not aligned')
    shared=list(market)
    if all(quotes):
        instruments=[quote.get('instrument_key') for quote in quotes]
        if not instruments[0] or instruments[0]!=instruments[1]:
            shared.append('LP contract equivalence is not verified by source metadata')
    if killed:shared.append('Emergency stop is active')
    if not config.costs_confirmed:shared.append('Full-cycle cost schedule is not confirmed')
    for name in set(BridgeLPTransport.capabilities)|set(capabilities):
        if capabilities.get(name) is not True:shared.append('Unverified capability: '+name.replace('_',' '))
    risk_valid=risk.get('valid') and risk.get('age_ms',float('inf'))<=config.max_risk_age_ms
    if not risk_valid:shared.append('Account exposure and daily-loss snapshot is unavailable or stale')
    else:
        if risk.get('currency')!=config.lp1.quote_currency:shared.append('Risk and quote currencies do not match')
        if dec(risk['gross_units'])+units*2>config.max_gross_exposure_units:shared.append('Maximum gross exposure would be exceeded')
    best=None
    if not market:
        best_ask=min(range(2),key=lambda i:dec(quotes[i]['ask']))
        best_bid=max(range(2),key=lambda i:dec(quotes[i]['bid']))
        best={'ask':quotes[best_ask]['ask'],'ask_lp':best_ask+1,'bid':quotes[best_bid]['bid'],'bid_lp':best_bid+1}
    directions=[]
    cost_models={}
    for label,buy,sell in (('A',0,1),('B',1,0)):
        costs=[];slippages=[]
        for index,(lp,quantity) in enumerate(zip(lps,lots)):
            financing=lp.financing_buy_per_lot if index==buy else lp.financing_sell_per_lot
            if financing is None:financing=lp.financing_per_lot
            slippage=lp.slippage_buy_per_unit if index==buy else lp.slippage_sell_per_unit
            if slippage is None:slippage=lp.slippage_per_unit
            slippages.append(slippage)
            costs.append({'provider':lp.provider,'side':'buy' if index==buy else 'sell',
                'commission':str(lp.commission_per_lot*quantity),'fees':str(lp.fees_per_lot*quantity),
                'financing':str(financing*quantity),'execution':str(lp.execution_cost_per_lot*quantity),
                'slippage':str(slippage*units)})
        cost_models[label]=costs
        total=sum((dec(value) for row in costs for key,value in row.items() if key not in ('provider','side')),Decimal(0))+close_cost
        slippage_cash=sum(slippages,Decimal(0))*units
        reasons=list(shared)
        if risk_valid and dec(risk['daily_loss'])+total>=config.daily_loss_limit:
            reasons.append('Daily loss limit or cost reserve would be exceeded')
        gross_edge=dec(quotes[sell]['bid'])-dec(quotes[buy]['ask']) if all(quotes) else None
        gross=gross_edge*units if gross_edge is not None else None
        net=gross-total if gross is not None else None
        buy_cap=sell_floor=bounded_net=close_now_exit=close_now_net=None
        if all(quotes):
            buy_cap=((dec(quotes[buy]['ask'])+slippages[buy])/lps[buy].price_tick).to_integral_value(rounding=ROUND_FLOOR)*lps[buy].price_tick
            sell_floor=((dec(quotes[sell]['bid'])-slippages[sell])/lps[sell].price_tick).to_integral_value(rounding=ROUND_CEILING)*lps[sell].price_tick
            bounded_net=(sell_floor-buy_cap)*units-(total-slippage_cash)
            close_now_exit=(dec(quotes[sell]['ask'])-dec(quotes[buy]['bid']))*units
            # Replace the assumed future exit reserve with the actual opposite
            # quotes; do not subtract entry or exit spreads a second time.
            close_now_net=gross-close_now_exit-(total-close_cost)
            if buy_cap<dec(quotes[buy]['ask']) or sell_floor>dec(quotes[sell]['bid']) or min(buy_cap,sell_floor)<=0:
                reasons.append('Bounded entry prices are not marketable on the configured tick grid')
        if net is None or net<config.minimum_profit or bounded_net is None or bounded_net<config.minimum_profit:
            reasons.append('Projected net profit is below the minimum')
        for index,side in ((buy,'ask'),(sell,'bid')):
            q=quotes[index];size=q.get(side+'_size_units') if q else None
            if not q or not q.get('firm') or size is None:reasons.append(f'LP{index+1} executable {side} liquidity is unavailable')
            elif dec(size)<units:reasons.append(f'LP{index+1} executable {side} liquidity is insufficient')
        directions.append({'direction':label,'buy_lp':buy+1,'sell_lp':sell+1,
            'gross_edge':str(gross_edge) if gross_edge is not None else None,'gross_profit':str(gross) if gross is not None else None,
            'total_cost':str(total),'net_profit':str(net) if net is not None else None,
            'break_even_edge':str(total/units),'required_edge':str((total+config.minimum_profit)/units),
            'buy_price_cap':str(buy_cap) if buy_cap is not None else None,'sell_price_floor':str(sell_floor) if sell_floor is not None else None,
            'net_at_entry_limits':str(bounded_net) if bounded_net is not None else None,
            'close_now_exit_cost':str(close_now_exit) if close_now_exit is not None else None,
            'close_now_net':str(close_now_net) if close_now_net is not None else None,
            'executable':not reasons,'blockers':reasons,'price_signal':net is not None and net>=config.minimum_profit})
    return {'directions':directions,'costs':cost_models,'close_cost':str(close_cost),'best_prices':best,
            'units':str(units),'lots':[str(value) for value in lots],'currency':config.lp1.quote_currency}


class ArbitrageJournal:
    def __init__(self,path):
        self.path=str(path)
        with self.db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS arbitrage_trades(id TEXT PRIMARY KEY,fingerprint TEXT UNIQUE NOT NULL,created REAL NOT NULL,updated REAL NOT NULL,status TEXT NOT NULL,payload TEXT NOT NULL)')

    @contextmanager
    def db(self):
        db=sqlite3.connect(self.path,timeout=5)
        try:
            db.execute('PRAGMA synchronous=FULL')
            with db:yield db
        finally:db.close()

    def pending(self):
        with self.db() as db:return bool(db.execute("SELECT 1 FROM arbitrage_trades WHERE status NOT IN ('filled','rejected','reviewed') LIMIT 1").fetchone())

    def get(self,identity):
        with self.db() as db:row=db.execute('SELECT payload FROM arbitrage_trades WHERE id=?',(identity,)).fetchone()
        return json.loads(row[0]) if row else None

    def recent(self,limit=30):
        with self.db() as db:return [json.loads(row[0]) for row in db.execute('SELECT payload FROM arbitrage_trades ORDER BY created DESC LIMIT ?',(limit,))]

    def reserve(self,trade):
        with self.db() as db:
            try:db.execute('INSERT INTO arbitrage_trades VALUES(?,?,?,?,?,?)',(trade['id'],trade['fingerprint'],trade['created_at'],trade['created_at'],'unknown',json.dumps(trade)))
            except sqlite3.IntegrityError:return False
        return True

    def save(self,trade):
        trade['updated_at']=time.time()
        with self.db() as db:db.execute('UPDATE arbitrage_trades SET updated=?,status=?,payload=? WHERE id=?',(trade['updated_at'],trade['status'],json.dumps(trade),trade['id']))

    def risk_reservations(self,sample_started):
        with self.db() as db:
            rows=db.execute("SELECT payload FROM arbitrage_trades WHERE status NOT IN ('filled','rejected','reviewed') OR (status IN ('filled','reviewed') AND updated>=?)",(sample_started,)).fetchall()
        return sum((dec(json.loads(row[0])['units'])*2 for row in rows),Decimal(0))

    def minute_count(self):
        with self.db() as db:return db.execute('SELECT COUNT(*) FROM arbitrage_trades WHERE created>=?',(time.time()-60,)).fetchone()[0]


class ArbitrageEngine:
    def __init__(self,settings,bridge,journal,risk,kill,transport=None):
        self.settings,self.bridge,self.journal,self.risk,self.kill=settings,bridge,journal,risk,kill
        self.transport=transport or BridgeLPTransport()
        self.book=ArbitrageBook(monotonic=getattr(bridge.book,'monotonic',time.monotonic));self.armed=False;self.reason='Automatic execution is off'
        self.generation=0;self.lock=threading.RLock();self.operation=asyncio.Lock()
        self.next_send=0.;self.cache={};self.last_feed_connected=False
        self.loop=None;self.changed=None
        self.refresh()

    def refresh(self):
        stored=self.settings.read().get('arbitrage',{})
        with self.lock:
            self.config=ArbitrageConfig.model_validate(stored.get('config',{}))
            self.revision=stored.get('revision',0);self.disarm('Settings changed; explicit rearming is required')
            self.book.clear()

    def sources(self):
        with self.lock:return {(lp.provider,lp.symbol) for lp in (self.config.lp1,self.config.lp2) if self.config.subscribed}

    def on_quote(self,event):
        if event.get('type')=='feed_reset':
            self.book.clear();self.disarm('Bridge session reset; explicit rearming is required');return
        liquidity=None
        if self.transport.capabilities.get('liquidity') and hasattr(self.transport,'verified_liquidity'):
            liquidity=self.transport.verified_liquidity(event)
        changed=self.book.ingest(event,self.sources(),liquidity)
        if changed and self.loop and self.changed:
            try:self.loop.call_soon_threadsafe(self.changed.set)
            except RuntimeError:pass

    def disarm(self,reason='Automatic execution is off'):
        with self.lock:self.armed=False;self.generation+=1;self.reason=reason

    def clock_calibration(self)->ClockCalibration|None:
        with self.bridge.book.lock:
            clock=self.bridge.book.server_clock
            if clock is None:return None
            return {'offset':clock['offset'],'uncertainty':clock['uncertainty'],'observed':clock['observed']}

    def snapshot(self):
        with self.lock:
            config=self.config;revision=self.revision
        connected=self.bridge.state()['status']=='connected'
        if connected and not self.armed and self.reason.startswith('Bridge feed disconnected'):
            self.reason='Select two LP feeds for monitoring' if not config.subscribed else 'Bridge connected; automatic execution is off'
        if not connected:
            if self.last_feed_connected:self.book.clear()
            self.disarm('Bridge feed disconnected; explicit rearming is required')
        self.last_feed_connected=connected
        calibration=self.clock_calibration()
        quotes=self.book.snapshot(config,connected,calibration)
        risk=self.risk.snapshot()
        if risk.get('revision')!=revision:risk={**risk,'valid':False,'reason':'Risk data belongs to a different strategy revision'}
        if risk.get('valid'):
            risk={**risk,'gross_units':str(dec(risk['gross_units'])+self.journal.risk_reservations(risk['sample_started']))}
        killed=self.kill()
        if killed:self.disarm('Emergency stop is active')
        if risk.get('valid') and dec(risk['daily_loss'])>=config.daily_loss_limit:
            self.disarm('Daily loss limit reached; explicit rearming is required')
        if self.armed and (not risk.get('valid') or risk.get('age_ms',float('inf'))>config.max_risk_age_ms):
            self.disarm('Risk snapshot is unavailable or stale; explicit rearming is required')
        evaluation=evaluate(config,quotes,risk,self.transport.capabilities,killed)
        if self.journal.pending():
            self.disarm('A paired order has an unresolved or unmatched outcome')
            for row in evaluation['directions']:row['executable']=False;row['blockers'].append('Paired-order reconciliation is required')
        return {'revision':revision,'config':config.model_dump(mode='json'),'armed':self.armed,'reason':self.reason,
            'capabilities':self.transport.capabilities,'transport_reason':getattr(self.transport,'reason',None),
            'quotes':quotes,'risk':risk,'bridge_connected':connected,'now':time.time(),**evaluation}

    async def arm(self,enabled):
        async with self.operation:
            if not enabled:self.disarm();return self.snapshot()
            state=self.snapshot()
            if not capabilities_verified(self.transport.capabilities):raise ValueError(getattr(self.transport,'reason',None) or 'Required LP execution capabilities are not verified')
            if not self.config.subscribed or self.kill() or self.journal.pending():raise ValueError('Configure feeds, release emergency stop and reconcile previous orders before arming')
            if not state['risk'].get('valid') or state['risk'].get('age_ms',float('inf'))>self.config.max_risk_age_ms:raise ValueError('A current MT5 risk snapshot is required')
            if dec(state['risk']['daily_loss'])>=self.config.daily_loss_limit:raise ValueError('Daily loss limit reached')
            self.armed=True;self.reason='Armed; waiting for an executable net edge'
            return self.snapshot()

    async def tick(self):
        async with self.operation:
            state=self.snapshot()
            if not self.armed or time.perf_counter()<self.next_send:return
            if self.journal.minute_count()>=self.config.max_pairs_per_minute:
                self.disarm('Paired-order rate limit reached');return
            candidates=[row for row in state['directions'] if row['executable']]
            if not candidates:return
            chosen=max(candidates,key=lambda row:dec(row['net_profit']))
            generation=self.generation
            plan={'direction':chosen['direction'],'config_revision':state['revision'],'config':state['config'],
                  'quotes':state['quotes'],'lots':state['lots'],'units':state['units'],'estimated_net':chosen['net_profit'],
                  'entry_limits':{'buy_price_cap':chosen['buy_price_cap'],'sell_price_floor':chosen['sell_price_floor']},
                  'non_slippage_cost':str(dec(chosen['total_cost'])-sum((dec(row['slippage']) for row in state['costs'][chosen['direction']]),Decimal(0))),
                  'legs':[{'provider':lp.provider,'symbol':lp.symbol,'side':'buy' if i+1==chosen['buy_lp'] else 'sell',
                           'lots':state['lots'][i],'units':state['units']} for i,lp in enumerate((self.config.lp1,self.config.lp2))]}
            try:await asyncio.wait_for(self.transport.prepare(plan),3)
            except Exception:self.disarm('LP preflight failed; no paired order was admitted');return
            latest=self.snapshot()
            current=next(row for row in latest['directions'] if row['direction']==chosen['direction'])
            # Never execute an old opportunity after preflight or a control change.
            if generation!=self.generation or not self.armed or not current['executable'] or [q['sequence'] for q in state['quotes']]!=[q['sequence'] for q in latest['quotes']]:return
            identity=[state['revision'],chosen['direction'],[q['source_time'] for q in state['quotes']],[(q['bid'],q['ask']) for q in state['quotes']]]
            fingerprint=hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest()
            trade={'id':'arb-'+fingerprint[:24],'fingerprint':fingerprint,'created_at':time.time(),'status':'unknown',
                   'units':state['units'],'estimated_net':chosen['net_profit'],'plan':plan,
                   'legs':[{'id':'arb-'+fingerprint[:24]+'-'+str(i+1),'status':'unknown'} for i in range(2)]}
            if not self.journal.reserve(trade):return
            self.next_send=time.perf_counter()+self.config.cooldown_ms/1000
            # The FULL journal commit can outlive an opportunity. Revalidate
            # after durability, without treating our own new intent as an
            # unrelated unresolved pair or double-reserving its exposure.
            raw_risk=self.risk.snapshot()
            reserved=self.journal.risk_reservations(raw_risk['sample_started']) if raw_risk.get('valid') else Decimal(0)
            calibration=self.clock_calibration()
            final_quotes=self.book.snapshot(self.config,self.bridge.state()['status']=='connected',calibration)
            valid=(generation==self.generation and self.armed and not self.kill()
                   and capabilities_verified(self.transport.capabilities)
                   and raw_risk.get('valid') and raw_risk.get('revision')==state['revision']
                   and raw_risk.get('currency')==self.config.lp1.quote_currency
                   and raw_risk.get('age_ms',float('inf'))<=self.config.max_risk_age_ms
                   and dec(raw_risk.get('gross_units','0'))+reserved<=self.config.max_gross_exposure_units
                   and dec(raw_risk.get('daily_loss','0'))+dec(chosen['total_cost'])<self.config.daily_loss_limit
                   and all(q and q['fresh'] for q in final_quotes)
                   and [q['sequence'] for q in final_quotes]==[q['sequence'] for q in state['quotes']])
            if not valid:
                for row in trade['legs']:row.update(status='rejected',filled_units='0',terminal=True,sent=False)
                trade['reason']='Opportunity or controls changed during journal commit; neither leg sent'
                finalize_trade(trade);self.journal.save(trade)
                return
            async def send(index):
                row=trade['legs'][index]
                row['dispatch_at']=time.time()
                try:
                    report=await asyncio.wait_for(self.transport.submit_leg(plan,index,row['id']),5)
                    row['last_report']={key:value for key,value in report.items() if key in ('status','filled_units','order_id','deal_id','price','retcode','terminal')}
                    if report.get('status') not in ('filled','partial','rejected','unknown'):raise ValueError('A submit acknowledgement is not a fill')
                    amount=dec(report.get('filled_units','0'))
                    expected=dec(plan['units'])
                    if report['status']=='filled' and amount!=expected:raise ValueError('Filled quantity does not match the request')
                    if report['status']=='partial' and not 0<amount<expected:raise ValueError('Invalid partial fill quantity')
                    if report['status']=='rejected' and amount!=0:raise ValueError('A rejection cannot erase executed quantity')
                    if report['status'] in ('filled','partial') and dec(report.get('price','0'))<=0:raise ValueError('An authoritative fill price is required')
                    row.update({key:value for key,value in report.items() if key in ('status','filled_units','order_id','deal_id','price','retcode','terminal')})
                    if row['status'] in ('filled','rejected'):row['terminal']=True
                except Exception:row['status']='unknown'
                self.journal.save(trade)
            await asyncio.gather(send(0),send(1))
            finalize_trade(trade)
            self.journal.save(trade)
            if trade['status']!='filled':self.disarm('LP partial fill, rejection or uncertain result; review broker reports')

    async def reconcile(self,identity,acknowledge=False):
        async with self.operation:
            self.disarm('LP order reconciliation; explicit rearming is required')
            if not self.transport.capabilities.get('reconciliation') or not hasattr(self.transport,'reconcile'):
                raise ValueError('Authoritative LP order replay is not available on this Bridge adapter')
            trade=self.journal.get(identity)
            if not trade:raise ValueError('Paired order not found')
            replay=await asyncio.wait_for(self.transport.reconcile(trade),10)
            if replay.get('complete') is not True or len(replay.get('legs',[]))!=2:
                raise ValueError('A complete authoritative two-leg replay is required')
            for previous,report in zip(trade['legs'],replay['legs']):
                if report.get('client_order_id')!=previous['id']:raise ValueError('LP replay order identity does not match')
                status=report.get('status');amount=dec(report.get('filled_units','0'));expected=dec(trade['units'])
                if status not in ('filled','partial','rejected','unknown') or amount<0:raise ValueError('Invalid LP replay result')
                if status=='filled' and amount!=expected or status=='partial' and not 0<amount<expected or status=='rejected' and amount!=0:
                    raise ValueError('LP replay quantities are inconsistent')
                if status in ('filled','partial') and dec(report.get('price','0'))<=0:raise ValueError('LP replay fill price is unavailable')
                previous.update({key:value for key,value in report.items() if key in ('status','filled_units','order_id','deal_id','price','terminal')})
            finalize_trade(trade)
            known=all(row.get('terminal') is True and row['status'] in ('filled','partial','rejected') for row in trade['legs'])
            if trade['status'] in ('filled','rejected') and not known:trade['status']='unknown'
            if acknowledge:
                if not known:raise ValueError('Unknown or working LP orders cannot be acknowledged away')
                trade['status']='reviewed';trade['exposure_acknowledged_at']=time.time()
            trade['reconciled_at']=time.time();self.journal.save(trade)
            return trade

    async def run(self):
        self.loop=asyncio.get_running_loop();self.changed=asyncio.Event()
        try:
            while True:
                self.changed.clear()
                try:await self.tick()
                except Exception:self.disarm('Arbitrage evaluation failed; review connection and account state')
                try:await asyncio.wait_for(self.changed.wait(),.02 if self.armed else .2)
                except asyncio.TimeoutError:pass
        finally:self.disarm('Service stopped; explicit rearming is required')
