"""Synthetic definitions and a bounded latest-quote cache, independent of browser clients."""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import re
import threading
import time
from typing import Literal
from pydantic import Field, field_validator, model_validator
from router.operator_config import StrictModel, Nonnegative


class PriceSource(StrictModel):
    provider: str = Field(default="", max_length=100)
    symbol: str = Field(default="", max_length=100)
    field: Literal["bid", "ask"] = "bid"

    @field_validator('provider','symbol')
    @classmethod
    def no_control_characters(cls,value):
        if any(ord(char)<32 for char in value) or any(char in value for char in '*?'):raise ValueError('Use exact source names without control characters or wildcard masks')
        return value


class SyntheticDefinition(StrictModel):
    name: str = Field(pattern=r"^[^\x00-\x1f]{1,100}$")
    bid: PriceSource = Field(default_factory=PriceSource)
    ask: PriceSource = Field(default_factory=lambda: PriceSource(field="ask"))
    subscribed: bool = False
    publish_to_mt5: bool = False
    max_age_ms: int = Field(default=2000, ge=100, le=60000)
    min_spread_floor: Nonnegative = Decimal("0.01")
    tolerance: Nonnegative = Decimal("0.01")

    @model_validator(mode="after")
    def complete(self):
        if self.subscribed and not all((self.bid.provider,self.bid.symbol,self.ask.provider,self.ask.symbol)):
            raise ValueError("A subscribed synthetic needs complete bid and ask source mappings")
        if self.publish_to_mt5 and not self.subscribed:
            raise ValueError("Subscribe the synthetic before enabling MT5 publishing")
        return self


class SyntheticInput(StrictModel):
    revision: int = Field(ge=0)
    definitions: list[SyntheticDefinition] = Field(max_length=100)

    @model_validator(mode="after")
    def unique(self):
        names=[s.name.casefold() for s in self.definitions]
        if len(names)!=len(set(names)):raise ValueError("Synthetic symbol names must be unique")
        return self


def load_registry(settings):
    stored=settings.read()
    if 'synthetics' in stored:
        values=stored['synthetics']
        return SyntheticInput.model_validate(values).model_dump(mode='json')
    # Preserve the existing single-symbol mapping without changing its stored credentials/config.
    old=stored.get('market',{})
    bid=PriceSource(provider=old.get('future_provider',''),symbol=old.get('future_symbol',''))
    ask=PriceSource(provider=old.get('spot_provider',''),symbol=old.get('spot_symbol',''),field='ask')
    complete=all((bid.provider,bid.symbol,ask.provider,ask.symbol))
    definition=SyntheticDefinition(name=old.get('symbol','XAUFUT'),bid=bid,ask=ask,subscribed=complete,max_age_ms=old.get('max_age_ms',2000),tolerance=old.get('tolerance','0.01'))
    return dict(revision=0,definitions=[definition.model_dump(mode='json')])


def save_registry(settings,item):
    with settings.lock:
        if load_registry(settings)['revision']!=item.revision:
            raise ValueError("Synthetic mappings changed in another session. Reload before saving.")
        value=dict(revision=item.revision+1,definitions=[s.model_dump(mode='json') for s in item.definitions])
        settings.save('synthetics',value)
        return value


def source_time_seconds(value):
    """Only known UTC ISO or standard JS /Date(unix_ms)/ encodings; never guess .NET ticks."""
    if not isinstance(value,str):return None
    try:
        match=re.fullmatch(r"/Date\((-?[0-9]+)\)/",value)
        if match:return int(match[1])/1000
        parsed=datetime.fromisoformat(value.replace('Z','+00:00'))
        return parsed.timestamp() if parsed.utcoffset() is not None else None
    except (ValueError,OverflowError):return None


class SyntheticBook:
    def __init__(self,registry,clock=None,monotonic=time.perf_counter):
        from router.precision_clock import epoch_time
        clock=clock or epoch_time
        self.lock=threading.RLock();self.clock=clock;self.monotonic=monotonic
        self.server_clock=None
        self.sequence=0;self.configure(registry)

    def reset_clock(self):
        with self.lock:self.server_clock=None

    def synchronize_clock(self,event):
        start=source_time_seconds(event.get('started_at'));end=source_time_seconds(event.get('received_at'))
        samples=[entry for entry in event.get('dates',[]) if entry.get('path')=='/result/time']
        server=source_time_seconds(samples[0].get('utc')) if len(samples)==1 else None
        if start is None or end is None or server is None or not 0<=end-start<=2:return False
        offset=server-(start+end)/2
        if abs(offset)>300:return False
        with self.lock:self.server_clock=dict(offset=offset,uncertainty=(end-start)/2,observed=self.monotonic())
        return True

    def configure(self,registry):
        with self.lock:
            self.registry=registry
            self.definitions={d['name']:d for d in registry['definitions']}
            self.output_requested=any(d['subscribed'] and d['publish_to_mt5'] for d in self.definitions.values())
            self.needed={(d[side]['provider'],d[side]['symbol']) for d in self.definitions.values() if d['subscribed'] for side in ('bid','ask')}
            self.quotes={};self.sequence+=1
            self.configured_sequence=self.sequence

    def ingest(self,event):
        if event.get('type')!='price':return False
        with self.lock:
            if event.get('feed')=='providerPrices':
                key=(event.get('provider'),event.get('symbol'))
                if key not in self.needed:return False
                key=('providerPrices',)+key
            elif event.get('feed')=='basePrices':
                if event.get('symbol') not in self.definitions or not self.definitions[event['symbol']]['subscribed']:return False
                key=('basePrices','HUB',event['symbol'])
            else:return False
            try:
                bid=Decimal(str(event['bid']));ask=Decimal(str(event['ask']))
                if not bid.is_finite() or not ask.is_finite() or min(bid,ask)<=0:return False
            except (ValueError,InvalidOperation,KeyError):return False
            identity=(bid,ask,str(event.get('source_time')))
            previous=self.quotes.get(key)
            if previous and previous['identity']==identity:return False
            self.sequence+=1
            self.quotes[key]=dict(bid=str(bid),ask=str(ask),source_time=event.get('source_time'),source_epoch=source_time_seconds(event.get('source_time')),received_at=self.clock(),observed=self.monotonic(),identity=identity,sequence=self.sequence)
            return True

    def _quote(self,key,definition,connected):
        q=self.quotes.get(key)
        if not q:return None
        age=max(0,round((self.monotonic()-q['observed'])*1000))
        calibration=self.server_clock
        synchronized=calibration is not None and self.monotonic()-calibration['observed']<=90
        offset=calibration['offset'] if synchronized else 0
        uncertainty=calibration['uncertainty']*1000 if synchronized else 0
        source_age=None if q['source_epoch'] is None else (self.clock()+offset-q['source_epoch'])*1000
        source_verified=source_age is not None and -100-uncertainty<=source_age and source_age+uncertainty<=definition['max_age_ms'] and (calibration is None or synchronized)
        remaining=min(definition['max_age_ms']-age,definition['max_age_ms']-source_age-uncertainty) if source_verified else 0
        return dict(bid=q['bid'],ask=q['ask'],spread=str(Decimal(q['ask'])-Decimal(q['bid'])),received_at=q['received_at'],age_ms=age,valid_for_ms=max(0,int(remaining)),stale=not connected or age>definition['max_age_ms'] or source_age is not None and not source_verified,source_time=q['source_time'],timestamp_verified=source_verified,sequence=q['sequence'])

    def snapshot(self,connected):
        with self.lock:
            rows=[]
            for name,d in self.definitions.items():
                bid=self._quote(('providerPrices',d['bid']['provider'],d['bid']['symbol']),d,connected)
                ask=self._quote(('providerPrices',d['ask']['provider'],d['ask']['symbol']),d,connected)
                hub=self._quote(('basePrices','HUB',name),d,connected)
                expected=dict(bid=bid[d['bid']['field']] if bid and not bid['stale'] else None,ask=ask[d['ask']['field']] if ask and not ask['stale'] else None)
                receiving=bool(d['subscribed'] and connected and bid and ask and not bid['stale'] and not ask['stale'])
                crossed=Decimal(expected['bid'])>=Decimal(expected['ask'])-Decimal(d['min_spread_floor']) if all(expected.values()) else None
                mismatch=bool(abs(Decimal(hub['bid'])-Decimal(expected['bid']))>Decimal(d['tolerance']) or abs(Decimal(hub['ask'])-Decimal(expected['ask']))>Decimal(d['tolerance'])) if hub and not hub['stale'] and all(expected.values()) else None
                reason='Not subscribed' if not d['subscribed'] else 'Hub disconnected' if not connected else 'Waiting for LP quotes' if not bid or not ask else 'Stale source' if not receiving else 'Crossed or locked' if crossed else 'Receiving'
                sequence=max([self.configured_sequence]+[q['sequence'] for q in (bid,ask,hub) if q])
                spread=str(Decimal(expected['ask'])-Decimal(expected['bid'])) if all(expected.values()) else None
                rows.append(dict(name=name,sequence=sequence,definition=d,spread=spread,quotes=dict(bid=bid,ask=ask,hub=hub),expected=expected,receiving=receiving,crossed=crossed,mismatch=mismatch,reason=reason,can_publish=bool(d['publish_to_mt5'] and receiving and not crossed and bid['timestamp_verified'] and ask['timestamp_verified'])))
            return dict(revision=self.registry['revision'],sequence=self.sequence,symbols=rows)
