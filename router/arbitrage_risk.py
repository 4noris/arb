"""Account-wide daily trading loss and symbol exposure for the LP strategy.

Reads use their own Manager connection and never share order-owner threads.
"""
from datetime import datetime, timezone
from decimal import Decimal
import time

from router.arbitrage import ArbitrageConfig,dec
from router.hedge_pnl import HedgePnLMonitor,request_rows


class RiskSettings:
    def __init__(self,settings):self.settings=settings
    def credentials(self,kind):return self.settings.credentials(kind)
    def read(self):
        stored=self.settings.read().get('arbitrage',{})
        cfg=ArbitrageConfig.model_validate(stored.get('config',{}))
        legs=[{'connection':'mt5-'+str(i+1),'account':lp.account,'symbol':lp.mt5_symbol,
               'side':'buy' if i==0 else 'sell','lots':'0.01'} for i,lp in enumerate((cfg.lp1,cfg.lp2))] if cfg.subscribed and all((cfg.lp1.account,cfg.lp1.mt5_symbol,cfg.lp2.account,cfg.lp2.mt5_symbol)) else []
        return {'manual_trade':{'revision':stored.get('revision',0),'legs':legs}}


class ArbitrageRiskMonitor(HedgePnLMonitor):
    def __init__(self,settings,module=None):
        self.original_settings=settings
        self.contracts=None
        super().__init__(RiskSettings(settings),module,interval_ms=500,include_quotes=False)

    def _disconnect(self):
        super()._disconnect()
        self.contracts=None

    def _on_positions(self,positions):
        expected={int(leg['account']) for leg in self.settings.read()['manual_trade']['legs']}
        if any(int(position.Login) not in expected for position in positions):
            raise ValueError('Risk snapshot contains an unexpected MT5 account')
        self.account_floating=sum((dec(position.Profit)+dec(position.Storage) for position in positions),Decimal(0))

    def snapshot(self):
        snapshot=super().snapshot()
        cfg=self.original_settings.credentials('mt5')
        revision=self.original_settings.read().get('arbitrage',{}).get('revision',0)
        same_session=self.version==(cfg.get('server'),cfg.get('login'),cfg.get('password'))
        snapshot['valid']=bool(snapshot.get('valid') and snapshot['status']=='live' and snapshot.get('revision')==revision and same_session)
        return snapshot

    def _sample(self):
        started=time.time()
        value=super()._sample()
        if value['status']!='live':return {**value,'valid':False}
        api=self.api
        if api is None:return {**value,'status':'unavailable','valid':False,'reason':'MT5 risk connection is unavailable'}
        stored=self.original_settings.read().get('arbitrage',{})
        config=ArbitrageConfig.model_validate(stored.get('config',{}))
        if stored.get('revision',0)!=value['revision']:return {'status':'refreshing','valid':False,'accounts':[],'sampled_at':None}
        if value['currency']!=config.lp1.quote_currency:
            return {**value,'valid':False,'reason':'MT5 deposit currencies must match the LP quote/cost currency.'}
        if not self.contracts or self.contracts[0]!=value['revision'] or time.monotonic()-self.contracts[1]>5:
            for lp in (config.lp1,config.lp2):
                user=api.UserRequest(int(lp.account))
                if user is None or user is False:raise ValueError('MT5 account metadata unavailable')
                spec=api.SymbolRequest(lp.mt5_symbol,user.Group)
                if spec is None or spec is False or dec(spec.ContractSize)!=lp.contract_size:
                    raise ValueError('MT5 and LP contract sizes must match before exposure can be measured')
            self.contracts=(value['revision'],time.monotonic())
        now=datetime.now(timezone.utc)
        begin=now.replace(hour=0,minute=0,second=0,microsecond=0)
        realized=Decimal(0)
        for lp in (config.lp1,config.lp2):
            deals=request_rows(api.DealRequest(int(lp.account),begin,now),self.module,'MT5 daily deal records')
            seen=set()
            for deal in deals:
                if int(deal.Login)!=int(lp.account) or int(deal.Deal) in seen:raise ValueError('Inconsistent daily deal history')
                seen.add(int(deal.Deal))
                # Trading deals and posted trading/financing charges; exclude cash
                # deposits, withdrawals, credits, bonuses and balance corrections.
                if int(deal.Action) in (0,1,4,7,8,9,10,11,12,17,18):
                    realized+=sum((dec(getattr(deal,name)) for name in ('Profit','Commission','Storage','Fee')),Decimal(0))
        gross=sum(((dec(row['buy_lots'])+dec(row['sell_lots']))*lp.contract_size
                   for row,lp in zip(value['accounts'],(config.lp1,config.lp2))),Decimal(0))
        floating=self.account_floating
        # Position reads occur before daily-history reads. Retain that earlier time
        # for freshness and journal-reservation accounting.
        return {**value,'valid':True,'gross_units':str(gross),'realized_today':str(realized),
            'floating_net':str(floating),'daily_loss':str(max(Decimal(0),-(realized+floating))),
            'trading_day':begin.date().isoformat()+' UTC','sample_started':started,
            'fetch_ms':(time.time()-started)*1000}
