"""10,000 deterministic audit scenarios, each with independent invariants.

4,000 Decimal/Fraction valuation cases; 2,000 native close snapshot cases;
1,200 clock windows; 1,600 callback decodes; 1,200 durable transaction cases.
No live SDK or external account is used. Seeds and dimensions are in test IDs.
"""
import asyncio
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch
import tempfile
import time
import unittest
from router.dual_trade import DualTradeDispatcher,OrderAck,TradeLeg
from router.execution_queue import ExecutionQueue,PositionBusy
from router.mt5_trading import MT5TradeTransport,DealerResult
from router.hedge_pnl import summarize
from router.close_reconciliation import CloseReconciler

SEED=20261209

def decimal_text(n,scale):
    digits=str(abs(n)).rjust(scale+1,'0')
    return ('-' if n<0 else '')+(digits[:-scale]+'.'+digits[-scale:] if scale else digits)

class AuditValuationMatrix(unittest.TestCase):pass

def valuation_case(i):
 def run(self):
    legs=[TradeLeg(connection='a',account='100',symbol='X',side='buy',lots='.01'),TradeLeg(connection='b',account='200',symbol='Y',side='sell',lots='.01')]
    positions=[];expected={100:[Fraction(0),Fraction(0),Fraction(0),Fraction(0)],200:[Fraction(0),Fraction(0),Fraction(0),Fraction(0)]}
    for j in range(1+i%4):
        login=100 if j%2==0 else 200;side=(i//4+j)%2
        profit_n=((i+1)*(SEED+j*97))*(-1 if (i+j)%3 else 1)
        if i%17==0:profit_n+=10**35
        profit_scale=(i//7+j)%9;swap_n=-(i*13+j+1);swap_scale=(i+j)%6
        profit=decimal_text(profit_n,profit_scale);swap=decimal_text(swap_n,swap_scale)
        volume=(1+(i*7+j)%1000)*1000000
        positions.append(NS(Position=i*10+j+1,Login=login,Symbol='X' if login==100 else 'Y',Action=side,VolumeExt=volume,Profit=profit,Storage=swap,PriceOpen='2000.01',PriceCurrent='2000.02',Comment='audit'))
        expected[login][0]+=Fraction(profit);expected[login][1]+=Fraction(swap);expected[login][2+side]+=Fraction(volume,100000000)
    different=i%5==0;currencies={100:('USD',i%5),200:('EUR' if different else 'USD',(i//5)%5)}
    result=summarize(legs,positions,currencies)
    for row in result['accounts']:
        oracle=expected[int(row['account'])]
        self.assertEqual([Fraction(row[k]) for k in ['profit','swap','buy_lots','sell_lots']],oracle)
        self.assertEqual(Fraction(row['net']),oracle[0]+oracle[1])
        self.assertEqual(row['positions'],sum(p.Login==int(row['account']) for p in positions))
        self.assertEqual(sum((Fraction(p['net']) for p in row['position_details']),Fraction(0)),oracle[0]+oracle[1])
    a=sum(expected[100][:2]);b=sum(expected[200][:2])
    self.assertEqual(None if different else a+b,None if result['combined_net'] is None else Fraction(result['combined_net']))
    self.assertEqual(None if different else a-b,None if result['difference'] is None else Fraction(result['difference']))
 return run
for i in range(4000):setattr(AuditValuationMatrix,f'test_fraction_valuation_seed{SEED}_{i:04d}',valuation_case(i))

class AuditCloseSnapshotMatrix(unittest.TestCase):pass

def snapshot_case(i):
 def run(self):
    mode=i%10;steps=2+(i//10)%99;lots=Decimal(steps)/100
    side='sell' if (i//10)%2 else 'buy';login=100+(i//100)%37;ticket=10000+i
    leg=TradeLeg(connection='audit',account=str(login),symbol='X',side=side,lots=lots,position_id=str(ticket))
    p=NS(Position=ticket,Login=login,Symbol='X',Action=0 if side=='sell' else 1,VolumeExt=max(1,steps//2)*1000000)
    if mode==2:p.Login+=1
    if mode==3:p.Symbol='OTHER'
    if mode==4:p.Action=1-p.Action
    if mode==5:p.Position+=1
    if mode==6:p.VolumeExt=(steps+1)*1000000
    rows=[] if mode==1 else [p,p] if mode==7 else None if mode==8 else False if mode==9 else [p]
    transport=MT5TradeTransport.__new__(MT5TradeTransport);transport._connect=lambda:None
    calls=[]
    transport.api=NS(PositionRequestByTickets=lambda ids:(calls.append(ids) or rows),DealerSend=lambda *args:self.fail('Close inspection must never send'))
    transport.module=NS(LastError=lambda:('audit',5))
    if mode==0:
        result=transport._refresh_close(leg)
        self.assertEqual(Fraction(result.lots),Fraction(p.VolumeExt,100000000));self.assertEqual(result.position_id,leg.position_id);self.assertEqual(result.account,leg.account);self.assertEqual(result.side,leg.side)
    elif mode==1:self.assertIsNone(transport._refresh_close(leg))
    else:
        with self.assertRaises((ValueError,TypeError)):transport._refresh_close(leg)
    self.assertEqual(calls,[[ticket]])
 return run
for i in range(2000):setattr(AuditCloseSnapshotMatrix,f'test_close_identity_mode{i%10}_seed{SEED}_{i:04d}',snapshot_case(i))

class AuditClockMatrix(unittest.TestCase):pass

def clock_case(i):
 def run(self):
    now=1800000000.;perf=100000.;offset=((i%113)-56)*900;age=1+(i*37)%86400
    server=now+offset;mode=(i//113)%3
    transport=MT5TradeTransport.__new__(MT5TradeTransport);calls=[]
    transport.clock=None if mode==0 else (int((server-2)*1000),perf-2,1) if mode==1 else (int((server-7200)*1000),perf-60,1)
    transport.api=NS(TimeServerRequest=lambda:(calls.append(True) or int(server*1000)))
    with patch('router.mt5_trading.time.time',return_value=now),patch('router.mt5_trading.time.perf_counter',return_value=perf):
        begin,end=transport._history_window(now-age)
    self.assertLessEqual(begin.timestamp(),min(now-age,server-age)-59)
    self.assertGreaterEqual(end.timestamp(),max(now,server)+59)
    self.assertEqual(len(calls),0 if mode==1 else 1)
 return run
for i in range(1200):setattr(AuditClockMatrix,f'test_history_offset_seed{SEED}_{i:04d}',clock_case(i))

class AuditCallbackMatrix(unittest.IsolatedAsyncioTestCase):pass

def callback_case(i):
 async def run(self):
    code=(10009,10010,10013,10012)[i%4];expected=(1+i//4)*1000000
    mode=(i//4)%5;order=100+i if mode!=1 else 0;deal=200+i if mode!=2 else 0
    volume=expected if mode!=3 else expected//2;price=2000.01 if mode!=4 else float('nan')
    sink=DealerResult(asyncio.get_running_loop(),expected)
    sink.OnDealerResult(NS(ResultRetcode=code,ResultVolumeExt=volume,ResultOrder=order,ResultDeal=deal,ResultPrice=price))
    await asyncio.sleep(0);self.assertTrue(sink.future.done());ack=await sink.future
    if code==10009 and mode==0:self.assertEqual(ack.status,'filled')
    elif code==10013 and not deal:self.assertEqual(ack.status,'rejected');self.assertEqual(ack.filled_lots,'0')
    else:self.assertNotEqual(ack.status,'filled')
    sink.OnDealerResult(NS(ResultRetcode=10013,ResultVolumeExt=0,ResultOrder=0,ResultDeal=0,ResultPrice=0))
    await asyncio.sleep(0);self.assertIs(await sink.future,ack)
 return run
for i in range(1600):setattr(AuditCallbackMatrix,f'test_callback_seed{SEED}_{i:04d}',callback_case(i))

class LedgerBroker:
 def __init__(self,account,seed):self.account=account;self.seed=seed;self.positions={};self.history={};self.calls=[];self.slot=None;self.mode=0;self.target=None
 async def prepare(self,leg):
    if self.mode==9 and leg.position_id==self.target:raise ValueError('Preflight quote unavailable')
    self.slot=leg
 async def validate_prepared(self,leg):assert self.slot==leg
 async def refresh_close(self,leg):
    if self.mode==8 and leg.position_id==self.target:raise ValueError('Snapshot unavailable')
    p=self.positions.get(leg.position_id)
    if not p:return None
    if p['volume']>int(leg.lots*100000000):raise ValueError('Position increased')
    return leg.model_copy(update={'lots':Decimal(p['volume'])/100000000})
 async def dispatch(self,leg,identity):
    assert self.slot==leg;self.slot=None
    assert leg.account==self.account
    self.calls.append((leg,identity));volume=int(leg.lots*100000000)
    if not leg.position_id:
        ticket=str(self.seed*100+len(self.calls));self.positions[ticket]=dict(volume=volume,side=leg.side)
        report=OrderAck(status='filled',filled_lots=str(leg.lots),order_id=ticket,deal_id=ticket,sent=True)
    else:
        p=self.positions[leg.position_id];assert p['side']!=leg.side;assert volume<=p['volume']
        mode=self.mode if leg.position_id==self.target else 0
        if mode==3:report=OrderAck(status='rejected',retcode=10006,filled_lots='0',sent=True)
        elif mode in (4,7):report=OrderAck(status='unknown',sent=True)
        elif mode==6:
            p['volume']-=volume//2
            report=OrderAck(status='partial',filled_lots=str(Decimal(volume//2)/100000000),retcode=10010,sent=True,remaining_lots=str(Decimal(p['volume'])/100000000))
        else:
            p['volume']-=volume
            if p['volume']==0:self.positions.pop(leg.position_id)
            report=OrderAck(status='filled',filled_lots=str(leg.lots),close_verified=True,remaining_lots='0',sent=True)
        self.history[identity]=report
        if mode==5:report=OrderAck(status='unknown',sent=True)
    async def finish():return report
    return asyncio.create_task(finish())

class LedgerInspector:
 def __init__(self,brokers):self.brokers=brokers
 async def reconcile(self,leg,identity,created):return self.brokers[leg.connection].history[identity]
 async def open_tickets(self,tickets):
    return [dict(account=b.account,ticket=t,symbol='GOLD',lots=str(Decimal(p['volume'])/100000000)) for b in self.brokers.values() for t,p in b.positions.items() if t in tickets]

class AuditTransactionMatrix(unittest.IsolatedAsyncioTestCase):pass

def transaction_case(i):
 async def run(self):
    mode=i%12;pairs=2;lots=Decimal(2*(1+(i//12)%100))/100
    with tempfile.TemporaryDirectory(prefix='audit-ledger-') as tmp:
        brokers={'mt5-1':LedgerBroker('100',SEED+i*2),'mt5-2':LedgerBroker('200',SEED+i*2+1)}
        dispatcher=DualTradeDispatcher(Path(tmp)/'ledger.db',brokers);queue=ExecutionQueue(dispatcher)
        original=[]
        for n in range(pairs):
            opening=dict(request_id=f'audit_open_{i:04d}_{n}',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots=str(lots)),dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots=str(lots))])
            await queue.enqueue('pair',opening);await asyncio.gather(*list(queue.tasks.values()))
            result=queue.get(opening['request_id']);self.assertEqual(result['status'],'filled');original.append(opening)
        before=sum(len(b.calls) for b in brokers.values());queue=ExecutionQueue(dispatcher)
        await queue.enqueue('pair',original[0]);self.assertEqual(sum(len(b.calls) for b in brokers.values()),before)
        legs=[]
        for name,b in brokers.items():
            for ticket,p in b.positions.items():legs.append(dict(connection=name,account=b.account,symbol='GOLD',side='sell' if p['side']=='buy' else 'buy',lots=str(lots),position_id=ticket))
        target=legs[0]['position_id'];first=brokers['mt5-1'];first.mode=mode;first.target=target
        if mode==1:first.positions[target]['volume']//=2
        if mode==2:first.positions.pop(target)
        if mode==10:first.positions[target]['volume']+=1000000
        if mode==11:
            writer=dispatcher._write_intent
            def fail_before_send(identity,*args):
                if identity.startswith('c-') and identity.endswith('-1'):raise OSError('Injected durable-intent failure')
                return writer(identity,*args)
            dispatcher._write_intent=fail_before_send
        payload=dict(batch_id=f'audit_close_{i:04d}',legs=legs)
        await queue.enqueue('close_all',payload);await asyncio.gather(*list(queue.tasks.values()))
        job=queue.get(payload['batch_id']);remaining=sum(len(b.positions) for b in brokers.values())
        expected=0 if mode in (0,1,2,5) else 1 if mode in (3,4,6,7,8,10) else 2
        self.assertEqual(remaining,expected)
        if mode in (4,5,6,7):self.assertTrue(queue.snapshot()['positions'])
        count=sum(len(b.calls) for b in brokers.values());await queue.enqueue('close_all',payload)
        self.assertEqual(sum(len(b.calls) for b in brokers.values()),count)
        with self.assertRaises(ValueError):await queue.enqueue('close_all',{**payload,'legs':[{**leg,'lots':str(lots*2)} for leg in legs]})
        if mode==5:
            observer=CloseReconciler(queue,LedgerInspector(brokers));await observer.observe(job)
            self.assertTrue(queue.get(payload['batch_id'])['exposure_resolved']);self.assertFalse(queue.snapshot()['positions'])
        if mode==6:
            # History proves terminal partial first. Only then may a NEW explicit
            # close request reserve the exact remaining volume on this ticket.
            child=job['result']['results'][0];reports=[brokers[leg['connection']].history[ack['client_order_id']] for leg,ack in zip(child['settings']['legs'],child['legs'])]
            updated=dispatcher.reconcile_result(child['request_id'],reports);queue.snapshot()
            first.mode=0;remaining_lots=Decimal(first.positions[target]['volume'])/100000000
            await queue.enqueue('close_all',dict(batch_id=f'audit_remainder_{i:04d}',legs=[{**legs[0],'lots':str(remaining_lots)}]))
            await asyncio.gather(*list(queue.tasks.values()));self.assertFalse(first.positions)
            self.assertEqual(sum(leg.position_id==target for leg,_ in first.calls),2)
        all_ids=[identity for b in brokers.values() for _,identity in b.calls]
        self.assertEqual(len(all_ids),len(set(all_ids)))
        # Restart reads results and reservations; it never sends an old request.
        count=len(all_ids);restored=ExecutionQueue(dispatcher);await restored.enqueue('close_all',payload)
        self.assertEqual(sum(len(b.calls) for b in brokers.values()),count)
        positions=[]
        for b in brokers.values():
            for ticket,p in b.positions.items():positions.append(NS(Position=int(ticket),Login=int(b.account),Symbol='GOLD',Action=0 if p['side']=='buy' else 1,VolumeExt=p['volume'],Profit='0.01',Storage='0'))
        summary=summarize([TradeLeg.model_validate(row) for row in original[0]['legs']],positions,{100:('USD',2),200:('USD',2)})
        self.assertEqual(sum(a['positions'] for a in summary['accounts']),len(positions))
        self.assertEqual(Fraction(summary['combined_net']),Fraction(len(positions),100))
 return run
for i in range(1200):setattr(AuditTransactionMatrix,f'test_durable_cycle_mode{i%12}_pairs2_seed{SEED}_{i:04d}',transaction_case(i))
