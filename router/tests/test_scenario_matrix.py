"""Deterministic, separately named boundary cases; no native SDK or live accounts.

Independent Fraction oracles check Decimal arithmetic. Callback matrices exercise
the real callback decoder, and queue matrices use temporary durable journals.
"""
import asyncio
from decimal import Decimal
from fractions import Fraction
from itertools import product
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace as NS

from router.dual_trade import TradeLeg, TradePair, DualTradeDispatcher, OrderAck
from router.execution_queue import ExecutionQueue
from router.hedge_pnl import summarize
from router.mt5_trading import MT5TradeTransport, DealerResult
from router.tests.test_arbitrage import config, quotes, risk, CAPS
from router.arbitrage import evaluate


class LimitMatrix(unittest.TestCase):
    pass


def limit_case(side,tick,stops,buffer,bid):
    def run(self):
        transport=MT5TradeTransport.__new__(MT5TradeTransport)
        transport.quote_guard=dict(tick=Decimal(tick),point=Decimal('.01'),stops=stops)
        leg=TradeLeg(connection='test',account='1',symbol='UNIT',side=side,lots='.01',order_type='limit',deviation_points=buffer)
        ask=Fraction(bid)+Fraction('0.30')
        quote=NS(bid=float(Fraction(bid)),ask=float(ask))
        selected=transport._validate_limit_price(leg,quote)
        quantum=Fraction(tick)
        distance=max(quantum,Fraction(stops,100))+Fraction(buffer,100)
        target=Fraction(bid)-distance if side=='buy' else ask+distance
        ratio=target/quantum
        integer=ratio.numerator//ratio.denominator if side=='buy' else -((-ratio.numerator)//ratio.denominator)
        expected=integer*quantum
        self.assertEqual(Fraction(transport.quote_guard['limit_price']),expected)
        self.assertEqual(selected,float(expected))
        self.assertEqual(expected/quantum,int(expected/quantum))
        self.assertGreater(expected,0)
        # Favorable movement cannot silently chase an already-selected price.
        favorable=NS(bid=quote.bid+(10 if side=='buy' else -10),ask=quote.ask+(10 if side=='buy' else -10))
        self.assertEqual(transport._validate_limit_price(leg,favorable),selected)
        # Crossing the fixed limit must refuse a send rather than move its price.
        adverse=NS(bid=selected-1,ask=selected-.5) if side=='buy' else NS(bid=selected+.5,ask=selected+1)
        with self.assertRaises(ValueError):transport._validate_limit_price(leg,adverse)
    return run


for i,args in enumerate(product(('buy','sell'),('.01','.05','.25','.5'),(0,1,5,50),(0,1,20,100),('100.00','100.03','3618.65','99999.99'))):
    setattr(LimitMatrix,f'test_limit_{i:04d}_{args[0]}_tick{args[1]}_stop{args[2]}_buffer{args[3]}_bid{args[4]}',limit_case(*args))


class PnlMatrix(unittest.TestCase):
    pass


def pnl_case(cross_currency,side1,side2,profit,swap,volume):
    def run(self):
        legs=[TradeLeg(connection='a',account='1',symbol='X',side='buy',lots='.01'),TradeLeg(connection='b',account='2',symbol='Y',side='sell',lots='.01')]
        other=Decimal(profit)*Decimal('-.37')
        rows=[NS(Position=11,Login=1,Symbol='X',Action=side1,VolumeExt=volume,Profit=profit,Storage=swap),
              NS(Position=12,Login=2,Symbol='Y',Action=side2,VolumeExt=volume*2,Profit=str(other),Storage='-.03'),
              NS(Position=13,Login=1,Symbol='UNRELATED',Action=0,VolumeExt=1000000,Profit='999999',Storage='0')]
        result=summarize(legs,rows,{1:('USD',2),2:('EUR' if cross_currency else 'USD',2)})
        a=Fraction(profit)+Fraction(swap);b=Fraction(other)-Fraction('.03')
        self.assertEqual(Fraction(result['accounts'][0]['net']),a)
        self.assertEqual(Fraction(result['accounts'][1]['net']),b)
        self.assertEqual(result['accounts'][0]['positions'],1)
        self.assertEqual(Fraction(result['accounts'][0]['buy_lots' if side1==0 else 'sell_lots']),Fraction(volume,100000000))
        self.assertEqual(Fraction(result['accounts'][1]['position_details'][0]['net']),b)
        if cross_currency:
            self.assertIsNone(result['combined_net']);self.assertIsNone(result['difference'])
        else:
            self.assertEqual(Fraction(result['combined_net']),a+b)
            self.assertEqual(Fraction(result['difference']),a-b)
    return run


for i,args in enumerate(product((False,True),(0,1),(0,1),('0','.01','-1.23','123456.78','-999.99'),('0','-.03','1.25'),(1000000,2000000,100000000))):
    setattr(PnlMatrix,f'test_pnl_{i:04d}_fx{int(args[0])}_sides{args[1]}{args[2]}_profit{args[3]}_swap{args[4]}_volume{args[5]}',pnl_case(*args))


REJECTS={10004,10006,10007,10013,10014,10015,10016,10017,10018,10019,10020,10021,10022,10024,10026,10027,10030,10032,10033,10034,10035,10040,10042,10043,10044,10045,10046}
class CallbackMatrix(unittest.IsolatedAsyncioTestCase):
    pass


def callback_case(code,volume,deal,pending,confirmation):
    async def run(self):
        sink=DealerResult(asyncio.get_running_loop(),1000000,pending=pending)
        fields=dict(Retcode=code,VolumeExt=volume,OrderID=123,DealID=deal,Price=100) if confirmation else dict(ResultRetcode=code,ResultVolumeExt=volume,ResultOrder=123,ResultDeal=deal,ResultPrice=100)
        sink.OnDealerResult(NS(**fields));await asyncio.sleep(0)
        placed=pending and code in (10008,10009) and not deal
        if code in (10001,10002,10003,10008) and not placed:
            self.assertFalse(sink.future.done());sink.future.cancel();return
        expected='placed' if placed else 'unknown'
        if not placed:
            if code==10009 and volume==1000000 and deal:expected='filled'
            elif code in (10009,10010) and deal and 0<volume<1000000:expected='partial'
            elif code in REJECTS and not deal:expected='rejected'
        self.assertTrue(sink.future.done())
        ack=sink.future.result();self.assertEqual(ack.status,expected)
        if expected in ('rejected','placed'):self.assertEqual(ack.filled_lots,'0')
        if expected=='placed':self.assertIsNone(ack.deal_id)
        # Duplicate/late callbacks must never replace the original outcome.
        sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=1000000,ResultOrder=999,ResultDeal=999,ResultPrice=100))
        await asyncio.sleep(0);self.assertEqual(sink.future.result(),ack)
    return run


for i,args in enumerate(product(sorted(REJECTS|{10001,10002,10003,10008,10009,10010,10031}),(0,500000,1000000,1500000),(0,456),(False,True),(False,True))):
    setattr(CallbackMatrix,f'test_callback_{i:04d}_code{args[0]}_volume{args[1]}_deal{args[2]}_pending{int(args[3])}_confirm{int(args[4])}',callback_case(*args))


class CallbackPriceMatrix(unittest.IsolatedAsyncioTestCase):
    pass


def invalid_price_case(price,code,volume,confirmation):
    async def run(self):
        sink=DealerResult(asyncio.get_running_loop(),1000000)
        fields=dict(Retcode=code,VolumeExt=volume,OrderID=123,DealID=456,Price=price) if confirmation else dict(ResultRetcode=code,ResultVolumeExt=volume,ResultOrder=123,ResultDeal=456,ResultPrice=price)
        sink.OnDealerResult(NS(**fields));await asyncio.sleep(0)
        self.assertTrue(sink.future.done())
        self.assertEqual(sink.future.result().status,'unknown','Invalid fill price was treated as confirmed execution')
    return run


for i,args in enumerate(product(('0','-1','NaN','Infinity','-Infinity','bad',None),(10009,10010),(500000,1000000),(False,True))):
    setattr(CallbackPriceMatrix,f'test_invalid_fill_price_{i:03d}_{args[0]}_code{args[1]}_volume{args[2]}_confirm{int(args[3])}',invalid_price_case(*args))


class CostMatrix(unittest.TestCase):
    pass


def cost_case(gap,spread,lots,commission,slippage):
    def run(self):
        cfg=config(lots=lots,minimum_profit='.000001',close_cost_per_unit='.01')
        for lp in (cfg.lp1,cfg.lp2):
            lp.commission_per_lot=Decimal(commission);lp.fees_per_lot=Decimal('.5');lp.slippage_per_unit=Decimal(slippage)
        market=quotes();market[0].update(bid='100',ask=str(Decimal('100')+Decimal(spread)))
        market[1].update(bid=str(Decimal('100')+Decimal(gap)),ask=str(Decimal('100')+Decimal(gap)+Decimal(spread)))
        result=evaluate(cfg,market,risk(),CAPS)
        units=Fraction(lots)*100
        cost=2*(Fraction(commission)+Fraction('.5'))*Fraction(lots)+(2*Fraction(slippage)+Fraction('.01'))*units
        edges=[Fraction(gap)-Fraction(spread),-Fraction(gap)-Fraction(spread)]
        for row,edge in zip(result['directions'],edges):
            self.assertEqual(Fraction(row['gross_edge']),edge)
            self.assertEqual(Fraction(row['total_cost']),cost)
            self.assertEqual(Fraction(row['net_profit']),edge*units-cost)
            if edge*units-cost<0:self.assertFalse(row['executable'])
    return run


for i,args in enumerate(product(('-1','0','.1','.5','2'),('.01','.10'),('.01','.1'),('0','3'),('0','.02'))):
    setattr(CostMatrix,f'test_cost_{i:04d}_gap{args[0]}_spread{args[1]}_lots{args[2]}_commission{args[3]}_slippage{args[4]}',cost_case(*args))


class QueueMatrix(unittest.IsolatedAsyncioTestCase):
    pass


def queue_case(closing,left,right):
    async def run(self):
        calls=[]
        class Adapter:
            def __init__(self,status):self.status=status
            async def prepare(self,leg):return None
            async def submit(self,leg,identity):
                calls.append(identity)
                return OrderAck(status=self.status,filled_lots='.01' if self.status=='filled' else '.005' if self.status=='partial' else '0',order_id=identity)
        with tempfile.TemporaryDirectory() as tmp:
            dispatcher=DualTradeDispatcher(Path(tmp)/'journal.db',{'mt5-1':Adapter(left),'mt5-2':Adapter(right)})
            queue=ExecutionQueue(dispatcher)
            legs=[dict(connection='mt5-1',account='1',symbol='X',side='buy',lots='.01'),dict(connection='mt5-2',account='2',symbol='Y',side='sell',lots='.01')]
            for i,leg in enumerate(legs):
                if closing:leg['position_id']=str(11+i)
                else:leg.update(order_type='limit',limit_price='90' if i==0 else '110')
            payload=dict(request_id='matrix_request_001',legs=legs)
            await queue.enqueue('pair',payload);await asyncio.gather(*list(queue.tasks.values()))
            statuses=(left,right)
            if all(s=='filled' for s in statuses):expected='closed' if closing else 'filled'
            elif not closing and all(s=='placed' for s in statuses):expected='placed'
            elif closing and any(s in ('filled','partial') for s in statuses):expected='partially_closed'
            elif any(s in ('unknown','partial','accepted') for s in statuses) or not closing and any(s in ('filled','placed') for s in statuses):expected='uncertain'
            else:expected='failed'
            self.assertEqual(queue.get(payload['request_id'])['status'],expected)
            snapshot=queue.snapshot()
            reserved={row['ticket'] for row in snapshot['positions']}
            self.assertEqual(reserved,{str(11+i) for i,status in enumerate(statuses) if closing and status in ('unknown','partial','accepted')})
            await queue.enqueue('pair',payload)
            self.assertEqual(len(calls),2,'Idempotent replay sent another order')
            changed={**payload,'legs':[{**legs[0],'lots':'.02'},legs[1]]}
            with self.assertRaises(ValueError):await queue.enqueue('pair',changed)
    return run


for closing in (False,True):
    outcomes=('filled','rejected','unknown','partial','accepted') if closing else ('filled','placed','rejected','unknown','partial','accepted')
    for left,right in product(outcomes,repeat=2):
        setattr(QueueMatrix,f'test_queue_{"close" if closing else "limit"}_{left}_{right}',queue_case(closing,left,right))
