import asyncio
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace as NS
import unittest

from router.arbitrage import (ArbitrageBook,ArbitrageConfig,ArbitrageEngine,ArbitrageJournal,
                              BridgeLPTransport,evaluate)
from router.connections import ConnectionSettings


def config(**patch):
    values={'subscribed':True,'lp1':{'provider':'ONE','symbol':'GOLD','instrument_id':'XAU-SPOT-USD','account':'100','mt5_symbol':'XAUUSD','commission_per_lot':'2','fees_per_lot':'.5','slippage_per_unit':'.01'},
            'lp2':{'provider':'TWO','symbol':'XAU','instrument_id':'XAU-SPOT-USD','account':'200','mt5_symbol':'GOLD','commission_per_lot':'3','fees_per_lot':'.5','slippage_per_unit':'.01'},
            'lots':'.1','minimum_profit':'1','close_cost_per_unit':'.01','costs_confirmed':True}
    values.update(patch)
    return ArbitrageConfig.model_validate(values)


def quotes():
    now=time.time()
    return [{'bid':'100','ask':'100.1','source_epoch':now,'source_time':str(now),'fresh':True,'feed_latency_ms':1,'clock_uncertainty_ms':1,
             'firm':True,'instrument_key':'XAU-SPOT-USD','bid_size_units':'100','ask_size_units':'100','sequence':1},
            {'bid':'100.5','ask':'100.6','source_epoch':now,'source_time':str(now),'fresh':True,'feed_latency_ms':1,'clock_uncertainty_ms':1,
             'firm':True,'instrument_key':'XAU-SPOT-USD','bid_size_units':'100','ask_size_units':'100','sequence':2}]


def risk(**patch):
    return {'valid':True,'revision':1,'age_ms':0,'gross_units':'0','daily_loss':'0','currency':'USD','sample_started':time.time()-1,**patch}


CAPS={key:True for key in BridgeLPTransport.capabilities}


class PricingTests(unittest.TestCase):
    def test_instrument_identity_is_not_required_from_the_operator(self):
        values=config().model_dump()
        for key in ('lp1','lp2'):values[key].pop('instrument_id')
        cfg=ArbitrageConfig.model_validate(values)
        self.assertTrue(evaluate(cfg,quotes(),risk(),CAPS)['directions'][0]['executable'])
        market=quotes();market[0].pop('instrument_key')
        self.assertFalse(evaluate(cfg,market,risk(),CAPS)['directions'][0]['executable'])
    def test_cash_costs_and_both_executable_sides_without_double_counting_spread(self):
        result=evaluate(config(),quotes(),risk(),CAPS)
        a,b=result['directions']
        self.assertEqual(Decimal(a['gross_edge']),Decimal('.4'))
        self.assertEqual(Decimal(a['gross_profit']),Decimal('4'))
        self.assertEqual(Decimal(a['total_cost']),Decimal('.9'))
        self.assertEqual(Decimal(a['net_profit']),Decimal('3.1'))
        self.assertEqual(Decimal(b['gross_edge']),Decimal('-.6'))
        self.assertTrue(a['executable']);self.assertFalse(b['executable'])
        self.assertEqual(Decimal(a['close_now_net']),Decimal('-2.8'))
        self.assertEqual(Decimal(a['required_edge']),Decimal('.19'))
        self.assertEqual(Decimal(a['buy_price_cap']),Decimal('100.11'))
        self.assertEqual(Decimal(a['sell_price_floor']),Decimal('100.49'))
        self.assertEqual(result['best_prices']['ask_lp'],1)
        self.assertEqual(result['best_prices']['bid_lp'],2)

    def test_directional_financing_changes_net_without_changing_raw_edge(self):
        values=config().model_dump();values['lp1']['financing_buy_per_lot']='30'
        result=evaluate(ArbitrageConfig.model_validate(values),quotes(),risk(),CAPS)
        self.assertEqual(Decimal(result['directions'][0]['net_profit']),Decimal('.1'))
        self.assertFalse(result['directions'][0]['executable'])

    def test_non_decimal_tick_grid_rounds_only_in_budget_preserving_direction(self):
        values=config().model_dump()
        for key in ('lp1','lp2'):values[key]['price_tick']='.25'
        market=quotes();market[0].update(bid='100',ask='100.25');market[1].update(bid='101',ask='101.25')
        a=evaluate(ArbitrageConfig.model_validate(values),market,risk(),CAPS)['directions'][0]
        self.assertEqual(Decimal(a['buy_price_cap']),Decimal('100.25'))
        self.assertEqual(Decimal(a['sell_price_floor']),Decimal('101.00'))
        self.assertGreaterEqual(Decimal(a['net_at_entry_limits']),Decimal(a['net_profit']))

    def test_stale_crossed_skewed_and_slow_quotes_are_not_executable(self):
        for mutate in (lambda q:q[0].update(fresh=False),lambda q:q[1].update(bid='101',ask='100'),
                       lambda q:q[1].update(source_epoch=time.time()-1),lambda q:q[1].update(feed_latency_ms=1000)):
            data=quotes();mutate(data)
            self.assertFalse(evaluate(config(),data,risk(),CAPS)['directions'][0]['executable'])

    def test_unknown_liquidity_route_or_costs_never_qualifies(self):
        for mutate in (lambda q:q[0].update(ask_size_units=None),lambda q:q[0].update(ask_size_units='9'),lambda q:q[1].update(firm=False)):
            data=quotes();mutate(data)
            self.assertFalse(evaluate(config(),data,risk(),CAPS)['directions'][0]['executable'])
        self.assertFalse(evaluate(config(),quotes(),risk(),BridgeLPTransport.capabilities)['directions'][0]['executable'])
        self.assertFalse(evaluate(config(costs_confirmed=False),quotes(),risk(),CAPS)['directions'][0]['executable'])
        self.assertFalse(evaluate(config(),quotes(),risk(),{})['directions'][0]['executable'])
        self.assertFalse(evaluate(config(),quotes(),risk(),{name:1 for name in CAPS})['directions'][0]['executable'])

    def test_daily_loss_exposure_currency_and_stop_limits(self):
        for values in ({'daily_loss':'100'},{'gross_units':'990'},{'valid':False},{'age_ms':2000},{'currency':'EUR'}):
            self.assertFalse(evaluate(config(),quotes(),risk(**values),CAPS)['directions'][0]['executable'])
        self.assertFalse(evaluate(config(),quotes(),risk(),CAPS,True)['directions'][0]['executable'])

    def test_contract_size_and_maturity_mismatches(self):
        base=config().model_dump()
        base['lp2']['instrument_id']='XAU-FUT-DEC'
        cfg=ArbitrageConfig.model_validate(base)
        q=quotes();q[1]['instrument_key']='XAU-FUT-DEC'
        self.assertFalse(evaluate(cfg,q,risk(),CAPS)['directions'][0]['executable'])
        base=config().model_dump();base['lp2']['contract_size']='3'
        with self.assertRaises(ValueError):ArbitrageConfig.model_validate(base)
        base=config().model_dump();base['lp2']['quote_currency']='EUR'
        with self.assertRaises(ValueError):ArbitrageConfig.model_validate(base)

    def test_duplicate_and_out_of_order_quotes_do_not_refresh_arrival_age(self):
        now=[1000.]
        book=ArbitrageBook(clock=lambda:now[0],monotonic=lambda:now[0])
        event={'feed':'providerPrices','provider':'ONE','symbol':'GOLD','bid':'100','ask':'101','source_time':datetime.fromtimestamp(now[0],timezone.utc).isoformat()}
        self.assertTrue(book.ingest(event,{('ONE','GOLD')}))
        now[0]+=.5
        self.assertFalse(book.ingest(event,{('ONE','GOLD')}))
        event['source_time']=datetime.fromtimestamp(999,timezone.utc).isoformat();event['bid']='101'
        self.assertFalse(book.ingest(event,{('ONE','GOLD')}))
        row=book.snapshot(config(),True,{'offset':0,'uncertainty':0,'observed':now[0]})[0]
        self.assertEqual(row['age_ms'],500)
        self.assertFalse(row['fresh'])

    def test_missing_expired_and_source_less_clock_data_never_marks_quote_fresh(self):
        book=ArbitrageBook(clock=lambda:1000.,monotonic=lambda:1000.)
        event={'feed':'providerPrices','provider':'ONE','symbol':'GOLD','bid':'100','ask':'101','source_time':datetime.fromtimestamp(1000,timezone.utc).isoformat()}
        book.ingest(event,{('ONE','GOLD')})
        for calibration in (None,{'offset':0.,'uncertainty':0.,'observed':900.}):
            row=book.snapshot(config(),True,calibration)[0]
            self.assertFalse(row['fresh']);self.assertFalse(row['clock_verified'])
            self.assertIsNone(row['source_age_ms']);self.assertIsNone(row['feed_latency_ms'])
        event['source_time']=None
        book.ingest(event,{('ONE','GOLD')})
        row=book.snapshot(config(),True,{'offset':0.,'uncertainty':0.,'observed':1000.})[0]
        self.assertFalse(row['fresh']);self.assertTrue(row['clock_verified'])
        self.assertIsNone(row['source_age_ms']);self.assertEqual(row['clock_uncertainty_ms'],0)

    def test_top_of_book_event_cannot_claim_firm_size(self):
        book=ArbitrageBook()
        event={'feed':'providerPrices','provider':'ONE','symbol':'GOLD','bid':'100','ask':'101','source_time':datetime.now(timezone.utc).isoformat(),'bid_size':0,'offer_size':23,'firm':True,'bid_size_units':'999','ask_size_units':'999'}
        book.ingest(event,{('ONE','GOLD')})
        row=book.snapshot(config(),True,{'offset':0,'uncertainty':0,'observed':time.monotonic()})[0]
        self.assertFalse(row['firm']);self.assertIsNone(row['bid_size_units'])
        self.assertEqual(row['raw_bid_size'],'0');self.assertEqual(row['raw_ask_size'],'23')
        self.assertIsInstance(row['source_epoch'],float)

    def test_cash_products_do_not_silently_round_at_default_decimal_precision(self):
        values=config().model_dump()
        values.update(lots='999999999.99999999',max_gross_exposure_units='1000000000')
        values['lp1'].update(contract_size='.01',lot_step='.00000001')
        values['lp2'].update(contract_size='.00000001',lot_step='.01',commission_per_lot='999999999.99999999')
        result=evaluate(ArbitrageConfig.model_validate(values),quotes(),risk(),CAPS)
        self.assertEqual(Decimal(result['costs']['A'][1]['commission']),Decimal('999999999999999980000000.0000000001'))


class SupportedTransport:
    capabilities=CAPS
    reason=None
    def __init__(self):self.calls=[];self.arrived=[asyncio.Event(),asyncio.Event()];self.statuses=['filled','filled'];self.before=None
    def verified_liquidity(self,event):return {'firm':True,'bid_size_units':'100','ask_size_units':'100','instrument_key':'XAU-SPOT-USD'}
    async def prepare(self,plan):
        if self.before:self.before()
    async def submit_leg(self,plan,index,identity):
        self.calls.append(identity);self.arrived[index].set()
        await asyncio.wait_for(self.arrived[1-index].wait(),.5)
        status=self.statuses[index]
        price=plan['quotes'][index]['ask' if plan['legs'][index]['side']=='buy' else 'bid']
        return {'status':status,'filled_units':plan['units'] if status=='filled' else '1' if status=='partial' else '0','order_id':str(index+1),'price':price}


class UnavailableTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_unavailable_adapter_has_explicit_fail_closed_execution_methods(self):
        adapter=BridgeLPTransport()
        self.assertFalse(any(adapter.capabilities.values()))
        self.assertIsNone(adapter.verified_liquidity({}))
        for operation in (lambda:adapter.prepare({}),lambda:adapter.submit_leg({},0,'test-leg'),lambda:adapter.reconcile({})):
            with self.assertRaisesRegex(ValueError,'not verified'):await operation()


class EngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.settings=ConnectionSettings(Path(self.temp.name)/'config.json')
        self.settings.save('arbitrage',{'revision':1,'config':config().model_dump(mode='json')})
        self.transport=SupportedTransport();self.risk=NS(snapshot=lambda:risk());self.killed=False
        self.bridge=NS(state=lambda:{'status':'connected'},book=NS(lock=threading.RLock(),server_clock={'offset':0,'uncertainty':0,'observed':time.monotonic()}))
        self.journal=ArbitrageJournal(Path(self.temp.name)/'journal.db')
        self.engine=ArbitrageEngine(self.settings,self.bridge,self.journal,self.risk,lambda:self.killed,self.transport)
        stamp=datetime.now(timezone.utc).isoformat()
        for provider,symbol,bid,ask in [('ONE','GOLD','100','100.1'),('TWO','XAU','100.5','100.6')]:
            self.engine.on_quote({'feed':'providerPrices','provider':provider,'symbol':symbol,'bid':bid,'ask':ask,'source_time':stamp})

    async def asyncTearDown(self):self.temp.cleanup()

    async def test_supported_adapter_submits_concurrently_and_deduplicates_same_opportunity(self):
        await self.engine.arm(True);await self.engine.tick()
        self.assertEqual(len(self.transport.calls),2)
        self.assertEqual(self.journal.recent()[0]['status'],'filled')
        self.assertEqual(Decimal(self.journal.recent()[0]['fill_based_projected_net']),Decimal('3.3'))
        self.engine.next_send=0;await self.engine.tick()
        self.assertEqual(len(self.transport.calls),2)

    async def test_reported_fill_outside_price_cap_stops_further_execution(self):
        original=self.transport.submit_leg
        async def bad_price(plan,index,identity):
            report=await original(plan,index,identity)
            if index==0:report['price']='101'
            return report
        self.transport.submit_leg=bad_price
        await self.engine.arm(True);await self.engine.tick()
        trade=self.journal.recent()[0]
        self.assertEqual(trade['status'],'execution_breach')
        self.assertFalse(self.engine.armed);self.assertTrue(self.journal.pending())
        self.assertEqual(trade['legs'][0]['filled_units'],'10.0')

    async def test_stop_during_preflight_sends_neither_leg(self):
        self.transport.before=lambda:self.engine.disarm('operator stop')
        await self.engine.arm(True);await self.engine.tick()
        self.assertEqual(self.transport.calls,[]);self.assertEqual(self.journal.recent(),[])

    async def test_control_change_during_journal_commit_sends_neither_leg(self):
        original=self.journal.reserve
        def stopped_commit(trade):
            result=original(trade)
            self.engine.disarm('stop during commit')
            return result
        self.journal.reserve=stopped_commit
        await self.engine.arm(True);await self.engine.tick()
        self.assertEqual(self.transport.calls,[])
        trade=self.journal.recent()[0]
        self.assertEqual(trade['status'],'rejected')
        self.assertTrue(all(row['sent'] is False for row in trade['legs']))

    async def test_empty_transport_contract_cannot_arm(self):
        self.transport.capabilities={}
        with self.assertRaises(ValueError):await self.engine.arm(True)
        self.assertEqual(self.transport.calls,[])

    async def test_quote_change_during_commit_invalidates_both_sends(self):
        original=self.journal.reserve
        def moved_commit(trade):
            result=original(trade)
            self.engine.on_quote({'feed':'providerPrices','provider':'ONE','symbol':'GOLD','bid':'100','ask':'100.2',
                                  'source_time':datetime.now(timezone.utc).isoformat()})
            return result
        self.journal.reserve=moved_commit
        await self.engine.arm(True);await self.engine.tick()
        self.assertEqual(self.transport.calls,[])
        self.assertEqual(self.journal.recent()[0]['status'],'rejected')
        self.assertFalse(self.journal.pending())

    async def test_partial_fill_latches_and_survives_restart(self):
        self.transport.statuses=['filled','partial']
        await self.engine.arm(True);await self.engine.tick()
        self.assertFalse(self.engine.armed);self.assertTrue(self.journal.pending())
        restart=ArbitrageEngine(self.settings,self.bridge,ArbitrageJournal(self.journal.path),self.risk,lambda:False,self.transport)
        with self.assertRaises(ValueError):await restart.arm(True)
        self.assertEqual(len(self.transport.calls),2)

    async def test_daily_loss_latches_and_production_transport_cannot_arm(self):
        await self.engine.arm(True)
        self.risk.snapshot=lambda:risk(daily_loss='101')
        await self.engine.tick();self.assertFalse(self.engine.armed);self.assertEqual(self.transport.calls,[])
        self.engine.transport=BridgeLPTransport()
        with self.assertRaisesRegex(ValueError,'not verified'):await self.engine.arm(True)

    async def test_unfilled_receipt_is_never_a_confirmed_fill(self):
        async def receipt(plan,index,identity):return {'status':'accepted','order_id':'1'}
        self.transport.submit_leg=receipt
        await self.engine.arm(True);await self.engine.tick()
        self.assertEqual(self.journal.recent()[0]['status'],'unknown')
        self.assertTrue(self.journal.pending())

    async def test_risk_revision_change_blocks_submission(self):
        await self.engine.arm(True)
        self.risk.snapshot=lambda:risk(revision=0)
        await self.engine.tick()
        self.assertFalse(self.engine.armed);self.assertEqual(self.transport.calls,[])

    async def test_unknown_replay_cannot_be_acknowledged_away(self):
        self.transport.statuses=['filled','unknown']
        await self.engine.arm(True);await self.engine.tick()
        trade=self.journal.recent()[0]
        async def replay(saved):return {'complete':True,'legs':[
            {'client_order_id':trade['legs'][0]['id'],'status':'filled','filled_units':'10','price':'100.1','terminal':True},
            {'client_order_id':trade['legs'][1]['id'],'status':'unknown','filled_units':'0','terminal':False}]}
        self.transport.reconcile=replay
        with self.assertRaisesRegex(ValueError,'cannot be acknowledged'):
            await self.engine.reconcile(trade['id'],True)
        self.assertTrue(self.journal.pending())
