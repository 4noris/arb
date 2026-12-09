"""Bulk/rushed-click regression tests using isolated journals and fake brokers."""
import asyncio
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from router.dual_trade import DualTradeDispatcher,OrderAck
from router.execution_queue import ExecutionQueue,PositionBusy

class Broker:
    def __init__(self,release):
        self.release=release;self.positions={};self.calls=[];self.slot=None;self.errors=set();self.unknown=set();self.prepare_errors=set()
    async def refresh_close(self,leg):
        if leg.position_id in self.errors:raise ValueError('Position ownership changed')
        volume=self.positions.get(leg.position_id)
        if volume is None:return None
        if volume>leg.lots:raise ValueError('Position volume increased')
        return leg.model_copy(update={'lots':volume})
    async def prepare(self,leg):
        if leg.position_id in self.prepare_errors:raise ValueError('Quote unavailable')
        self.slot=leg
    async def validate_prepared(self,leg):
        assert self.slot==leg,'prepared request overwritten'
    async def dispatch(self,leg,identity):
        assert self.slot==leg,'prepared request overwritten'
        self.slot=None;self.calls.append((leg,identity))
        async def finish():
            await self.release.wait()
            if leg.position_id in self.unknown:return OrderAck(status='unknown',sent=True)
            if leg.position_id:self.positions.pop(leg.position_id,None)
            return OrderAck(status='filled',filled_lots=str(leg.lots),sent=True,order_id=identity,deal_id=identity)
        return asyncio.create_task(finish())

class BulkCloseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.release=asyncio.Event()
        self.adapters={key:Broker(self.release) for key in ('mt5-1','mt5-2')}
        self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'isolated.db',self.adapters,timeout=3)
        self.queue=ExecutionQueue(self.dispatcher)
    async def asyncTearDown(self):
        self.release.set()
        await asyncio.gather(*list(self.queue.tasks.values()),return_exceptions=True)
        self.tmp.cleanup()
    def payload(self,count=4,identity='bulk_safe_close_001'):
        legs=[]
        for n in range(count):
            for connection,account,side,base in [('mt5-1','100','sell',10),('mt5-2','200','buy',20)]:
                ticket=str(base+n);self.adapters[connection].positions[ticket]=Decimal('.02')
                legs.append(dict(connection=connection,account=account,symbol='GOLD',side=side,lots='.02',position_id=ticket))
        return dict(batch_id=identity,legs=legs)
    def calls(self):return [leg for adapter in self.adapters.values() for leg,_ in adapter.calls]
    async def finish(self):
        self.release.set();await asyncio.gather(*list(self.queue.tasks.values()))
    async def wait_calls(self,count):
        async def wait():
            while len(self.calls())<count:await asyncio.sleep(0)
        await asyncio.wait_for(wait(),2)
    async def test_four_rounds_send_before_broker_ack_and_overlap_cannot_duplicate(self):
        payload=self.payload();await self.queue.enqueue('close_all',payload);await self.wait_calls(8)
        self.assertTrue(self.queue.tasks)
        with self.assertRaises(PositionBusy):await self.queue.enqueue('close_all',{**payload,'batch_id':'overlap_close_001'})
        await self.queue.enqueue('close_all',payload)
        self.adapters['mt5-1'].positions['999']=Decimal('.01')
        await self.finish();job=self.queue.get(payload['batch_id'])
        self.assertEqual(job['status'],'closed');self.assertEqual(len(self.calls()),8)
        self.assertIn('999',self.adapters['mt5-1'].positions)
        self.assertEqual(len({(leg.account,leg.position_id) for leg in self.calls()}),8)
    async def test_unknown_ticket_retains_reservation_without_stopping_other_rounds(self):
        payload=self.payload(3);self.adapters['mt5-1'].unknown.add('10')
        await self.queue.enqueue('close_all',payload);await self.finish()
        job=self.queue.get(payload['batch_id']);self.assertEqual(job['status'],'partially_closed')
        self.assertEqual(job['result']['completed'],3);self.assertEqual(len(self.calls()),6)
        self.assertEqual([(p['account'],p['ticket']) for p in self.queue.snapshot()['positions']],[('100','10')])
    async def test_shrunken_current_volume_is_used_without_reopening(self):
        payload=self.payload(1);self.adapters['mt5-1'].positions['10']=Decimal('.01')
        await self.queue.enqueue('close_all',payload);await self.finish()
        leg=next(leg for leg in self.calls() if leg.position_id=='10')
        self.assertEqual(leg.lots,Decimal('.01'));self.assertEqual(leg.side,'sell')
        self.assertEqual(self.queue.get(payload['batch_id'])['status'],'closed')
    async def test_already_closed_tickets_are_verified_without_inventing_fills(self):
        payload=self.payload(1)
        for adapter in self.adapters.values():adapter.positions.clear()
        await self.queue.enqueue('close_all',payload);await self.finish()
        job=self.queue.get(payload['batch_id']);self.assertEqual(job['status'],'closed')
        self.assertEqual(self.calls(),[]);self.assertEqual(job['result']['results'],[None])
        self.assertEqual(len(job['result']['already_closed']),2)
    async def test_refresh_failure_isolated_from_counterpart_and_other_rounds(self):
        payload=self.payload(2);self.adapters['mt5-1'].errors.add('10')
        await self.queue.enqueue('close_all',payload);await self.finish()
        job=self.queue.get(payload['batch_id']);self.assertEqual(job['status'],'partially_closed')
        self.assertEqual({leg.position_id for leg in self.calls()},{'11','20','21'})
        self.assertEqual(job['result']['refresh_errors'][0]['ticket'],'10')
        self.assertIn('10',self.adapters['mt5-1'].positions)
    async def test_presend_failure_recorded_and_remaining_rounds_still_close(self):
        payload=self.payload(2);self.adapters['mt5-1'].prepare_errors.add('10')
        await self.queue.enqueue('close_all',payload);await self.finish()
        result=self.queue.get(payload['batch_id'])['result']
        self.assertEqual(result['completed'],2);self.assertEqual({leg.position_id for leg in self.calls()},{'11','21'})
        self.assertTrue(all(ack['sent'] is False for ack in result['results'][0]['legs']))
        self.assertIn('Quote unavailable',result['results'][0]['reason'])
    async def test_increased_volume_is_refused_without_blocking_other_ticket(self):
        payload=self.payload(1);self.adapters['mt5-1'].positions['10']=Decimal('.03')
        await self.queue.enqueue('close_all',payload);await self.finish()
        self.assertEqual([leg.position_id for leg in self.calls()],['20'])
        self.assertEqual(self.adapters['mt5-1'].positions['10'],Decimal('.03'))
    async def test_rapid_independent_opens_do_not_overwrite_prepared_slots(self):
        for n in range(12):
            await self.queue.enqueue('pair',dict(request_id=f'rapid_open_{n:03d}',legs=[
                dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots='.01'),
                dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='.01')]))
        await self.wait_calls(24);await self.finish()
        self.assertTrue(all(self.queue.get(f'rapid_open_{n:03d}')['status']=='filled' for n in range(12)))
        self.assertEqual(len({identity for adapter in self.adapters.values() for _,identity in adapter.calls}),24)

if __name__=='__main__':unittest.main()
