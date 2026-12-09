import asyncio
from pathlib import Path
import tempfile
import unittest
from router.dual_trade import DualTradeDispatcher,OrderAck
from router.execution_queue import ExecutionQueue,PositionBusy

class DispatchTransport:
    def __init__(self,release,expected,arrived):self.release=release;self.expected=expected;self.arrived=arrived;self.calls=[];self.slot=None;self.outcome='filled'
    async def prepare(self,leg):self.slot=leg
    async def validate_prepared(self,leg):assert self.slot==leg
    async def dispatch(self,leg,identity):
        assert self.slot==leg,'prepared slot overwritten'
        self.slot=None;self.calls.append((leg,identity));self.arrived.set()
        async def finish():
            await self.release.wait()
            return OrderAck(status=self.outcome,filled_lots=str(leg.lots) if self.outcome=='filled' else '0',order_id=identity,deal_id=identity)
        return asyncio.create_task(finish())

class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.release=asyncio.Event();self.arrived=asyncio.Event()
        self.adapters={name:DispatchTransport(self.release,0,self.arrived) for name in ('mt5-1','mt5-2')}
        self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'journal.db',self.adapters,timeout=3)
        self.queue=ExecutionQueue(self.dispatcher)
    async def asyncTearDown(self):
        self.release.set()
        await asyncio.gather(*list(self.queue.tasks.values()),return_exceptions=True)
        self.tmp.cleanup()
    def payload(self,number):
        return {'request_id':f'parallel_close_{number:03d}','legs':[
            {'connection':'mt5-1','account':'100','symbol':'XAU','side':'sell','lots':'0.01','position_id':str(number*10+1)},
            {'connection':'mt5-2','account':'200','symbol':'GOLD','side':'buy','lots':'0.01','position_id':str(number*10+2)}]}
    async def wait_sends(self,count):
        async def wait():
            while sum(len(adapter.calls) for adapter in self.adapters.values())<count:
                self.arrived.clear();await self.arrived.wait()
        await asyncio.wait_for(wait(),2)

    async def test_pending_limits_are_placed_not_filled_and_mixed_result_is_uncertain(self):
        for adapter in self.adapters.values():adapter.outcome='placed'
        payload=self.payload(1)
        for leg in payload['legs']:
            leg.pop('position_id');leg.update(order_type='limit',limit_price='1900')
        await self.queue.enqueue('pair',payload);self.release.set()
        await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual(self.queue.get(payload['request_id'])['status'],'placed')
        self.assertIsNone(self.dispatcher.unresolved())
        self.adapters['mt5-2'].outcome='rejected';payload['request_id']='mixed_limits_002'
        await self.queue.enqueue('pair',payload);await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual(self.queue.get(payload['request_id'])['status'],'uncertain')
        self.assertIn('Account 200: rejected',self.queue.get(payload['request_id'])['error'])
        self.adapters['mt5-1'].outcome='filled';payload['request_id']='unhedged_filled_003'
        await self.queue.enqueue('pair',payload);await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual(self.queue.get(payload['request_id'])['status'],'uncertain')
        self.assertIn('Account 100: filled',self.queue.get(payload['request_id'])['error'])
        resolved=self.queue.record_exposure_check(payload['request_id'],[])
        self.assertTrue(resolved['exposure_resolved'])
        self.assertEqual(resolved['result']['legs'][0]['status'],'filled')

    async def test_exposure_check_resolves_historical_warning_without_rewriting_outcomes(self):
        self.adapters['mt5-2'].outcome='rejected'
        payload=self.payload(1);await self.queue.enqueue('pair',payload);self.release.set()
        await asyncio.gather(*list(self.queue.tasks.values()))
        job=self.queue.record_exposure_check(payload['request_id'],[dict(account='200',ticket='12',lots='.01')])
        self.assertFalse(job['exposure_resolved'])
        job=self.queue.record_exposure_check(payload['request_id'],[])
        self.assertTrue(job['exposure_resolved']);self.assertEqual(job['status'],'partially_closed')
        self.assertEqual(job['result']['legs'][1]['status'],'rejected')

    async def test_exposure_check_cannot_clear_unknown_broker_outcomes(self):
        self.adapters['mt5-2'].outcome='unknown';payload=self.payload(1)
        await self.queue.enqueue('pair',payload);self.release.set();await asyncio.gather(*list(self.queue.tasks.values()))
        with self.assertRaises(ValueError):self.queue.record_exposure_check(payload['request_id'],[])
        self.assertEqual(len(self.queue.snapshot()['positions']),1)
    async def test_three_pairs_dispatch_before_any_ack_and_duplicate_position_is_refused(self):
        jobs=await asyncio.gather(*(self.queue.enqueue('pair',self.payload(number)) for number in (5,7,8)))
        self.assertEqual(len(jobs),3)
        await self.wait_sends(6)
        self.assertTrue(all(not task.done() for task in self.queue.tasks.values()))
        duplicate={**self.payload(5),'request_id':'different_close_005'}
        with self.assertRaises(PositionBusy):await self.queue.enqueue('pair',duplicate)
        await self.queue.enqueue('pair',self.payload(5))
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),6)
        self.release.set();await asyncio.gather(*list(self.queue.tasks.values()))
        snapshot=self.queue.snapshot()
        self.assertEqual({job['status'] for job in snapshot['items']},{'closed'})
        self.assertEqual(snapshot['positions'],[])
    async def test_partial_close_reserves_only_uncertain_leg_and_other_pairs_continue(self):
        self.adapters['mt5-2'].outcome='unknown'
        await self.queue.enqueue('pair',self.payload(5));await self.wait_sends(2)
        self.release.set();await asyncio.gather(*list(self.queue.tasks.values()))
        snapshot=self.queue.snapshot();self.assertEqual(snapshot['items'][0]['status'],'partially_closed')
        self.assertEqual([(row['account'],row['ticket']) for row in snapshot['positions']],[('200','52')])
        self.adapters['mt5-2'].outcome='filled'
        await self.queue.enqueue('pair',self.payload(7));await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual(next(job for job in self.queue.snapshot()['items'] if job['id']=='parallel_close_007')['status'],'closed')
        reports=[OrderAck(status='filled'),OrderAck(status='rejected',filled_lots='0')]
        self.dispatcher.reconcile_result('parallel_close_005',reports,False)
        self.assertEqual(self.queue.snapshot()['positions'],[])
    async def test_restart_keeps_uncertain_reservations_without_replaying_sends(self):
        await self.queue.enqueue('pair',self.payload(5));await self.wait_sends(2)
        tasks=list(self.queue.tasks.values())
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        restored=ExecutionQueue(self.dispatcher)
        snapshot=restored.snapshot()
        self.assertEqual(snapshot['items'][0]['status'],'uncertain')
        self.assertEqual(len(snapshot['positions']),2)
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),2)
        with self.assertRaises(PositionBusy):await restored.enqueue('pair',{**self.payload(5),'request_id':'restart_duplicate_005'})
        self.release.set()
        await restored.enqueue('pair',self.payload(7));await asyncio.gather(*list(restored.tasks.values()))
        self.assertEqual(next(job for job in restored.snapshot()['items'] if job['id']=='parallel_close_007')['status'],'closed')

    async def test_stale_preflight_releases_only_that_requests_reservations(self):
        async def stale(leg):raise ValueError('MT5 quote is stale, invalid or crossed')
        original=self.adapters['mt5-2'].prepare
        self.adapters['mt5-2'].prepare=stale
        job=await self.queue.enqueue('pair',self.payload(5))
        await asyncio.gather(*list(self.queue.tasks.values()))
        failed=self.queue.get(job['id'])
        self.assertEqual(failed['status'],'failed')
        self.assertIn('Leg 2',failed['error'])
        self.assertEqual(self.queue.snapshot()['positions'],[])
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),0)
        self.adapters['mt5-2'].prepare=original;self.release.set()
        await self.queue.enqueue('pair',{**self.payload(5),'request_id':'fresh_retry_005'})
        await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual(self.queue.get('fresh_retry_005')['status'],'closed')

    async def test_missing_request_recovery_prevents_a_late_command(self):
        identity=self.payload(5)['request_id']
        recovered=self.queue.recover_missing(identity)
        self.assertEqual(recovered['status'],'failed')
        with self.assertRaisesRegex(ValueError,'different settings'):await self.queue.enqueue('pair',self.payload(5))
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),0)

    async def test_close_all_skips_already_reserved_positions_and_restart_does_not_replay(self):
        await self.queue.enqueue('pair',self.payload(5));await self.wait_sends(2)
        all_legs=self.payload(5)['legs']+self.payload(7)['legs']
        job=await self.queue.enqueue('close_all',{'batch_id':'close_all_overlap_001','legs':all_legs})
        self.assertEqual(len(job['skipped']),2)
        await self.wait_sends(4)
        self.release.set();await asyncio.gather(*list(self.queue.tasks.values()))
        before=sum(len(adapter.calls) for adapter in self.adapters.values())
        restored=ExecutionQueue(self.dispatcher)
        self.assertEqual(restored.snapshot()['positions'],[])
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),before)
