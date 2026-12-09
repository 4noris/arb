import asyncio
import tempfile
import unittest
from pathlib import Path
from router.dual_trade import DualTradeDispatcher,OrderAck
from router.execution_queue import ExecutionQueue
from router.close_reconciliation import CloseReconciler
from router.tests.test_bulk_close import Broker

class Inspector:
    def __init__(self):self.status='unknown';self.positions=[];self.calls=[]
    async def reconcile(self,leg,identity,created):
        self.calls.append(('history',leg.position_id))
        return OrderAck(status=self.status,filled_lots=str(leg.lots) if self.status=='filled' else '0',close_verified=True if self.status=='filled' else None)
    async def open_tickets(self,tickets):self.calls.append(('positions',tuple(tickets)));return self.positions

class CloseObservationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.release=asyncio.Event();self.release.set()
        self.brokers={name:Broker(self.release) for name in ('mt5-1','mt5-2')}
        self.brokers['mt5-1'].positions['11']=__import__('decimal').Decimal('.01')
        self.brokers['mt5-1'].unknown.add('11')
        self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'db.sqlite',self.brokers)
        self.queue=ExecutionQueue(self.dispatcher);self.inspector=Inspector();self.observer=CloseReconciler(self.queue,self.inspector)
        self.payload=dict(batch_id='observe_close_001',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='sell',lots='.01',position_id='11')])
        await self.queue.enqueue('close_all',self.payload);await asyncio.gather(*list(self.queue.tasks.values()))
    async def asyncTearDown(self):await self.observer.stop();self.tmp.cleanup()
    async def observe(self):await self.observer.observe(self.queue.get(self.payload['batch_id']))
    async def test_missing_callback_reconciles_only_after_authoritative_history(self):
        await self.observe();self.assertFalse(self.queue.get(self.payload['batch_id']).get('exposure_resolved',False))
        self.assertEqual(len(self.queue.snapshot()['positions']),1)
        self.inspector.status='filled';await self.observe()
        job=self.queue.get(self.payload['batch_id']);self.assertTrue(job['exposure_resolved']);self.assertEqual(job['close_observation']['status'],'resolved')
        self.assertEqual(len(self.brokers['mt5-1'].calls),1)
    async def test_absent_position_cannot_resolve_an_unknown_order(self):
        self.inspector.positions=[];await self.observe()
        self.assertEqual(self.queue.get(self.payload['batch_id'])['status'],'uncertain')
        self.assertNotIn('positions',[kind for kind,_ in self.inspector.calls])
    async def test_wrong_remaining_account_is_not_cleared(self):
        self.inspector.status='filled';self.inspector.positions=[dict(account='999',ticket='11',symbol='GOLD',lots='.01')]
        await self.observe();job=self.queue.get(self.payload['batch_id'])
        self.assertFalse(job.get('exposure_resolved',False));self.assertIn('ambiguous',job['close_observation']['message'])
    async def test_restart_preserves_attention_and_never_resends(self):
        job=self.queue.get(self.payload['batch_id']);job['close_observation']={'attempts':29}
        await self.observer.observe(job)
        restored=ExecutionQueue(self.dispatcher);observer=CloseReconciler(restored,self.inspector)
        self.assertEqual(restored.get(self.payload['batch_id'])['close_observation']['status'],'attention')
        self.assertEqual(observer._pending(),[]);self.assertEqual(len(self.brokers['mt5-1'].calls),1)
    async def test_resolved_request_never_reads_or_trades_again(self):
        self.inspector.status='filled';await self.observe();calls=len(self.inspector.calls)
        await self.observe();self.assertEqual(len(self.inspector.calls),calls)
        self.assertEqual(self.observer._pending(),[])

if __name__=='__main__':unittest.main()
