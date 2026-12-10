import asyncio
import tempfile
import unittest
from pathlib import Path
from router.dual_trade import DualTradeDispatcher,OrderAck
from router.execution_queue import ExecutionQueue
from router.pair_recovery import PairRecovery


class Adapter:
    def __init__(self,status):
        self.status=status;self.positions=[];self.pending=None;self.known=True;self.calls=[];self.cancels=0;self.race=False;self.close_status='filled';self.close_release=None
    async def prepare(self,leg):pass
    async def submit(self,leg,identity):
        self.calls.append((identity,leg.position_id))
        if leg.position_id:
            if self.close_release:await self.close_release.wait()
            if self.close_status=='filled':self.positions=[]
            return OrderAck(status=self.close_status,filled_lots=str(leg.lots) if self.close_status=='filled' else '0')
        return OrderAck(status=self.status,order_id='22' if self.status!='rejected' else None,filled_lots=str(leg.lots) if self.status=='filled' else '0')
    async def inspect_entry(self,leg,ack,created_at):
        return dict(known=self.known,terminal=not self.pending,pending=self.pending,positions=list(self.positions))
    async def cancel_pending(self,leg,pending,allowed):
        if not allowed():raise ValueError('Stopped')
        self.cancels+=1;self.pending=None
        if self.race:self.positions=[dict(account='2',symbol='Y',ticket='22',side='sell',lots='.01')]
        return dict(status='acknowledged',retcode=10009,sent=True)


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.allowed=True;self.connection='same'
        self.adapters={'mt5-1':Adapter('rejected'),'mt5-2':Adapter('filled')}
        self.adapters['mt5-2'].positions=[dict(account='2',symbol='Y',ticket='22',side='sell',lots='.01')]
        self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'journal.db',self.adapters)
        self.queue=ExecutionQueue(self.dispatcher)
        self.recovery=PairRecovery(self.queue,self.adapters,lambda:self.allowed,lambda:self.connection)
        self.queue.recovery=self.recovery
        self.payload=dict(request_id='protected_pair_001',legs=[dict(connection='mt5-1',account='1',symbol='X',side='buy',lots='.01'),dict(connection='mt5-2',account='2',symbol='Y',side='sell',lots='.01')])
    async def asyncTearDown(self):
        await self.recovery.stop()
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()),return_exceptions=True)
        self.tmp.cleanup()
    async def begin(self):
        await self.queue.enqueue('pair',self.payload)
        await asyncio.gather(*list(self.queue.tasks.values()))
    async def drive(self,count=8):
        for _ in range(count):
            if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
            if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
            state=self.recovery._load(self.payload['request_id'])
            if not state or state['status'] in ('recovered','balanced','attention'):return state
            state['next_check_at']=0  # Drive the persisted scheduler deterministically, without wall-clock sleeps.
            self.recovery._schedule(state)
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        return self.recovery._load(self.payload['request_id'])

    async def test_authoritatively_resolved_exposure_stops_inspection_and_closing(self):
        self.adapters['mt5-2'].known=False
        await self.begin();await self.drive(1)
        self.allowed=False
        identity=self.payload['request_id']
        state=self.recovery._load(identity)
        self.queue.record_exposure_check(identity,[])
        async def unexpected(*args):raise AssertionError('Resolved exposure must not be inspected or traded again')
        for adapter in self.adapters.values():adapter.inspect_entry=unexpected
        await self.recovery._step(state)
        self.assertEqual(self.recovery._load(identity)['status'],'recovered')
        self.assertEqual(sum(len(adapter.calls) for adapter in self.adapters.values()),2)
        self.assertEqual(self.queue.get(identity)['status'],'uncertain')

    async def test_stale_recovery_save_cannot_undo_authoritative_exposure_resolution(self):
        self.adapters['mt5-2'].known=False
        await self.begin();await self.drive(1)
        identity=self.payload['request_id'];stale=self.recovery._load(identity)
        self.queue.record_exposure_check(identity,[])
        self.assertEqual(self.recovery._load(identity)['status'],'recovered')
        self.recovery._save({**stale,'status':'reconciling','message':'Old worker state'})
        self.queue.update_recovery(identity,{**stale,'status':'reconciling'})
        job=self.queue.get(identity)
        self.assertTrue(job['exposure_resolved'])
        self.assertEqual(job['recovery']['status'],'recovered')
        self.assertEqual(job['status'],'uncertain')

    async def test_rejected_filled_closes_only_attributable_ticket_and_preserves_history(self):
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'recovered')
        self.assertEqual([ticket for _,ticket in self.adapters['mt5-2'].calls if ticket],['22'])
        job=self.queue.get(self.payload['request_id']);self.assertTrue(job['exposure_resolved'])
        self.assertEqual([leg['status'] for leg in job['result']['legs']],['rejected','filled'])
        self.assertEqual(self.queue.snapshot()['positions'],[])

    async def test_pending_counterpart_is_cancelled_without_opening_a_position(self):
        right=self.adapters['mt5-2'];right.status='placed';right.positions=[];right.pending=dict(ticket='22',comment='original',type=3)
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'recovered');self.assertEqual(right.cancels,1)
        self.assertFalse(any(ticket for _,ticket in right.calls))

    async def test_cancel_fill_race_is_reconciled_then_closed_once(self):
        right=self.adapters['mt5-2'];right.status='placed';right.positions=[];right.pending=dict(ticket='22',comment='original',type=3);right.race=True
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'recovered');self.assertEqual(right.cancels,1)
        self.assertEqual([ticket for _,ticket in right.calls if ticket],['22'])

    async def test_unknown_outcome_is_read_only_until_authoritative(self):
        right=self.adapters['mt5-2'];right.status='unknown';right.known=False
        await self.begin();state=await self.drive(2)
        self.assertEqual(state['status'],'reconciling');self.assertEqual(len(right.calls),1)
        right.known=True;state=await self.drive()
        self.assertEqual(state['status'],'recovered');self.assertEqual(len(right.calls),2)

    async def test_failed_recovery_close_is_not_automatically_resent(self):
        self.adapters['mt5-2'].close_status='unknown'
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'attention')
        self.assertFalse(self.queue.get(self.payload['request_id']).get('exposure_resolved',False))
        self.assertEqual(len([ticket for _,ticket in self.adapters['mt5-2'].calls if ticket]),1)
        self.assertEqual(len(self.queue.snapshot()['positions']),1)

    async def test_connection_change_blocks_compensation(self):
        self.adapters['mt5-2'].known=False
        await self.begin();await self.drive(1)
        self.connection='different';state=await self.drive()
        self.assertEqual(state['status'],'attention')
        self.assertIn('connection changed',state['message'])
        self.assertFalse(any(ticket for _,ticket in self.adapters['mt5-2'].calls))

    async def test_stopped_controls_pause_and_can_resume_reconciliation(self):
        right=self.adapters['mt5-2'];right.known=False
        await self.begin();await self.drive(1);self.allowed=False
        state=await self.drive(1);self.assertEqual(state['status'],'paused')
        self.assertFalse(any(ticket for _,ticket in right.calls))
        self.allowed=True;right.known=True;state=await self.drive()
        self.assertEqual(state['status'],'recovered')

    async def test_restart_does_not_repeat_possibly_sent_cancellation(self):
        right=self.adapters['mt5-2'];right.status='placed';right.positions=[];right.pending=dict(ticket='22',comment='original',type=3)
        async def uncertain(leg,pending,allowed):right.cancels+=1;return dict(status='unknown',sent=True)
        right.cancel_pending=uncertain
        await self.begin();await self.drive(2)
        restarted=PairRecovery(self.queue,self.adapters,lambda:True,lambda:self.connection)
        state=restarted._load(self.payload['request_id']);await restarted._step(state)
        self.assertEqual(right.cancels,1)
        self.assertEqual(restarted._load(state['id'])['status'],'reconciling')
        await restarted.stop()

    async def test_original_idempotent_replay_never_sends_another_close(self):
        await self.begin();await self.drive()
        await self.queue.enqueue('pair',self.payload)
        self.assertEqual(len(self.adapters['mt5-1'].calls),1);self.assertEqual(len(self.adapters['mt5-2'].calls),2)

    async def test_rejected_cancellation_keeps_pending_exposure_and_alerts_without_retry(self):
        right=self.adapters['mt5-2'];right.status='placed';right.positions=[];right.pending=dict(ticket='22',comment='original',type=3)
        async def rejected(leg,pending,allowed):right.cancels+=1;return dict(status='rejected',retcode=10006,sent=True)
        right.cancel_pending=rejected
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'attention');self.assertEqual(right.cancels,1)
        self.assertIn('order remains pending',state['message'])
        self.assertIsNotNone(right.pending)

    async def test_monitor_survives_transient_read_failures(self):
        from unittest.mock import patch,AsyncMock
        calls=[]
        async def poll():
            calls.append(True)
            if len(calls)==1:raise OSError('Transient journal failure')
            self.recovery.stopping=True
        self.recovery._poll=poll
        with self.assertLogs('router.recovery',level='ERROR'),patch('router.pair_recovery.asyncio.sleep',new=AsyncMock()):await self.recovery.run()
        self.assertEqual(len(calls),2)

    async def test_historical_requests_without_policy_are_not_recovered(self):
        self.queue.recovery=None;await self.begin()
        self.assertIsNone(self.recovery._load(self.payload['request_id']))
        self.assertEqual(len(self.adapters['mt5-2'].calls),1)

    async def test_two_unknowns_reconcile_to_hedged_fills_without_compensation(self):
        for adapter in self.adapters.values():adapter.status='unknown'
        async def inspect(leg,ack,created):
            return dict(known=True,terminal=True,pending=None,positions=[],outcome='filled',report=OrderAck(status='filled',order_id=leg.account,deal_id=leg.account,filled_lots=str(leg.lots),fill_price='100').model_dump())
        for adapter in self.adapters.values():adapter.inspect_entry=inspect
        await self.begin();state=await self.drive()
        self.assertEqual(state['status'],'balanced')
        self.assertEqual(self.queue.get(self.payload['request_id'])['status'],'filled')
        self.assertEqual(sum(len(a.calls) for a in self.adapters.values()),2)

    async def test_user_close_and_recovery_never_send_against_the_same_ticket(self):
        right=self.adapters['mt5-2'];right.known=False;right.close_release=asyncio.Event()
        await self.begin();await self.drive(1)
        await self.queue.enqueue('close_all',dict(batch_id='user_close_001',legs=[dict(connection='mt5-2',account='2',symbol='Y',side='buy',lots='.01',position_id='22')]))
        async def sent():
            while not any(ticket for _,ticket in right.calls):await asyncio.sleep(0)
        await asyncio.wait_for(sent(),1)
        right.known=True
        state=self.recovery._load(self.payload['request_id'])
        await self.recovery._step(state)
        self.assertEqual(self.recovery._load(state['id'])['status'],'waiting')
        self.assertEqual(len([ticket for _,ticket in right.calls if ticket]),1)
        right.close_release.set();await asyncio.gather(*list(self.queue.tasks.values()))
        state=self.recovery._load(state['id']);state['next_check_at']=0
        await self.recovery._step(state)
        self.assertEqual(self.recovery._load(state['id'])['status'],'recovered')
