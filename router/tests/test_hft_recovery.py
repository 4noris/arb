"""Offline burst/recovery fault tests; no MT5 module or credentials."""
import asyncio
import tempfile
import time
import os
import statistics
import unittest
from decimal import Decimal
from pathlib import Path
from router.dual_trade import DualTradeDispatcher,OrderAck,ExecutionGate
from router.execution_queue import ExecutionQueue
from router.pair_recovery import PairRecovery
from router.recovery_policy import RecoveryPolicy,missing_lots


class Broker:
    def __init__(self,account,fail=False):
        self.account=account;self.fail=fail;self.orders={};self.positions={};self.calls=[]
        self.partial_entry=False;self.partial_close=False;self.reject_close=False;self.unknown=False;self.proof_available=True
        self.reject_repairs=False;self.reject_code=10006;self.lost_repair_reply=False
        self.fail_repair_preflight=False
        self.fail_close_preflight=False
    async def prepare(self,leg):
        if self.fail_close_preflight and leg.position_id:
            self.fail_close_preflight=False;raise ValueError('Quote became stale before close dispatch')
        if self.fail_repair_preflight and self.orders and not leg.position_id:
            self.fail_repair_preflight=False;raise ValueError('Temporary preflight failure before intent')
        await asyncio.sleep(0)
    async def submit(self,leg,identity):
        assert identity not in self.orders,'Duplicate send'
        self.calls.append((identity,leg));await asyncio.sleep(0)
        lots=leg.lots;status='filled';ticket=str(10000+len(self.orders))
        if leg.position_id:
            ticket=leg.position_id
            if self.reject_close:self.reject_close=False;lots=Decimal('0');status='rejected'
            elif self.partial_close:self.partial_close=False;lots/=2;status='partial'
            if lots:
                self.positions[ticket]['lots']=str(Decimal(self.positions[ticket]['lots'])-lots)
                if Decimal(self.positions[ticket]['lots'])==0:self.positions.pop(ticket)
        else:
            if self.fail and not identity.startswith('re-') or self.reject_repairs and identity.startswith('re-'):lots=Decimal('0');status='rejected'
            elif self.partial_entry and not identity.startswith('re-'):lots/=2;status='partial'
            if lots:self.positions[ticket]=dict(account=leg.account,symbol=leg.symbol,side=leg.side,ticket=ticket,lots=str(lots))
        report=OrderAck(status=status,order_id=identity,deal_id=identity+'d' if lots else None,filled_lots=str(lots),fill_price='2000' if lots else None,retcode=self.reject_code if status=='rejected' else 10010 if status=='partial' else 10009,sent=True)
        self.orders[identity]=(leg,ticket,report)
        return report.model_copy(update={'status':'unknown'}) if self.unknown or self.lost_repair_reply and identity.startswith('re-') else report
    async def inspect_entry(self,leg,ack,created_at):
        row=self.orders[ack['client_order_id']];report=row[2]
        return dict(known=self.proof_available,terminal=self.proof_available,pending=None,outcome=report.status,report=report.model_dump(),positions=[dict(self.positions[row[1]])] if row[1] in self.positions else [])
    async def reconcile(self,leg,identity,created):
        if not self.proof_available:return OrderAck(status='unknown')
        return self.orders[identity][2]
    async def refresh_close(self,leg):
        row=self.positions.get(leg.position_id)
        return leg.model_copy(update={'lots':Decimal(row['lots'])}) if row else None


class Reader:
    def __init__(self,brokers):self.brokers=brokers
    async def inspect_entry(self,leg,*args):return await self.brokers[leg.connection].inspect_entry(leg,*args)
    async def reconcile(self,leg,*args):return await self.brokers[leg.connection].reconcile(leg,*args)
    async def open_tickets(self,tickets):
        return [dict(p) for broker in self.brokers.values() for ticket,p in broker.positions.items() if ticket in tickets]


class HftRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if os.getenv('FXC_STRESS_TIMING')=='1':asyncio.get_running_loop().set_debug(False)
        self.tmp=tempfile.TemporaryDirectory();self.policy=RecoveryPolicy(mode='complete',max_age_seconds=300,max_recovery_lots='10')
        self.brokers={'mt5-1':Broker('1',True),'mt5-2':Broker('2')}
        self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'ledger.db',self.brokers)
        self.queue=ExecutionQueue(self.dispatcher)
        self.recovery=PairRecovery(self.queue,self.brokers,lambda:True,lambda:'server',inspector=Reader(self.brokers),policy=lambda:self.policy)
        self.queue.recovery=self.recovery
    async def asyncTearDown(self):
        await self.recovery.stop()
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()),return_exceptions=True)
        self.tmp.cleanup()
    def payload(self,i=0,lots='.02'):
        return dict(request_id=f'hft_parent_{i:05d}',legs=[dict(connection='mt5-1',account='1',symbol='X',side='buy',lots=lots),dict(connection='mt5-2',account='2',symbol='Y',side='sell',lots=lots)])
    async def drain(self):
        for _ in range(150):
            if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
            if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
            states,missed=self.recovery._pending()
            if not states and not missed and not self.recovery.active:return
            await self.recovery._poll()
        self.fail('Recovery did not drain')
    async def test_missing_leg_completed_exactly_once(self):
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'balanced')
        self.assertEqual([str(leg.lots) for identity,leg in self.brokers['mt5-1'].calls if identity.startswith('re-')],['0.02'])
        self.assertEqual(sum(Decimal(p['lots']) for p in self.brokers['mt5-1'].positions.values()),Decimal('.02'))
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(len(self.brokers['mt5-1'].calls),2)
    async def test_partial_entry_repairs_only_deficit(self):
        broker=self.brokers['mt5-1'];broker.fail=False;broker.partial_entry=True
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual([leg.lots for identity,leg in broker.calls if identity.startswith('re-')],[Decimal('.01')])
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'balanced')
    async def test_unknown_original_is_never_blindly_retried(self):
        broker=self.brokers['mt5-1'];broker.unknown=True;broker.proof_available=False
        await self.queue.enqueue('pair',self.payload())
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        self.assertEqual(len(broker.calls),1)
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'reconciling')
        broker.proof_available=True;broker.unknown=False
        state=self.recovery._load('hft_parent_00000');state['next_check_at']=0;self.recovery._schedule(state)
        await self.drain();self.assertEqual(len(broker.calls),2)
    async def test_confirmed_partial_recovery_close_retries_current_volume(self):
        self.policy=RecoveryPolicy(mode='flatten',max_age_seconds=300)
        broker=self.brokers['mt5-2'];broker.partial_close=True
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual([leg.lots for _,leg in broker.calls if leg.position_id],[Decimal('.02'),Decimal('.01')])
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'recovered')
        self.assertFalse(broker.positions)
    async def test_confirmed_rejected_close_retries_without_reopening(self):
        self.policy=RecoveryPolicy(mode='flatten',max_age_seconds=300)
        broker=self.brokers['mt5-2'];broker.reject_close=True
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(len([leg for _,leg in broker.calls if leg.position_id]),2)
        self.assertEqual(len([leg for _,leg in broker.calls if not leg.position_id]),1)
        self.assertFalse(broker.positions)
    async def test_legacy_preflight_close_without_timestamp_does_not_query_nonexistent_order(self):
        self.policy=RecoveryPolicy(mode='flatten',max_age_seconds=300)
        broker=self.brokers['mt5-2'];broker.fail_close_preflight=True
        write=self.dispatcher._write_batch
        def legacy_write(identity,result):
            for row in result.get('preflight_results',{}).values():row.pop('created_at',None)
            return write(identity,result)
        self.dispatcher._write_batch=legacy_write
        await self.queue.enqueue('pair',self.payload());await self.drain()
        state=self.recovery._load('hft_parent_00000')
        self.assertEqual(state['status'],'recovered');self.assertEqual(state['close_attempt'],2)
        self.assertEqual(len([leg for _,leg in broker.calls if leg.position_id]),1)
        self.assertFalse(broker.positions)
    async def test_restart_reuses_durable_child_and_never_duplicates(self):
        await self.queue.enqueue('pair',self.payload());await self.drain()
        count=sum(len(b.calls) for b in self.brokers.values())
        await self.recovery.stop()
        restarted=PairRecovery(self.queue,self.brokers,lambda:True,lambda:'server',inspector=Reader(self.brokers),policy=lambda:self.policy)
        await restarted._poll();self.assertFalse(restarted.active)
        self.assertEqual(sum(len(b.calls) for b in self.brokers.values()),count)
        await restarted.stop()
    async def test_lost_repair_reply_uses_actual_deal_before_any_retry(self):
        broker=self.brokers['mt5-1'];broker.lost_repair_reply=True
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'balanced')
        self.assertEqual(len(broker.calls),2)
    async def test_proven_unsent_preflight_failure_retries_without_duplicate(self):
        broker=self.brokers['mt5-1'];broker.fail_repair_preflight=True
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'balanced')
        self.assertEqual(len(self.recovery._load('hft_parent_00000')['entries']),2)
        self.assertEqual(len(broker.calls),2)
    async def test_permanent_rejection_is_not_retried(self):
        broker=self.brokers['mt5-1'];broker.reject_code=10013
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(len(broker.calls),1)
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'recovered')
        self.assertFalse(self.brokers['mt5-2'].positions)
    async def test_retry_limit_falls_back_to_flatten_without_infinite_orders(self):
        broker=self.brokers['mt5-1'];broker.reject_repairs=True
        self.policy=RecoveryPolicy(mode='complete',max_attempts=2,max_age_seconds=300)
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(len(broker.calls),3)
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'recovered')
        self.assertFalse(self.brokers['mt5-2'].positions)
    async def test_external_close_never_causes_reopening(self):
        broker=self.brokers['mt5-2'];broker.proof_available=False
        await self.queue.enqueue('pair',self.payload())
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        broker.positions.clear();broker.proof_available=True
        state=self.recovery._load('hft_parent_00000');state['next_check_at']=0;self.recovery._schedule(state)
        await self.drain();self.assertEqual(len(self.brokers['mt5-1'].calls),1)
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'recovered')
    async def test_attempted_batch_child_recovers_without_changing_stop_on_failure_policy(self):
        await self.queue.enqueue('batch',dict(batch_id='hft_batch_00001',count=4,legs=self.payload()['legs']))
        await self.drain()
        batch=self.dispatcher.batch_result('hft_batch_00001')
        self.assertEqual(batch['status'],'stopped')
        self.assertEqual(batch['completed'],1)
        self.assertEqual(len(batch['results']),4)
        rows=[row for row in batch['results'] if row]
        self.assertEqual(len(rows),1)
        for row in rows:self.assertEqual(self.recovery._load(row['request_id'])['status'],'balanced')
        self.assertEqual(len(self.brokers['mt5-1'].calls),2)
    async def test_recovery_policy_frozen_at_original_admission(self):
        broker=self.brokers['mt5-1'];broker.proof_available=False
        await self.queue.enqueue('pair',self.payload())
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        self.policy=RecoveryPolicy(mode='flatten')
        self.assertEqual(self.recovery._load('hft_parent_00000')['policy']['mode'],'complete')
    async def test_time_limit_retains_exposure_without_new_sends(self):
        broker=self.brokers['mt5-1'];broker.proof_available=False
        await self.queue.enqueue('pair',self.payload())
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        state=self.recovery._load('hft_parent_00000');state['retry_started_at']=time.time()-400
        await self.recovery._step(state)
        self.assertEqual(self.recovery._load(state['id'])['status'],'attention')
        self.assertEqual(len(broker.calls),1)
    async def test_disconnect_after_planning_resumes_same_child_after_restart(self):
        enqueue=self.queue.enqueue;failed=[]
        async def disconnect(kind,payload):
            if kind=='recovery_entry' and not failed:failed.append(True);raise ConnectionError('Disconnected before admission')
            return await enqueue(kind,payload)
        self.queue.enqueue=disconnect
        await self.queue.enqueue('pair',self.payload())
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        if self.recovery.active:await asyncio.gather(*list(self.recovery.active.values()))
        state=self.recovery._load('hft_parent_00000');identity=state['entries'][0]['payload']['request_id']
        self.assertEqual(state['status'],'reconciling')
        self.assertIsNone(self.queue.get(identity))
        await self.recovery.stop();self.queue.enqueue=enqueue
        restarted=PairRecovery(self.queue,self.brokers,lambda:True,lambda:'server',inspector=Reader(self.brokers),policy=lambda:self.policy)
        self.queue.recovery=restarted
        await restarted._step(state);await restarted._step(restarted._load(state['id']))
        self.assertEqual(restarted._load(state['id'])['status'],'balanced')
        self.assertEqual([i for i,_ in self.brokers['mt5-1'].calls if i.startswith('re-')],[identity+'-1'])
        await restarted.stop()
    async def test_source_reservation_blocks_overlapping_user_close_only(self):
        entered=asyncio.Event();release=asyncio.Event();enqueue=self.queue.enqueue
        async def pause(kind,payload):
            if kind=='recovery_entry':entered.set();await release.wait()
            return await enqueue(kind,payload)
        self.queue.enqueue=pause
        await self.queue.enqueue('pair',self.payload());await asyncio.wait_for(entered.wait(),5)
        position=next(iter(self.brokers['mt5-2'].positions.values()))
        from router.execution_queue import PositionBusy
        with self.assertRaises(PositionBusy):
            await enqueue('close_all',dict(batch_id='overlap_user_close',legs=[dict(connection='mt5-2',account='2',symbol='Y',side='buy',lots=position['lots'],position_id=position['ticket'])]))
        release.set();await self.drain()
        self.assertFalse(self.queue.snapshot()['positions'])
    async def test_risk_limit_blocks_completion_and_reports_residual(self):
        self.policy=RecoveryPolicy(mode='complete',max_recovery_lots='.001',max_age_seconds=300)
        await self.queue.enqueue('pair',self.payload());await self.drain()
        self.assertEqual(self.recovery._load('hft_parent_00000')['status'],'attention')
        self.assertEqual(len(self.brokers['mt5-1'].calls),1)
    async def test_rapid_burst_backlog_is_drained_without_missing_parent(self):
        count=int(os.getenv('FXC_STRESS_PAIRS','40'));started=time.perf_counter()
        payloads=[self.payload(i) for i in range(count)]
        await asyncio.gather(*(self.queue.enqueue('pair',p) for p in payloads+payloads))
        await self.drain()
        for payload in payloads:self.assertEqual(self.recovery._load(payload['request_id'])['status'],'balanced')
        for broker in self.brokers.values():
            self.assertEqual(sum((Decimal(p['lots']) for p in broker.positions.values()),Decimal('0')),Decimal(count)*Decimal('.02'))
            self.assertEqual(len({identity for identity,_ in broker.calls}),len(broker.calls))
        self.assertEqual(len(self.brokers['mt5-1'].calls),count*2)
        self.assertEqual(len(self.brokers['mt5-2'].calls),count)
        self.assertFalse(self.queue.snapshot()['positions'])
        latencies=sorted((self.recovery._load(p['request_id'])['updated_at']-self.queue.get(p['request_id'])['created_at'])*1000 for p in payloads)
        self.stress_report=dict(pairs=count,client_submissions=count*2,broker_orders=sum(len(b.calls) for b in self.brokers.values()),duplicate_sends=0,unrecovered_pairs=0,remaining_reservations=0,seconds=round(time.perf_counter()-started,3),asyncio_debug=asyncio.get_running_loop().get_debug(),completion_ms=dict(median=round(statistics.median(latencies),3),p95=round(latencies[int((count-1)*.95)],3),p99=round(latencies[int((count-1)*.99)],3)),live_orders_sent=0)
    async def test_recovery_overtakes_waiting_normal_execution(self):
        gate=ExecutionGate();seen=[]
        async def enter(name):
            async with gate:seen.append(name)
        async with gate:
            normal=asyncio.create_task(enter('normal'));await asyncio.sleep(0)
            with gate.recovery_priority():recovery=asyncio.create_task(enter('recovery'))
            await asyncio.sleep(0)
        await asyncio.gather(normal,recovery)
        self.assertEqual(seen,['recovery','normal'])
    async def test_cancelled_waiter_does_not_block_gate(self):
        gate=ExecutionGate()
        async with gate:
            task=asyncio.create_task(gate.__aenter__());await asyncio.sleep(0);task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
        async with gate:self.assertTrue(gate.locked())
    def test_decimal_missing_volume(self):
        self.assertEqual(missing_lots('.03','.02'),Decimal('.01'))
        for filled in ('NaN','-.01','.04'):
            with self.assertRaises(ValueError):missing_lots('.03',filled)


class ResidualCloseRetryTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp=HftRecoveryTests.asyncSetUp
    asyncTearDown=HftRecoveryTests.asyncTearDown
    payload=HftRecoveryTests.payload
    async def prepare_close(self,partial=True,reject=False):
        self.brokers['mt5-1'].fail=False
        await self.queue.enqueue('pair',self.payload())
        await asyncio.gather(*list(self.queue.tasks.values()))
        self.brokers['mt5-2'].partial_close=partial;self.brokers['mt5-2'].reject_close=reject
        legs=[dict(connection=name,account=p['account'],symbol=p['symbol'],side='sell' if p['side']=='buy' else 'buy',lots=p['lots'],position_id=p['ticket']) for name,broker in self.brokers.items() for p in broker.positions.values()]
        await self.queue.enqueue('close_all',dict(batch_id='user_residual_close',legs=legs))
        await asyncio.gather(*list(self.queue.tasks.values()))
        from router.close_reconciliation import CloseReconciler
        from router.residual_close_recovery import ResidualCloseRecovery
        self.retry=ResidualCloseRecovery(self.queue,lambda:True)
        self.observer=CloseReconciler(self.queue,Reader(self.brokers),recover_residual=self.retry.retry)
        return self.queue.get('user_residual_close')
    async def test_manual_partial_close_retries_exact_residual(self):
        job=await self.prepare_close()
        await self.observer.observe(job)
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        self.assertEqual([leg.lots for _,leg in self.brokers['mt5-2'].calls if leg.position_id],[Decimal('.02'),Decimal('.01')])
        self.assertFalse(self.brokers['mt5-2'].positions)
        await self.observer.observe(self.queue.get(job['id']))
        self.assertTrue(self.queue.get(job['id'])['exposure_resolved'])
    async def test_no_retry_for_ambiguous_broker_result(self):
        job=await self.prepare_close();self.brokers['mt5-2'].proof_available=False
        await self.observer.observe(job)
        self.assertEqual(len([leg for _,leg in self.brokers['mt5-2'].calls if leg.position_id]),1)
        self.assertTrue(self.queue.snapshot()['positions'])
    async def test_historical_close_without_policy_is_not_enrolled(self):
        job=await self.prepare_close();job.pop('recovery_policy');self.queue._save(job)
        await self.observer.observe(job)
        self.assertEqual(len([leg for _,leg in self.brokers['mt5-2'].calls if leg.position_id]),1)
    async def test_direct_retry_reuses_same_id_on_repeated_observation(self):
        job=await self.prepare_close();await self.observer.observe(job)
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        identity=self.queue.get(job['id'])['residual_retry']['payload']['batch_id']
        await self.observer.observe(self.queue.get(job['id']))
        self.assertEqual(self.queue.get(job['id'])['residual_retry']['payload']['batch_id'],identity)
        self.assertFalse(self.brokers['mt5-2'].positions)
    async def test_disabled_controls_block_direct_retry(self):
        job=await self.prepare_close();self.retry.allowed=lambda:False
        await self.observer.observe(job)
        self.assertNotIn('residual_retry',self.queue.get(job['id']))
    async def test_retry_child_cannot_create_an_independent_retry_tree(self):
        job=await self.prepare_close();await self.observer.observe(job)
        if self.queue.tasks:await asyncio.gather(*list(self.queue.tasks.values()))
        child=self.queue.get(self.queue.get(job['id'])['residual_retry']['payload']['batch_id'])
        self.assertIsNone(self.retry._plan(child,[dict(account='2',symbol='Y',ticket='10000',lots='.01')]))
    async def test_increased_exposure_is_not_closed_automatically(self):
        job=await self.prepare_close()
        p=next(iter(self.brokers['mt5-2'].positions.values()));p['lots']='.03'
        await self.observer.observe(job)
        self.assertNotIn('residual_retry',self.queue.get(job['id']))
    async def test_restart_before_close_intent_advances_only_proven_unsent_child(self):
        job=await self.prepare_close();self.retry.allowed=lambda:False
        await self.observer.observe(job)
        current=self.queue.get(job['id']);positions=list(self.brokers['mt5-2'].positions.values())
        plan=self.retry._plan(current,positions)
        from router.dual_trade import CloseBatch
        self.queue._admit('close_all',CloseBatch.model_validate(plan['payload']))
        restarted=ExecutionQueue(self.dispatcher)
        self.assertEqual(restarted.get(plan['payload']['batch_id'])['status'],'failed')
        again=self.retry._plan(self.queue.get(job['id']),positions)
        self.assertEqual(again['attempt'],2)
        self.assertNotEqual(again['payload']['batch_id'],plan['payload']['batch_id'])
