import asyncio
from pathlib import Path
import tempfile
import unittest

from router.dual_trade import DualTradeDispatcher, OrderAck, TradePair,TradeBatch,CloseBatch,ExecutionGate


def pair(identity='request_001'):
    return TradePair(request_id=identity, legs=[
        dict(connection='one', account='100', symbol='XAUUSD', side='buy', lots='0.1'),
        dict(connection='two', account='200', symbol='GOLD', side='sell', lots='0.2')])


class Transport:
    def __init__(self, gate=None, fail=False, preflight=False):
        self.gate, self.fail, self.preflight = gate, fail, preflight
        self.calls = []

    async def prepare(self, leg):
        if self.preflight:
            raise ValueError('Invalid symbol')

    async def submit(self, leg, client_order_id):
        self.calls.append(client_order_id)
        if self.gate:
            self.gate.set()
            await asyncio.sleep(0)
        if self.fail:
            raise TimeoutError()
        return OrderAck(status='accepted', order_id=client_order_id)


class DispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_confirmations_overlap_but_never_overlap_preparation(self):
        gate=ExecutionGate();release=asyncio.Event();entered=[asyncio.Event(),asyncio.Event()];prepared=asyncio.Event()
        async def confirm(index):
            async with gate.confirmation():
                entered[index].set();await release.wait()
        async def prepare():
            async with gate:prepared.set()
        confirmations=[asyncio.create_task(confirm(index)) for index in range(2)]
        await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered)),1)
        preparation=asyncio.create_task(prepare())
        self.assertTrue(gate.locked());self.assertFalse(prepared.is_set())
        release.set();await asyncio.gather(*confirmations,preparation)
        self.assertTrue(prepared.is_set());self.assertFalse(gate.locked())

    async def test_close_all_handles_unequal_accounts_and_replay(self):
        class Filled(Transport):
            async def submit(inner,leg,identity):
                inner.calls.append((identity,leg.position_id))
                return OrderAck(status='filled',filled_lots=str(leg.lots))
        adapters={'mt5-1':Filled(),'mt5-2':Filled()}
        dispatcher=DualTradeDispatcher(self.db,adapters)
        legs=[dict(connection=connection,account=account,symbol=symbol,side=side,lots='0.01',position_id=ticket)
              for connection,account,symbol,side,ticket in [('mt5-1','100','XAUUSD','sell','11'),('mt5-1','100','XAUUSD','sell','12'),('mt5-2','200','GOLD','buy','21')]]
        batch=CloseBatch(batch_id='close_all_test_001',legs=legs)
        result=await dispatcher.execute_close_batch(batch)
        self.assertEqual((result['status'],result['completed']),('completed',2))
        self.assertEqual([len(row['legs']) for row in result['results']],[2,1])
        self.assertEqual({ticket for adapter in adapters.values() for _,ticket in adapter.calls},{'11','12','21'})
        self.assertEqual(await dispatcher.execute_close_batch(batch),result)
        self.assertEqual(sum(len(adapter.calls) for adapter in adapters.values()),3)
        with self.assertRaises(ValueError):CloseBatch(batch_id='duplicate_close_001',legs=[legs[0],legs[0]])
        with self.assertRaises(ValueError):CloseBatch(batch_id='invalid_close_001',legs=[{**legs[0],'position_id':None}])

    async def test_close_all_continues_independent_tickets_after_uncertain_result(self):
        adapters={'mt5-1':Transport(fail=True),'mt5-2':Transport(fail=True)}
        dispatcher=DualTradeDispatcher(self.db,adapters)
        batch=CloseBatch(batch_id='close_all_stop_001',legs=[dict(connection='mt5-1',account='100',symbol='XAUUSD',side='sell',lots='0.01',position_id=str(ticket)) for ticket in (11,12)])
        result=await dispatcher.execute_close_batch(batch)
        self.assertEqual((result['status'],result['completed']),('partial',2))
        self.assertEqual(len(adapters['mt5-1'].calls),2)
        self.assertIsNotNone(dispatcher.unresolved())

    async def test_missing_batch_recovery_prevents_delayed_batch_execution(self):
        adapters={'one':Transport(),'two':Transport()}
        dispatcher=DualTradeDispatcher(self.db,adapters)
        recovered=await dispatcher.recover_unsubmitted_batch('missing_batch_001')
        self.assertEqual((recovered['status'],recovered['results']),('interrupted',[]))
        with self.assertRaisesRegex(ValueError,'different settings'):
            await dispatcher.execute_batch(TradeBatch(batch_id='missing_batch_001',count=2,legs=pair().legs))
        self.assertEqual([adapter.calls for adapter in adapters.values()],[[],[]])

    async def test_missing_pending_recovery_reserves_id_without_sending(self):
        adapters={'one':Transport(),'two':Transport()}
        dispatcher=DualTradeDispatcher(self.db,adapters)
        recovered=await dispatcher.recover_unsubmitted('missing_close_001')
        self.assertEqual(recovered['status'],'rejected')
        self.assertTrue(all(leg['sent'] is False for leg in recovered['legs']))
        with self.assertRaisesRegex(ValueError,'different trade settings'):
            await dispatcher.execute(pair('missing_close_001'))
        self.assertEqual([adapter.calls for adapter in adapters.values()],[[],[]])
        self.assertIsNone(dispatcher.unresolved())

    async def test_recovery_never_clears_an_existing_unknown_outcome(self):
        dispatcher=DualTradeDispatcher(self.db,{'one':Transport(fail=True),'two':Transport(fail=True)})
        original=await dispatcher.execute(pair('unknown_close_001'))
        recovered=await dispatcher.recover_unsubmitted('unknown_close_001')
        self.assertEqual(recovered,original)
        self.assertEqual(recovered['status'],'unknown')
        self.assertEqual(dispatcher.unresolved(),'unknown_close_001')

    async def test_intent_is_durable_before_both_sends_and_final_write_occurs_once(self):
        from contextlib import contextmanager
        from unittest.mock import patch
        statements=[]
        class Checked(Transport):
            async def submit(inner,leg,identity):
                with dispatcher._db() as db:
                    row=db.execute('SELECT unresolved FROM manual_pairs WHERE id=?',('durable_fast_001',)).fetchone()
                    self.assertEqual(row,(1,))
                return OrderAck(status='filled',filled_lots=str(leg.lots),fill_price='2000')
        dispatcher=DualTradeDispatcher(self.db,{'one':Checked(),'two':Checked()})
        original=dispatcher._db
        @contextmanager
        def observed():
            with original() as db:
                db.set_trace_callback(statements.append)
                yield db
        with patch.object(dispatcher,'_db',observed):
            result=await dispatcher.execute(pair('durable_fast_001'))
        self.assertEqual(result['status'],'filled')
        self.assertEqual(len([sql for sql in statements if sql.startswith('UPDATE manual_pairs')]),1)
        self.assertTrue(all(result[name]>=0 for name in ('prepare_ms','validation_ms','journal_ms')))

    async def test_batch_unique_ids_replay_and_stop_on_failure(self):
        class Filled(Transport):
            async def submit(inner,leg,identity):
                inner.calls.append(identity)
                return OrderAck(status='filled',filled_lots=str(leg.lots),fill_price='2000')
        transports={'one':Filled(),'two':Filled()}
        dispatcher=DualTradeDispatcher(self.db,transports)
        batch=TradeBatch(batch_id='batch_001',count=3,legs=pair().legs)
        result=await dispatcher.execute_batch(batch)
        self.assertEqual((result['status'],result['completed']),('completed',3))
        ids=[leg['client_order_id'] for row in result['results'] for leg in row['legs']]
        self.assertEqual(len(set(ids)),6)
        self.assertEqual(result['planned_lots'],['0.3','0.6'])
        await dispatcher.execute_batch(batch)
        self.assertEqual(len(transports['one'].calls),3)
        with self.assertRaises(ValueError):await dispatcher.execute_batch(batch.model_copy(update={'count':4}))
        broken=DualTradeDispatcher(Path(self.temp.name)/'broken.db',{'one':Filled(),'two':Transport(fail=True)})
        stopped=await broken.execute_batch(batch)
        self.assertEqual((stopped['status'],stopped['completed']),('stopped',1))
        self.assertEqual(sum(row is not None for row in stopped['results']),1)
        self.assertIsNotNone(broken.unresolved())

    async def test_batch_restart_never_resends_unsent_pairs(self):
        dispatcher=DualTradeDispatcher(self.db,{'one':Transport(),'two':Transport()})
        batch=TradeBatch(batch_id='restart_batch',count=3,legs=pair().legs)
        first=await dispatcher.execute_batch(batch)
        resumed=DualTradeDispatcher(self.db,{'one':Transport(),'two':Transport()})
        replay=await resumed.execute_batch(batch)
        self.assertEqual(first['pair_ids'],replay['pair_ids'])
        self.assertEqual(replay['completed'],1)
        self.assertFalse(resumed.transports['one'].calls)
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / 'pairs.db'

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def test_both_sends_enter_before_either_completes_and_no_duplicates(self):
        arrived = [asyncio.Event(), asyncio.Event()]

        class Gated(Transport):
            async def submit(inner, leg, identity):
                index = 0 if leg.account == '100' else 1
                arrived[index].set()
                await asyncio.wait_for(arrived[1-index].wait(), .5)
                return await super(Gated, inner).submit(leg, identity)

        a, b = Gated(), Gated()
        dispatcher = DualTradeDispatcher(self.db, {'one': a, 'two': b})
        result = await dispatcher.execute(pair())
        self.assertEqual(result['status'], 'accepted')
        restarted = DualTradeDispatcher(self.db, {'one': a, 'two': b})
        self.assertEqual(await restarted.execute(pair()), result)
        self.assertEqual(len(a.calls), 1)
        self.assertEqual(len(b.calls), 1)

    async def test_failed_preflight_sends_neither(self):
        a, b = Transport(), Transport(preflight=True)
        dispatcher = DualTradeDispatcher(self.db, {'one': a, 'two': b})
        with self.assertRaisesRegex(ValueError, 'neither order'):
            await dispatcher.execute(pair())
        self.assertEqual(a.calls + b.calls, [])

    async def test_unknown_result_is_preserved_without_blocking_independent_ids(self):
        a, b = Transport(), Transport(fail=True)
        dispatcher = DualTradeDispatcher(self.db, {'one': a, 'two': b})
        result = await dispatcher.execute(pair())
        self.assertEqual(result['status'], 'mixed')
        restarted = DualTradeDispatcher(self.db, {'one': a, 'two': b})
        independent=await restarted.execute(pair('request_002'))
        self.assertEqual(independent['status'],'mixed')
        self.assertEqual(restarted.result('request_001')['status'],'mixed')
        self.assertEqual(len(a.calls),2)

    async def test_id_cannot_be_reused_for_changed_settings(self):
        dispatcher = DualTradeDispatcher(self.db, {'one': Transport(), 'two': Transport()})
        await dispatcher.execute(pair())
        changed = pair().model_dump()
        changed['legs'][0]['lots'] = '1'
        with self.assertRaisesRegex(ValueError, 'different trade settings'):
            await dispatcher.execute(TradePair(**changed))

    async def test_unknown_reconciliation_cannot_clear_latch(self):
        dispatcher=DualTradeDispatcher(self.db,{'one':Transport(),'two':Transport(fail=True)})
        await dispatcher.execute(pair())
        with self.assertRaisesRegex(ValueError,'authoritative'):
            dispatcher.reconcile_result(pair().request_id,[OrderAck(status='filled'),OrderAck(status='unknown')],True)
        self.assertEqual(dispatcher.unresolved(),pair().request_id)

    async def test_known_mixed_exposure_requires_acknowledgement(self):
        dispatcher=DualTradeDispatcher(self.db,{'one':Transport(),'two':Transport(fail=True)})
        await dispatcher.execute(pair())
        reports=[OrderAck(status='filled'),OrderAck(status='rejected')]
        dispatcher.reconcile_result(pair().request_id,reports)
        self.assertIsNotNone(dispatcher.unresolved())
        result=dispatcher.reconcile_result(pair().request_id,reports,True)
        self.assertTrue(result['exposure_acknowledged'])
        self.assertIsNone(dispatcher.unresolved())
