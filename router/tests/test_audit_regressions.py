import asyncio,copy,tempfile,time,unittest
from pathlib import Path
from types import SimpleNamespace as NS
from router.dual_trade import DualTradeDispatcher,OrderAck,TradeLeg
from router.execution_queue import ExecutionQueue
from router.mt5_trading import MT5TradeTransport,DealerResult,broker_comment
from router.tests.test_bulk_close import Broker

class AuditRaceRegressions(unittest.IsolatedAsyncioTestCase):
 async def asyncSetUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.release=asyncio.Event();self.release.set()
  self.brokers={key:Broker(self.release) for key in ('mt5-1','mt5-2')}
  self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'db.sqlite',self.brokers);self.queue=ExecutionQueue(self.dispatcher)
 async def asyncTearDown(self):
  self.release.set();await asyncio.gather(*list(self.queue.tasks.values()),return_exceptions=True);self.tmp.cleanup()
 def payload(self):
  from decimal import Decimal
  legs=[]
  for name,account,side,ticket in [('mt5-1','100','sell','11'),('mt5-2','200','buy','22')]:
   self.brokers[name].positions[ticket]=Decimal('.01');legs.append(dict(connection=name,account=account,symbol='GOLD',side=side,lots='.01',position_id=ticket))
  return dict(batch_id='audit_race_close_001',legs=legs)
 async def complete(self):await asyncio.gather(*list(self.queue.tasks.values()))
 async def test_old_completion_cannot_erase_new_exposure_proof(self):
  payload=self.payload();await self.queue.enqueue('close_all',payload);await self.complete()
  stale=self.queue.get(payload['batch_id']);self.queue.record_exposure_check(stale['id'],[])
  self.queue._complete(stale,stale['result']);self.assertTrue(self.queue.get(stale['id'])['exposure_resolved'])
 async def test_emergency_stop_during_intent_commit_sends_neither_leg(self):
  from router.dual_trade import TradePair
  permitted=[True]
  def admit(pair):
   if not permitted[0]:raise ValueError('Emergency stop')
  self.dispatcher.admit=admit;write=self.dispatcher._write_intent
  def commit(*args):
   result=write(*args);permitted[0]=False;return result
  self.dispatcher._write_intent=commit
  pair=TradePair(request_id='intent_stop_race_001',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots='.01'),dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='.01')])
  result=await self.dispatcher.execute(pair)
  self.assertEqual(result['status'],'rejected');self.assertTrue(all(row['sent'] is False for row in result['legs']))
  self.assertEqual(sum(len(b.calls) for b in self.brokers.values()),0)
  self.assertIsNone(self.dispatcher.unresolved())
 async def test_stop_and_rearm_cannot_revive_a_previously_admitted_request(self):
  from router.dual_trade import TradePair
  version=[1];self.dispatcher.context=lambda:{'control_generation':version[0]}
  write=self.dispatcher._write_intent
  def commit(*args):
   result=write(*args);version[0]+=1;return result
  self.dispatcher._write_intent=commit
  pair=TradePair(request_id='rearm_fence_race_001',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots='.01'),dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots='.01')])
  result=await self.dispatcher.execute(pair)
  self.assertEqual(result['status'],'rejected');self.assertEqual(result['context']['control_generation'],1)
  self.assertEqual(sum(len(b.calls) for b in self.brokers.values()),0)
 async def test_changed_execution_invalidates_old_proof_and_restores_ticket_reservation(self):
  payload=self.payload();await self.queue.enqueue('close_all',payload);await self.complete()
  job=self.queue.get(payload['batch_id']);self.queue.record_exposure_check(job['id'],[])
  changed=copy.deepcopy(job['result']);changed['results'][0]['legs'][0]['status']='unknown';changed['status']='partial'
  changed['results'][0]['status']='mixed'
  self.dispatcher._write_outcome(changed['results'][0],True)
  self.queue._complete(job,changed);current=self.queue.get(job['id'])
  self.assertFalse(current.get('exposure_resolved',False));self.assertEqual([(p['account'],p['ticket']) for p in self.queue.snapshot()['positions']],[('100','11')])
  with self.assertRaisesRegex(ValueError,'changed during'):self.queue.record_exposure_check(job['id'],[],job['result'])
 async def test_outcome_write_failure_after_send_keeps_unknown_intent_and_never_replays(self):
  payload=self.payload()
  self.dispatcher._write_outcome=lambda *args:(_ for _ in ()).throw(OSError('disk unavailable after SDK invocation'))
  await self.queue.enqueue('close_all',payload);await self.complete()
  self.assertEqual(len([x for b in self.brokers.values() for x in b.calls]),2)
  job=self.queue.get(payload['batch_id']);self.assertNotEqual(job['status'],'closed')
  restored=ExecutionQueue(self.dispatcher);await restored.enqueue('close_all',payload)
  self.assertEqual(len([x for b in self.brokers.values() for x in b.calls]),2)
  self.assertEqual(len(restored.snapshot()['positions']),2)
 async def test_close_callback_without_order_ticket_never_claims_full_fill(self):
  sink=DealerResult(asyncio.get_running_loop(),1000000)
  sink.OnDealerResult(NS(ResultRetcode=10009,ResultVolumeExt=1000000,ResultOrder=0,ResultDeal=123,ResultPrice=2000))
  report=await sink.future;self.assertEqual(report.status,'unknown')
 async def test_terminal_partial_history_releases_callback_without_retrying_order(self):
  transport=MT5TradeTransport.__new__(MT5TradeTransport);identity='terminal_partial_history_001';sink=object()
  transport.pending_sinks={identity:sink};transport.sinks=[sink];unsubscribed=[]
  transport.api=NS(DealerUnsubscribe=lambda value:(unsubscribed.append(value) or True))
  transport._reconcile=lambda *args:OrderAck(status='partial',filled_lots='.05',retcode=10010)
  async def read(function,*args):return function(*args)
  transport._exclusive_run=read
  leg=TradeLeg(connection='audit',account='100',symbol='GOLD',side='sell',lots='.1',position_id='11')
  report=await transport.reconcile(leg,identity,time.time())
  self.assertEqual(report.status,'partial');self.assertEqual(transport.pending_sinks,{})
  self.assertEqual(transport.sinks,[]);self.assertEqual(unsubscribed,[sink])

class AuditHistoryProofRegressions(unittest.TestCase):
 def transport(self,close=False):
  transport=MT5TradeTransport.__new__(MT5TradeTransport);transport._connect=lambda:None;transport.clock=None;transport.module=NS()
  leg=TradeLeg(connection='x',account='100',symbol='XAUUSD',side='sell' if close else 'buy',lots='.1',**({'position_id':'999'} if close else {}))
  identity='audit_history_proof_001'
  order=NS(Order=100,Login=100,Symbol='XAUUSD',Type=1 if close else 0,Comment=broker_comment(identity),VolumeInitialExt=10000000,VolumeCurrentExt=0,State=4)
  transport.api=NS(RequestGetAll=lambda:[],TimeServerRequest=lambda:int(time.time()*1000),HistoryRequest=lambda *args:[order])
  return transport,leg,identity
 def test_duplicate_partial_deals_cannot_sum_to_a_fabricated_full_fill(self):
  transport,leg,identity=self.transport()
  d=NS(Deal=321,Order=100,Login=100,Symbol='XAUUSD',Action=0,VolumeExt=5000000,Price=2000,PositionID=999,Entry=0)
  transport.api.DealRequest=lambda *args:[d,d]
  self.assertEqual(transport._reconcile(leg,identity,time.time()).status,'unknown')
 def test_close_history_cannot_match_a_different_position(self):
  transport,leg,identity=self.transport(True)
  d=NS(Deal=321,Order=100,Login=100,Symbol='XAUUSD',Action=1,VolumeExt=10000000,Price=2000,PositionID=888,Entry=1)
  transport.api.DealRequest=lambda *args:[d]
  self.assertEqual(transport._reconcile(leg,identity,time.time()).status,'unknown')

if __name__=='__main__':unittest.main()
