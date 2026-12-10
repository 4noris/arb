import asyncio,copy,hashlib,json,tempfile,unittest
from pathlib import Path
from types import SimpleNamespace as NS
from router.dual_trade import DualTradeDispatcher
from router.position_sources import PositionSources
from router.mt5_trading import MT5TradeTransport,broker_comment

class PositionSourceTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.dispatcher=DualTradeDispatcher(Path(self.tmp.name)/'db.sqlite',{})
 def result(self,identity='original_open_001',status='filled'):
  return dict(request_id=identity,operation='open',status=status,context={'server':'broker-a'},settings={'legs':[dict(account='100',symbol='GOLD',side='buy')]},legs=[dict(client_order_id=identity+'-1',status=status,order_id='111',deal_id='222',filled_lots='.01')])
 def store(self,result):
  with self.dispatcher._db() as db:db.execute('INSERT INTO manual_pairs VALUES (?,?,?,0)',(result['request_id'],'digest',json.dumps(result)))
 def accounts(self):return [dict(account='100',symbol='GOLD',position_details=[dict(ticket='999',comment=broker_comment('original_open_001-1'),side='buy')])]
 def test_recovery_child_is_indexed_under_original_parent(self):
  child=self.result('re-child_001');child['settings']['parent_id']='original_open_001'
  self.store(child);index=PositionSources(self.dispatcher);index.sync()
  with self.dispatcher._db() as db:
   self.assertEqual(db.execute('SELECT pair_id FROM position_sources').fetchone()[0],'original_open_001')
 def test_split_recovery_positions_keep_one_parent_group(self):
  sources=[dict(client_id=identity,pair_id='parent',account=account,symbol='GOLD',side='buy',comment=identity,ticket=ticket,observed_ticket=ticket) for identity,account,ticket in [('parent-1','100','1'),('re-child-1','100','2'),('parent-2','200','3')]]
  groups=PositionSources.groups(sources)
  self.assertEqual(len(groups),1);self.assertTrue(groups[0]['expanded'])
  self.assertEqual(len(groups[0]['legs']),3)
 def test_opening_older_than_display_history_retains_exact_deal_attribution(self):
  self.store(self.result())
  for i in range(150):self.store(dict(request_id=f'later_close_{i:03d}',operation='close',legs=[],status='filled'))
  self.assertFalse(any(row['request_id']=='original_open_001' for row in self.dispatcher.history(100)))
  index=PositionSources(self.dispatcher)
  while not index.sync(50):pass
  sources=index.candidates(self.accounts(),'broker-a');self.assertEqual(len(sources),1)
  self.assertEqual(index.groups(sources),[])
  index.save_proofs('broker-a',[dict(client_id='original_open_001-1',ticket='999')])
  group=index.groups(index.candidates(self.accounts(),'broker-a'))[0]
  self.assertEqual(group['id'],'original_open_001');self.assertEqual(group['legs'][0]['ticket'],'999')
 def test_late_filled_result_is_indexed_after_cursor_already_passed_unknown_intent(self):
  self.store(self.result(status='unknown'));index=PositionSources(self.dispatcher);index.sync()
  self.assertEqual(index.candidates(self.accounts(),'broker-a'),[])
  self.dispatcher._write_outcome(self.result(),False)
  self.assertEqual(len(index.candidates(self.accounts(),'broker-a')),1)
 def test_corrected_deal_invalidates_cached_ticket_proof(self):
  self.store(self.result());index=PositionSources(self.dispatcher);index.sync()
  index.save_proofs('broker-a',[dict(client_id='original_open_001-1',ticket='999')])
  changed=self.result();changed['legs'][0]['deal_id']='333';self.dispatcher._write_outcome(changed,False)
  self.assertIsNone(index.candidates(self.accounts(),'broker-a')[0]['ticket'])
 def test_sources_cannot_cross_broker_or_reversed_position_side(self):
  self.store(self.result());index=PositionSources(self.dispatcher);index.sync()
  self.assertEqual(index.candidates(self.accounts(),'broker-b'),[])
  accounts=self.accounts();accounts[0]['position_details'][0]['side']='sell'
  self.assertEqual(index.candidates(accounts,'broker-a'),[])

class SourceProofTests(unittest.IsolatedAsyncioTestCase):
 async def test_api_attribution_resolves_old_opening_with_one_batched_readonly_proof(self):
  from unittest.mock import patch,AsyncMock
  import router.api as api
  with tempfile.TemporaryDirectory() as tmp:
   dispatcher=DualTradeDispatcher(Path(tmp)/'sources.db',{})
   identity='old_opening_api_001';client=identity+'-1'
   row=dict(request_id=identity,operation='open',status='filled',context={'server':'broker-a'},settings={'legs':[dict(account='100',symbol='GOLD',side='buy')]},legs=[dict(client_order_id=client,status='filled',order_id='111',deal_id='222',filled_lots='.01')])
   with dispatcher._db() as db:
    db.execute('INSERT INTO manual_pairs VALUES(?,?,?,0)',(identity,'digest',json.dumps(row)))
    for i in range(120):db.execute('INSERT INTO manual_pairs VALUES(?,?,?,0)',(f'later_close_{i:03d}','digest',json.dumps(dict(request_id=f'later_close_{i:03d}',operation='close',legs=[],status='filled'))))
   snapshot={'accounts':[dict(account='100',symbol='GOLD',position_details=[dict(ticket='999',comment=broker_comment(client),side='buy')])],'status':'live','revision':1}
   proof=AsyncMock(return_value=[dict(client_id=client,ticket='999')])
   native=MT5TradeTransport.__new__(MT5TradeTransport)
   with patch.object(api,'live_trades',dispatcher),patch.object(api,'hedge_pnl',NS(snapshot=lambda:snapshot)),patch.object(api,'settings',NS(credentials=lambda kind:{'server':'broker-a'})),patch.object(api,'recovery_reader',NS(source_positions=proof)),patch.object(api,'trading_connections',{'mt5-1':native}):
    first=await api.current_position_groups(actor='viewer');second=await api.current_position_groups(actor='viewer')
   self.assertEqual(first['groups'][0]['id'],identity);self.assertEqual(first['groups'][0]['legs'][0]['ticket'],'999')
   self.assertEqual(first,second);proof.assert_awaited_once()

 async def test_position_id_requires_exact_order_deal_account_symbol_and_side(self):
  transport=MT5TradeTransport.__new__(MT5TradeTransport);transport._connect=lambda:None;transport.module=NS()
  async def read(function,*args):return function(*args)
  transport._exclusive_run=read
  source=dict(client_id='source-1',deal_id='222',order_id='111',account='100',symbol='GOLD',side='buy',lots='.01')
  deal=NS(Deal=222,Order=111,Login=100,Symbol='GOLD',Action=0,Entry=0,PositionID=999,VolumeExt=1000000)
  transport.api=NS(DealRequestByTickets=lambda ids:[deal])
  self.assertEqual(await transport.source_positions([source]),[dict(client_id='source-1',ticket='999')])
  deal.Login=200;self.assertEqual(await transport.source_positions([source]),[])
  deal.Login=100;deal.Entry=1;self.assertEqual(await transport.source_positions([source]),[])
  deal.Entry=0;transport.api.DealRequestByTickets=lambda ids:[deal,deal]
  with self.assertRaisesRegex(ValueError,'Duplicate'):await transport.source_positions([source])

if __name__=='__main__':unittest.main()
