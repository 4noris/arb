"""Seeded simultaneous-fault combinations with an independent integer ledger oracle."""
import asyncio,random,tempfile,unittest
from decimal import Decimal
from itertools import product
from pathlib import Path
from router.tests.test_audit_matrix import LedgerBroker
from router.dual_trade import DualTradeDispatcher
from router.execution_queue import ExecutionQueue

SEED=20261209
CASES=random.Random(SEED).sample(list(product(range(12),repeat=2)),60)
class AuditCombinedFaults(unittest.IsolatedAsyncioTestCase):pass

def scenario(i,modes):
 async def run(self):
  rng=random.Random(SEED+i);pairs=rng.randrange(1,6);lots=Decimal(rng.randrange(1,51)*2)/100
  with tempfile.TemporaryDirectory(prefix='audit-multiple-fault-') as tmp:
   brokers={'mt5-1':LedgerBroker('100',1000+i*2),'mt5-2':LedgerBroker('200',1001+i*2)}
   dispatcher=DualTradeDispatcher(Path(tmp)/'journal.db',brokers);queue=ExecutionQueue(dispatcher)
   for n in range(pairs):
    await queue.enqueue('pair',dict(request_id=f'combined_open_{i:03d}_{n}',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots=str(lots)),dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots=str(lots))]));await asyncio.gather(*list(queue.tasks.values()))
   legs=[];expected={};targets={};faults={}
   for (name,b),mode in zip(brokers.items(),modes):
    b.mode=mode;b.target=next(iter(b.positions));targets[name]=b.target
    for ticket,p in b.positions.items():legs.append(dict(connection=name,account=b.account,symbol='GOLD',side='sell' if p['side']=='buy' else 'buy',lots=str(lots),position_id=ticket));expected[(name,ticket)]=p['volume'];faults[(name,ticket)]=mode if ticket==b.target else 0
    key=(name,b.target)
    if mode==1:b.positions[b.target]['volume']//=2;expected[key]//=2
    if mode==2:b.positions.pop(b.target);expected.pop(key)
    if mode==10:b.positions[b.target]['volume']+=1000000;expected[key]+=1000000
   first_valid=[(name,targets[name]) for name,mode in zip(brokers,modes) if mode not in (2,8,10)]
   blocked_first=any(faults[key]==9 for key in first_valid) or 11 in modes
   should_send=set();reserved=set()
   for key,volume in list(expected.items()):
    mode=faults[key];first=key[1]==targets[key[0]]
    if first and (mode in (8,10) or blocked_first and key in first_valid):continue
    should_send.add(key)
    if mode in (0,1,5):expected.pop(key)
    elif mode==6:expected[key]-=volume//2
    if mode in (4,5,6,7):reserved.add((brokers[key[0]].account,key[1]))
   if 11 in modes:
    write=dispatcher._write_intent
    def block(identity,*args):
     if identity.startswith('c-') and identity.endswith('-1'):raise OSError('Combined intent failure')
     return write(identity,*args)
    dispatcher._write_intent=block
   before={name:len(b.calls) for name,b in brokers.items()}
   payload=dict(batch_id=f'combined_close_{i:03d}',legs=legs)
   await queue.enqueue('close_all',payload);await asyncio.gather(*list(queue.tasks.values()))
   actual={(name,ticket):p['volume'] for name,b in brokers.items() for ticket,p in b.positions.items()}
   self.assertEqual(actual,expected)
   sends={(name,leg.position_id) for name,b in brokers.items() for leg,_ in b.calls[before[name]:]}
   self.assertEqual(sends,should_send)
   self.assertEqual({(p['account'],p['ticket']) for p in queue.snapshot()['positions']},reserved)
   for name,b in brokers.items():
    for leg,_ in b.calls[before[name]:]:self.assertEqual(leg.account,b.account);self.assertEqual(leg.side,'sell' if name=='mt5-1' else 'buy')
   count=sum(len(b.calls) for b in brokers.values());await queue.enqueue('close_all',payload)
   self.assertEqual(sum(len(b.calls) for b in brokers.values()),count)
 return run
for i,modes in enumerate(CASES):setattr(AuditCombinedFaults,f'test_seed{SEED}_case{i:03d}_faults{modes[0]}_{modes[1]}',scenario(i,modes))
if __name__=='__main__':unittest.main()
