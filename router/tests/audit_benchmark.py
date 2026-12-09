"""Controlled fake-broker before/after benchmark; never import the live API."""
import asyncio
import importlib.util
import json
import math
import statistics
import sys
import tempfile
import time
from pathlib import Path
from router import dual_trade as after
ROOT=Path(__file__).resolve().parents[2]

class Broker:
 def __init__(self):self.slot=None;self.positions={};self.calls=0
 async def prepare(self,leg):self.slot=leg
 async def validate_prepared(self,leg):assert self.slot==leg
 async def refresh_close(self,leg):return leg
 async def dispatch(self,leg,identity):
  assert self.slot==leg;self.slot=None;self.calls+=1
  async def ack():
   await asyncio.sleep(.003)
   return dict(status='filled',filled_lots=str(leg.lots),order_id=identity,deal_id=identity,sent=True)
  return asyncio.create_task(ack())

def load_before():
 path=ROOT/'data/audit-20261209-baseline/router/dual_trade.py'
 spec=importlib.util.spec_from_file_location('audit_before_dispatch',path);module=importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module);return module

def metrics(values):
 values=sorted(values)
 def percentile(p):return values[max(0,math.ceil(len(values)*p)-1)]
 return dict(samples=len(values),median_ms=round(statistics.median(values),3),p95_ms=round(percentile(.95),3),p99_ms=round(percentile(.99),3),max_ms=round(values[-1],3))

async def run(samples=30):
 before=load_before();timings={'before':[],'after':[]};pair_timings={'before':[],'after':[]}
 with tempfile.TemporaryDirectory(prefix='audit-benchmark-') as tmp:
  for n in range(samples):
   for label,module in ([('before',before),('after',after)] if n%2==0 else [('after',after),('before',before)]):
    adapters={key:Broker() for key in ('mt5-1','mt5-2')};dispatcher=module.DualTradeDispatcher(Path(tmp)/(label+str(n)+'.db'),adapters)
    legs=[dict(connection=name,account=account,symbol='GOLD',side=side,lots='.01',position_id=str(ticket+n*100)) for ticket in range(1,9) for name,account,side in [('mt5-1','100','sell'),('mt5-2','200','buy')]]
    batch=module.CloseBatch(batch_id=f'benchmark_close_{label}_{n:03d}',legs=legs)
    started=time.perf_counter_ns();result=await dispatcher.execute_close_batch(batch);elapsed=(time.perf_counter_ns()-started)/1e6
    assert result['status']=='completed',result
    assert sum(a.calls for a in adapters.values())==16
    timings[label].append(elapsed);pair_timings[label].extend(r['total_ms'] for r in result['results'])
 result=dict(environment='Windows; local fake-broker callbacks delayed 3 ms; no live SDK, server or market orders',samples_per_version=samples,positions_per_batch=16,paired_alternating_runs=True,batch={key:metrics(values) for key,values in timings.items()},pair={key:metrics(values) for key,values in pair_timings.items()},raw_batch_ms=timings,broker_latency_measured=False)
 path=ROOT/'data/test-reports/audit-latency-before-after.json';path.write_text(json.dumps(result,indent=2));print(json.dumps({k:v for k,v in result.items() if k!='raw_batch_ms'},indent=2));print('Report:',path)

if __name__=='__main__':asyncio.run(run())
