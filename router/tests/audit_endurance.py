"""Continuous fake-broker durability/endurance workload, never live orders."""
import asyncio,gc,json,statistics,tempfile,time,sys
from pathlib import Path
from router.tests.run_full_suite import NoLiveSDK
sys.meta_path.insert(0,NoLiveSDK())
from router.tests.test_audit_matrix import LedgerBroker
from router.dual_trade import DualTradeDispatcher
from router.execution_queue import ExecutionQueue
from router.position_sources import PositionSources
from router.resource_usage import read_memory
ROOT=Path(__file__).resolve().parents[2]

async def run(cycles=1000):
    samples=[];timings=[];seen=set();started=time.perf_counter();gc.collect()
    with tempfile.TemporaryDirectory(prefix='audit-endurance-') as tmp:
        brokers={'mt5-1':LedgerBroker('100',1),'mt5-2':LedgerBroker('200',2)}
        dispatcher=DualTradeDispatcher(Path(tmp)/'journal.db',brokers);sources=PositionSources(dispatcher);queue=ExecutionQueue(dispatcher)
        samples.append(dict(cycle=0,**read_memory()))
        for n in range(cycles):
            tick=time.perf_counter_ns();lots=str((n%50+1)*2/100)
            opening=dict(request_id=f'endurance_open_{n:05d}',legs=[dict(connection='mt5-1',account='100',symbol='GOLD',side='buy',lots=lots),dict(connection='mt5-2',account='200',symbol='GOLD',side='sell',lots=lots)])
            await queue.enqueue('pair',opening);await asyncio.gather(*list(queue.tasks.values()))
            assert queue.get(opening['request_id'])['status']=='filled'
            close=dict(batch_id=f'endurance_close_{n:05d}',legs=[dict(connection=name,account=b.account,symbol='GOLD',side='sell' if p['side']=='buy' else 'buy',lots=str(__import__('decimal').Decimal(p['volume'])/100000000),position_id=ticket) for name,b in brokers.items() for ticket,p in b.positions.items()])
            await queue.enqueue('close_all',close);await asyncio.gather(*list(queue.tasks.values()))
            assert queue.get(close['batch_id'])['status']=='closed'
            assert not any(b.positions for b in brokers.values())
            for b in brokers.values():
                for _,identity in b.calls:assert identity not in seen;seen.add(identity)
                b.calls.clear();b.history.clear();b.seed+=10
            assert not queue.tasks and not queue.admissions
            timings.append((time.perf_counter_ns()-tick)/1e6)
            if (n+1)%100==0:
                snapshot=queue.snapshot();assert not snapshot['positions'];assert len(snapshot['items'])<=100
                queue=ExecutionQueue(dispatcher)
                await queue.enqueue('pair',opening)
                assert not any(b.calls for b in brokers.values())
                gc.collect();samples.append(dict(cycle=n+1,**read_memory()))
                print('Endurance checkpoint',n+1,flush=True)
        with dispatcher._db() as db:
            counts=dict(requests=db.execute('SELECT COUNT(*) FROM execution_requests').fetchone()[0],source_records=db.execute('SELECT COUNT(*) FROM position_sources').fetchone()[0])
    result=dict(cycles=cycles,orders_simulated=len(seen),duplicate_executions=0,unintended_targets=0,remaining_positions=0,remaining_reservations=0,remaining_tasks=0,seconds=round(time.perf_counter()-started,3),cycle_latency_ms=dict(median=round(statistics.median(timings),3),p95=round(sorted(timings)[int(.95*len(timings))-1],3),p99=round(sorted(timings)[int(.99*len(timings))-1],3)),samples=samples,database=counts,live_orders_sent=0,note='Continuous fake-broker workload on one WAL/FULL journal, not a multi-day production soak or broker latency measurement')
    path=ROOT/'data/test-reports/audit-endurance.json';path.write_text(json.dumps(result,indent=2));print(json.dumps({k:v for k,v in result.items() if k!='samples'},indent=2))

if __name__=='__main__':asyncio.run(run())
