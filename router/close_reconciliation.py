"""Bounded read-only close reconciliation. Never creates, cancels or retries an order."""
import asyncio
import json
import time
from decimal import Decimal
from router.dual_trade import OrderAck,TradeLeg

class CloseReconciler:
    def __init__(self,queue,inspector,enabled=lambda:True,server=lambda:None,recover_residual=None):
        self.queue_source=queue;self.inspector=inspector;self.enabled=enabled;self.server=server
        self.active={};self.stopping=False
        self.recover_residual=recover_residual
        self.wake=asyncio.Event()
    def queue(self):return self.queue_source() if callable(self.queue_source) else self.queue_source
    def _pending(self):
        queue=self.queue()
        with queue.dispatcher._db() as db:
            rows=db.execute("SELECT data FROM execution_requests WHERE NOT EXISTS (SELECT 1 FROM manual_batch_members m JOIN execution_requests parent ON parent.id=m.batch_id WHERE m.pair_id=execution_requests.id) AND json_extract(data,'$.operation')='close' AND (json_extract(data,'$.status') IN ('uncertain','partially_closed') OR (json_extract(data,'$.status') IN ('failed','closed') AND rowid IN (SELECT rowid FROM execution_requests ORDER BY rowid DESC LIMIT 100))) AND COALESCE(json_extract(data,'$.exposure_resolved'),0)=0 AND COALESCE(json_extract(data,'$.close_observation.status'),'')!='attention' AND COALESCE(json_extract(data,'$.close_observation.next_check_at'),0)<=? ORDER BY COALESCE(json_extract(data,'$.close_observation.checked_at'),0),rowid LIMIT 100",(time.time(),)).fetchall()
        return [json.loads(row[0]) for row in rows]
    async def poll(self):
        if self.stopping or not self.enabled():return
        for job in await asyncio.to_thread(self._pending):
            if len(self.active)>=2:break
            state=job.get('close_observation') or {}
            if job['id'] in self.active or state.get('status')=='attention' or state.get('next_check_at',0)>time.time():continue
            task=asyncio.create_task(self.observe(job));self.active[job['id']]=task
            def done(task,identity=job['id']):
                self.active.pop(identity,None)
                self.wake.set()
                if not task.cancelled() and task.exception():
                    import logging
                    logging.getLogger('router.close-reconciliation').error('Close observation failed id=%s exception=%s',identity,type(task.exception()).__name__)
            task.add_done_callback(done)
    async def run(self):
        loop=asyncio.get_running_loop();queue=self.queue()
        def notify():
            if not loop.is_closed():loop.call_soon_threadsafe(self.wake.set)
        queue.add_listener(notify)
        try:
            while not self.stopping:
                self.wake.clear()
                try:await self.poll()
                except asyncio.CancelledError:raise
                except Exception:
                    import logging
                    logging.getLogger('router.close-reconciliation').exception('Close reconciliation poll failed')
                try:await asyncio.wait_for(self.wake.wait(),timeout=1)
                except asyncio.TimeoutError:pass
        finally:queue.remove_listener(notify)
    async def stop(self):
        self.stopping=True;self.wake.set()
        if self.active:await asyncio.gather(*list(self.active.values()),return_exceptions=True)
    def _save(self,identity,state):
        queue=self.queue()
        with queue.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            raw=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            if not raw:return
            job=json.loads(raw[0])
            if job.get('exposure_resolved'):state={**state,'status':'resolved','message':'No remaining exposure'}
            job['close_observation']=state
            db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),identity))
        queue._notify()
    async def observe(self,job):
        identity=job['id'];previous=job.get('close_observation') or {};attempts=previous.get('attempts',0)+1
        state=dict(attempts=attempts,checked_at=time.time(),next_check_at=time.time()+2,status='checking')
        try:
            queue=self.queue();current=await asyncio.to_thread(queue.get,identity)
            if not current or current.get('exposure_resolved'):return
            if current['status'] in ('pending','opening','closing') or identity in queue.tasks:return
            job=current;result=job.get('result') or {}
            rows=[result] if job['kind']=='pair' else [row for row in result.get('results',[]) if row]
            if any(row.get('context',{}).get('server') not in (None,self.server()) for row in rows):
                raise ValueError('Original broker differs; reconnect before close reconciliation')
            for row in rows:
                legs=row.get('settings',{}).get('legs',[]);acks=row.get('legs',[])
                if len(legs)!=len(acks):raise ValueError('Close execution identities are incomplete')
                reports=[];changed=False
                for leg,ack in zip(legs,acks):
                    report=OrderAck.model_validate(ack)
                    if ack['status'] in ('unknown','accepted','partial') or ack['status']=='filled' and ack.get('close_verified') is not True:
                        report=await self.inspector.reconcile(TradeLeg.model_validate(leg),ack['client_order_id'],row['created_at'])
                        if report.status=='partial' and not row.get('reconciled_at'):changed=True
                        if report.status=='unknown' and report.execution_status!='filled':
                            raise ValueError('Awaiting authoritative terminal close result; no retry permitted')
                        fields=('status','filled_lots','order_id','deal_id','close_verified','remaining_lots')
                        changed|=any(getattr(report,key,None)!=ack.get(key) for key in fields)
                    reports.append(report)
                if changed:
                    await asyncio.to_thread(queue.dispatcher.reconcile_result,row['request_id'],reports)
            latest=await asyncio.to_thread(queue.dispatcher.result if job['kind']=='pair' else queue.dispatcher.batch_result,identity)
            if latest:
                await asyncio.to_thread(queue._complete,job,latest)
                rows=[latest] if job['kind']=='pair' else [row for row in latest.get('results',[]) if row]
            if any(ack['status'] in ('unknown','accepted') for row in rows for ack in row.get('legs',[])):
                raise ValueError('Close outcome uncertain; positions stay reserved')
            targets={}
            for leg in job['payload'].get('legs',[]):
                if not leg.get('position_id'):raise ValueError('Close ticket is missing')
                targets[(str(leg['account']),str(leg['position_id']))]=leg
            if not targets:raise ValueError('No attributable close tickets')
            positions=await self.inspector.open_tickets([ticket for _,ticket in targets])
            seen=set()
            for position in positions:
                key=(str(position['account']),str(position['ticket']))
                source=targets.get(key)
                if key in seen or not source or position['symbol']!=source['symbol'] or Decimal(position['lots'])<=0:
                    raise ValueError('Remaining-position identity is ambiguous')
                seen.add(key)
            await asyncio.to_thread(queue.record_exposure_check,identity,positions,latest or result)
            if positions and self.recover_residual:
                current=await asyncio.to_thread(queue.get,identity)
                await self.recover_residual(current,positions)
            state.update(status='remaining' if positions else 'resolved',remaining=positions,
                         message='Verified remaining exposure; close only its current volume' if positions else 'No remaining exposure')
        except Exception as error:
            state.update(status='attention' if attempts>=30 else 'checking',message=str(error)[:400])
        if attempts>=30 and state['status']!='resolved':state['status']='attention'
        await asyncio.to_thread(self._save,identity,state)
