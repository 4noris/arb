"""Durable compensation for newly admitted, explicitly protected opening pairs.

Never replay a possibly-sent cancellation. Close requests go through the existing
durable queue and position reservations. Original outcomes remain immutable.
"""
import asyncio
import hashlib
import json
import time
import logging
from router.dual_trade import TradeLeg,OrderAck


class PairRecovery:
    def __init__(self,queue,transports,allowed,connection_key,inspector=None,on_task=None):
        self.queue=queue;self.transports=transports;self.allowed=allowed;self.connection_key=connection_key
        self.inspector=inspector
        self.on_task=on_task
        self.active={};self.stopping=False
        self.begin_lock=asyncio.Lock()
        with queue.dispatcher._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS pair_recovery(id TEXT PRIMARY KEY,data TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS recovery_cancels(id TEXT PRIMARY KEY,data TEXT NOT NULL)')

    def enabled(self):return not self.stopping and self.allowed()

    def _save(self,state):
        state={**state,'updated_at':time.time()}
        with self.queue.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT data FROM execution_requests WHERE id=?',(state['id'],)).fetchone()
            if row and json.loads(row[0]).get('exposure_resolved'):
                state.update(status='recovered',message='Authoritative exposure check confirmed no remaining exposure',remaining=[])
            db.execute('INSERT OR REPLACE INTO pair_recovery VALUES (?,?)',(state['id'],json.dumps(state)))
        self.queue.update_recovery(state['id'],state)

    def _load(self,identity):
        with self.queue.dispatcher._db() as db:row=db.execute('SELECT data FROM pair_recovery WHERE id=?',(identity,)).fetchone()
        return json.loads(row[0]) if row else None

    async def start(self,job,result):
        if not job.get('auto_recover') or job['operation']!='open' or job['kind']!='pair':return
        statuses=[leg['status'] for leg in result.get('legs',[])]
        if len(statuses)!=2 or all(s=='filled' for s in statuses) or all(s=='placed' for s in statuses) or all(s=='rejected' for s in statuses):return
        async with self.begin_lock:
            state=await asyncio.to_thread(self._load,job['id'])
            if state is None:
                state=dict(id=job['id'],status='queued',created_at=time.time(),connection_key=self.connection_key(),result=result,attempts=0)
                await asyncio.to_thread(self._save,state)
        self._schedule(state)

    def _schedule(self,state):
        if self.stopping or state.get('next_check_at',0)>time.time() or len(self.active)>=2 or state['id'] in self.active or state['status'] in ('recovered','balanced','attention'):return
        task=asyncio.create_task(self._step(state));self.active[state['id']]=task
        if self.on_task:self.on_task(task)
        def done(task):
            self.active.pop(state['id'],None)
            if not task.cancelled():
                error=task.exception()
                if error:logging.getLogger('router.recovery').error('Recovery worker failed id=%s exception=%s',state['id'],type(error).__name__)
                if not error and state.pop('follow_up',False):self._schedule(state)
        task.add_done_callback(done)

    async def run(self):
        while not self.stopping:
            try:await self._poll()
            except asyncio.CancelledError:raise
            except Exception as error:logging.getLogger('router.recovery').error('Recovery poll failed exception=%s',type(error).__name__)
            await asyncio.sleep(1)

    def _pending(self):
        with self.queue.dispatcher._db() as db:
            states=[json.loads(raw) for raw, in db.execute("SELECT data FROM pair_recovery WHERE json_extract(data,'$.status') NOT IN ('recovered','balanced','attention') ORDER BY json_extract(data,'$.updated_at') LIMIT 100")]
            missed=[json.loads(raw) for raw, in db.execute("SELECT e.data FROM execution_requests e LEFT JOIN pair_recovery r ON e.id=r.id WHERE r.id IS NULL AND json_extract(e.data,'$.auto_recover')=1 AND json_extract(e.data,'$.operation')='open' AND json_extract(e.data,'$.status')='uncertain' LIMIT 20")]
        return states,missed

    async def _poll(self):
        states,missed=await asyncio.to_thread(self._pending)
        for job in missed:
            if job.get('result'):await self.start(job,job['result'])
        for state in states:self._schedule(state)
        if not states and not missed and not self.active and self.inspector and getattr(self.inspector,'api',None) is not None:
            await self.inspector.disconnect_idle()

    async def stop(self):
        self.stopping=True
        if self.active:await asyncio.gather(*list(self.active.values()),return_exceptions=True)

    async def _state(self,state,status,message=None,**extra):
        state.update(status=status,message=message,**extra)
        await asyncio.to_thread(self._save,state)

    async def _step(self,state):
        try:
            state.pop('follow_up',None)
            job=await asyncio.to_thread(self.queue.get,state['id'])
            if job and job.get('exposure_resolved'):
                await self._state(state,'recovered','Authoritative exposure check confirmed no remaining exposure',remaining=[])
                return
            if not self.enabled():
                await self._state(state,'paused','Recovery paused by trading controls');return
            if state['connection_key']!=self.connection_key():
                await self._state(state,'attention','MT5 connection changed; recovery needs operator review');return
            state['attempts']+=1
            state['next_check_at']=0
            if state['attempts']>30:
                await self._state(state,'attention','Reconciliation limit reached; broker exposure needs operator review');return
            result=state['result'];legs=[TradeLeg.model_validate(row) for row in result['settings']['legs']]
            inspections=await asyncio.gather(*((self.inspector or self.transports[leg.connection]).inspect_entry(leg,ack,result['created_at'])
                                               for leg,ack in zip(legs,result['legs'])))
            if any(not row['known'] for row in inspections):
                await self._state(state,'reconciling','Waiting for authoritative order/deal results');return
            reports=[row.get('report') for row in inspections]
            if all(report and report.get('status')!='unknown' for report in reports) and any(report['status']!=ack['status'] for report,ack in zip(reports,result['legs'])):
                updated=await asyncio.to_thread(self.queue.dispatcher.reconcile_result,state['id'],[OrderAck.model_validate(report) for report in reports])
                current=await asyncio.to_thread(self.queue.get,state['id'])
                await asyncio.to_thread(self.queue._complete,current,updated)
                state['result']=result=updated
            failed=any(row.get('outcome',ack['status'])=='rejected' or row.get('outcome',ack['status'])=='partial' and row['terminal'] for row,ack in zip(inspections,result['legs']))
            if not failed:
                if all(row['terminal'] for row in inspections):
                    await self._state(state,'balanced','Both outcomes reconciled; no compensation required');return
                state['attempts']=0
                await self._state(state,'waiting','Both legs must settle before any compensation is allowed',next_check_at=time.time()+5);return
            for index,(leg,inspection) in enumerate(zip(legs,inspections)):
                if inspection.get('pending'):
                    # A unique durable intent is committed before invoking the SDK.
                    identity='cancel-'+hashlib.sha256((state['id']+':'+str(index)).encode()).hexdigest()[:32]
                    with self.queue.dispatcher._db() as db:
                        old=db.execute('SELECT data FROM recovery_cancels WHERE id=?',(identity,)).fetchone()
                        if not old:
                            db.execute('INSERT INTO recovery_cancels VALUES (?,?)',(identity,json.dumps(dict(status='intent',order=inspection['pending']))))
                    if old:
                        previous=json.loads(old[0])
                        if previous.get('status')=='rejected':
                            await self._state(state,'attention','Broker rejected cancellation and the order remains pending',last_cancel=previous);return
                        await self._state(state,'reconciling','Cancellation may already have been sent; checking without retrying');return
                    await self._state(state,'cancelling','Cancelling the unmatched pending order')
                    if not self.enabled():
                        await self._state(state,'attention','Trading controls changed before cancellation');return
                    outcome=await self.transports[leg.connection].cancel_pending(leg,inspection['pending'],self.enabled)
                    with self.queue.dispatcher._db() as db:
                        db.execute('UPDATE recovery_cancels SET data=? WHERE id=?',(json.dumps(outcome),identity))
                    # Always inspect again: cancellation can race with a fill.
                    await self._state(state,'reconciling','Checking cancellation/fill race',last_cancel=outcome,follow_up=True);return
            if any(not row['terminal'] for row in inspections):
                await self._state(state,'reconciling','Original order is not terminal');return
            positions=[(leg,p) for leg,row in zip(legs,inspections) for p in row['positions']]
            if not positions:
                await self._state(state,'recovered','No unmatched pending order or open position remains',remaining=[]);return
            identity='rc-'+hashlib.sha256(state['id'].encode()).hexdigest()[:32]
            snapshot=await asyncio.to_thread(self.queue.snapshot)
            reserved={(row['account'],row['ticket']) for row in snapshot['positions'] if row['request_id']!=identity}
            if any((p['account'],p['ticket']) in reserved for _,p in positions):
                await self._state(state,'waiting','An existing close owns the affected position; checking its result',next_check_at=time.time()+1);return
            existing=await asyncio.to_thread(self.queue.get,identity)
            if existing:
                if existing['status'] in ('pending','opening','closing'):
                    await self._state(state,'closing','Unmatched position close is in progress');return
                await self._state(state,'attention','Recovery close did not remove all exposure; no automatic resend',remaining=[p for _,p in positions]);return
            orders=[dict(connection=leg.connection,account=leg.account,symbol=leg.symbol,
                         side='sell' if p['side']=='buy' else 'buy',lots=p['lots'],position_id=p['ticket'],deviation_points=leg.deviation_points)
                    for leg,p in positions]
            await self._state(state,'closing','Closing verified unmatched exposure',close_request_id=identity,remaining=[p for _,p in positions])
            if not self.enabled():
                await self._state(state,'paused','Recovery paused before closing');return
            # Close all's normal overlap behavior skips positions already reserved
            # by a user close. The next read determines actual remaining exposure.
            await self.queue.enqueue('close_all',dict(batch_id=identity,legs=orders))
            child=self.queue.tasks.get(identity)
            if child:await asyncio.shield(child)
            await self._state(state,'closing','Verifying the recovery close result',follow_up=True)
        except Exception as error:
            await self._state(state,'attention',str(error)[:400])
