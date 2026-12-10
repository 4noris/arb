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
from router.recovery_policy import RecoveryPolicy,missing_lots,retryable
from decimal import Decimal


class PairRecovery:
    def __init__(self,queue,transports,allowed,connection_key,inspector=None,on_task=None,policy=lambda:RecoveryPolicy()):
        self.queue=queue;self.transports=transports;self.allowed=allowed;self.connection_key=connection_key
        self.inspector=inspector
        self.on_task=on_task
        self.policy=policy;self.wake=asyncio.Event()
        self.active={};self.stopping=False
        self.begin_lock=asyncio.Lock()
        queue.dispatcher.recovery_guard=self.validate_entry
        with queue.dispatcher._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS pair_recovery(id TEXT PRIMARY KEY,data TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS recovery_cancels(id TEXT PRIMARY KEY,data TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS pair_recovery_closes(child_id TEXT PRIMARY KEY,parent_id TEXT NOT NULL)')

    def enabled(self):return not self.stopping and self.allowed()

    def _save(self,state):
        state={**state,'updated_at':time.time()}
        with self.queue.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT data FROM execution_requests WHERE id=?',(state['id'],)).fetchone()
            if row and json.loads(row[0]).get('exposure_resolved'):
                state.update(status='recovered',message='Authoritative exposure check confirmed no remaining exposure',remaining=[])
            db.execute('INSERT OR REPLACE INTO pair_recovery VALUES (?,?)',(state['id'],json.dumps(state)))
            self.queue._update_recovery(db,state['id'],state)
        self.queue._notify()

    def _load(self,identity):
        with self.queue.dispatcher._db() as db:row=db.execute('SELECT data FROM pair_recovery WHERE id=?',(identity,)).fetchone()
        return json.loads(row[0]) if row else None

    async def start(self,job,result):
        if job.get('auto_recover') and job['operation']=='open' and job['kind']=='batch':
            for row in result.get('results',[]):
                if row:
                    child=await asyncio.to_thread(self.queue.recover_missing,row['request_id'])
                    child.update(auto_recover=True,recovery_policy=job.get('recovery_policy'),recovery_connection_key=job.get('recovery_connection_key'))
                    await self.start(child,row)
            await asyncio.to_thread(self._save,dict(id=job['id'],status='delegated',message='Opening batch recovery tracked independently per child',created_at=job['created_at']))
            return
        if not job.get('auto_recover') or job['operation']!='open' or job['kind']!='pair':return
        statuses=[leg['status'] for leg in result.get('legs',[])]
        if len(statuses)!=2 or all(s=='filled' for s in statuses) or all(s=='placed' for s in statuses) or all(s=='rejected' for s in statuses):return
        async with self.begin_lock:
            state=await asyncio.to_thread(self._load,job['id'])
            if state is None:
                policy=job.get('recovery_policy') or RecoveryPolicy.model_validate(self.policy()).model_dump(mode='json')
                state=dict(id=job['id'],status='queued',created_at=time.time(),connection_key=job.get('recovery_connection_key') or self.connection_key(),result=result,attempts=0,policy=policy)
                await asyncio.to_thread(self._save,state)
        self._schedule(state)

    def _schedule(self,state):
        workers=RecoveryPolicy.model_validate(self.policy()).workers
        if self.stopping or state.get('next_check_at',0)>time.time() or len(self.active)>=workers or state['id'] in self.active or state['status'] in ('recovered','balanced','attention','delegated'):return
        with self.queue.dispatcher.lock.recovery_priority():task=asyncio.create_task(self._step(state))
        self.active[state['id']]=task
        if self.on_task:self.on_task(task)
        def done(task):
            self.active.pop(state['id'],None)
            self.wake.set()
            if not task.cancelled():
                error=task.exception()
                if error:logging.getLogger('router.recovery').error('Recovery worker failed id=%s exception=%s',state['id'],type(error).__name__)
                if not error and state.pop('follow_up',False):self._schedule(state)
        task.add_done_callback(done)

    async def run(self):
        while not self.stopping:
            self.wake.clear()
            try:await self._poll()
            except asyncio.CancelledError:raise
            except Exception as error:logging.getLogger('router.recovery').error('Recovery poll failed exception=%s',type(error).__name__)
            try:await asyncio.wait_for(self.wake.wait(),timeout=1)
            except asyncio.TimeoutError:pass

    def _pending(self):
        with self.queue.dispatcher._db() as db:
            states=[json.loads(raw) for raw, in db.execute("SELECT data FROM pair_recovery WHERE json_extract(data,'$.status') NOT IN ('recovered','balanced','attention','delegated') AND COALESCE(json_extract(data,'$.next_check_at'),0)<=? ORDER BY json_extract(data,'$.updated_at') LIMIT 100",(time.time(),))]
            missed=[json.loads(raw) for raw, in db.execute("SELECT e.data FROM execution_requests e LEFT JOIN pair_recovery r ON e.id=r.id WHERE r.id IS NULL AND json_extract(e.data,'$.auto_recover')=1 AND json_extract(e.data,'$.operation')='open' AND json_extract(e.data,'$.kind') IN ('pair','batch') AND json_extract(e.data,'$.status')='uncertain' LIMIT 20")]
        return states,missed

    async def _poll(self):
        states,missed=await asyncio.to_thread(self._pending)
        for job in missed:
            if job.get('result'):await self.start(job,job['result'])
        for state in states:self._schedule(state)
        if not states and not missed and not self.active and self.inspector and getattr(self.inspector,'api',None) is not None:
            await self.inspector.disconnect_idle()

    async def stop(self):
        self.stopping=True;self.wake.set()
        if self.active:await asyncio.gather(*list(self.active.values()),return_exceptions=True)

    async def _state(self,state,status,message=None,**extra):
        if extra.get('follow_up'):extra['next_check_at']=0
        if status in ('reconciling','paused','waiting','closing','hedging') and not extra.get('follow_up') and 'next_check_at' not in extra:
            extra['next_check_at']=time.time()+.25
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
            policy=RecoveryPolicy.model_validate(state.get('policy',{'max_attempts':1}))
            if state.get('retry_started_at') and time.time()-state['retry_started_at']>policy.max_age_seconds:
                await self._state(state,'attention','Recovery execution time budget exhausted; remaining exposure retained');return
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
            fields=('status','filled_lots','order_id','deal_id')
            if all(report and report.get('status')!='unknown' for report in reports) and any(any(report.get(field)!=ack.get(field) for field in fields) for report,ack in zip(reports,result['legs'])):
                updated=await asyncio.to_thread(self.queue.dispatcher.reconcile_result,state['id'],[OrderAck.model_validate(report) for report in reports])
                current=await asyncio.to_thread(self.queue.get,state['id'])
                await asyncio.to_thread(self.queue._complete,current,updated)
                state['result']=result=updated
            failed=any(row.get('outcome',ack['status'])=='rejected' or row.get('outcome',ack['status'])=='partial' and row['terminal'] for row,ack in zip(inspections,result['legs']))
            if not failed and not state.get('entries'):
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
            if policy.mode=='complete' and await self._complete_hedge(state,legs,inspections,policy):return
            if state.get('entries'):await asyncio.to_thread(self.queue.release_hedge_sources,state['id'])
            positions=[(leg,p) for leg,row in zip(legs,inspections) for p in row['positions']]
            if not positions:
                await self._state(state,'recovered','No unmatched pending order or open position remains',remaining=[]);return
            identity=state.get('close_request_id','rc-'+hashlib.sha256(state['id'].encode()).hexdigest()[:32])
            snapshot=await asyncio.to_thread(self.queue.snapshot)
            reserved={(row['account'],row['ticket']) for row in snapshot['positions'] if row['request_id']!=identity}
            if any((p['account'],p['ticket']) in reserved for _,p in positions):
                await self._state(state,'waiting','An existing close owns the affected position; checking its result',next_check_at=time.time()+1);return
            existing=await asyncio.to_thread(self.queue.get,identity)
            if existing:
                if existing['status'] in ('pending','opening','closing'):
                    await self._state(state,'closing','Unmatched position close is in progress');return
                if not self.inspector or not hasattr(self.inspector,'reconcile'):
                    await self._state(state,'attention','Recovery close needs authoritative terminal proof before retry',remaining=[p for _,p in positions]);return
                result=existing.get('result') or {};rows=[result] if existing['kind']=='pair' else [row for row in result.get('results',[]) if row]
                if not rows:
                    await self._state(state,'attention','Recovery close has no durable broker result');return
                for row in rows:
                    durable=await asyncio.to_thread(self.queue.dispatcher.result,row['request_id'])
                    if durable is None:
                        if row.get('legs') and all(ack.get('status')=='rejected' and ack.get('sent') is False for ack in row['legs']):
                            continue  # proved preflight refusal, not a broker order
                        await self._state(state,'attention','Close intent is missing; broker outcome requires review');return
                    if not durable.get('created_at'):
                        await self._state(state,'attention','Close intent has no broker history timestamp');return
                    reports=[]
                    for leg,ack in zip(row['settings']['legs'],row['legs']):
                        report=await self.inspector.reconcile(TradeLeg.model_validate(leg),ack['client_order_id'],durable['created_at'])
                        retry_report={**ack,**report.model_dump(exclude_none=True)}
                        if report.status not in ('filled','rejected','partial') or report.status=='rejected' and not retryable(retry_report):
                            await self._state(state,'attention','Recovery close is uncertain or permanently rejected; no replay',remaining=[p for _,p in positions]);return
                        reports.append(report)
                    await asyncio.to_thread(self.queue.dispatcher.reconcile_result,row['request_id'],reports)
                refreshed=await asyncio.to_thread(self.queue.dispatcher.batch_result,identity)
                if refreshed:await asyncio.to_thread(self.queue._complete,existing,refreshed)
                # Fresh attribution is required after terminal proof; no stale volume retry.
                inspections=await asyncio.gather(*(self.inspector.inspect_entry(leg,ack,state['result']['created_at']) for leg,ack in zip(legs,state['result']['legs'])))
                if any(not row['known'] or not row['terminal'] or row.get('pending') for row in inspections):
                    await self._state(state,'reconciling','Refreshing exact residual exposure');return
                await self._append_entry_positions(state,inspections)
                positions=[(leg,p) for leg,row in zip(legs,inspections) for p in row['positions']]
                if not positions:
                    await self._state(state,'recovered','No remaining exposure',remaining=[]);return
                attempt=state.get('close_attempt',1)+1
                if attempt>policy.max_attempts:
                    await self._state(state,'attention','Recovery close attempt limit reached',remaining=[p for _,p in positions]);return
                # Reservation release follows terminal proof only.
                await asyncio.to_thread(self.queue.record_exposure_check,identity,[p for _,p in positions])
                snapshot=await asyncio.to_thread(self.queue.snapshot)
                if any(row['request_id']==identity for row in snapshot['positions']):
                    await self._state(state,'attention','Terminal close still has reserved exposure; reconcile before retry');return
                state['close_attempt']=attempt
                identity='rc-'+hashlib.sha256((state['id']+':'+str(attempt)).encode()).hexdigest()[:32]
            if any(Decimal(p['lots'])>policy.max_recovery_lots for _,p in positions):
                await self._state(state,'attention','Residual volume exceeds recovery lot limit',remaining=[p for _,p in positions]);return
            orders=[dict(connection=leg.connection,account=leg.account,symbol=leg.symbol,
                         side='sell' if p['side']=='buy' else 'buy',lots=p['lots'],position_id=p['ticket'],deviation_points=leg.deviation_points)
                    for leg,p in positions]
            state.setdefault('retry_started_at',time.time());state.setdefault('close_attempt',1)
            await self._state(state,'closing','Closing verified unmatched exposure',close_request_id=identity,remaining=[p for _,p in positions])
            if not self.enabled():
                await self._state(state,'paused','Recovery paused before closing');return
            # Close all's normal overlap behavior skips positions already reserved
            # by a user close. The next read determines actual remaining exposure.
            with self.queue.dispatcher._db() as db:db.execute('INSERT OR IGNORE INTO pair_recovery_closes VALUES(?,?)',(identity,state['id']))
            await self.queue.enqueue('close_all',dict(batch_id=identity,legs=orders))
            child=self.queue.tasks.get(identity)
            if child:await asyncio.shield(child)
            await self._state(state,'closing','Verifying the recovery close result',follow_up=True)
        except Exception as error:
            transient=isinstance(error,(OSError,TimeoutError,ConnectionError)) or 'connection was refused' in str(error)
            if transient:state['attempts']=max(0,state.get('attempts',1)-1)
            await self._state(state,'reconciling' if transient else 'attention',str(error)[:400],next_check_at=time.time()+1)

    async def _complete_hedge(self,state,legs,inspections,policy):
        """Complete original entry targets only with terminal, attributable fills.

        Historical filled volume, not a reduced open-position snapshot, controls
        missing entry size. A user close therefore never causes an entry reopen.
        Every child ID is saved before admission and replayed with identical data.
        """
        if state.get('close_request_id'):
            await self._append_entry_positions(state,inspections)
            return False  # never undo a reduction
        reports=[row.get('report') for row in inspections]
        if not all(reports):return False
        filled=[Decimal(report.get('filled_lots') or '0') for report in reports]
        permanent_rejection=False
        entries=state.setdefault('entries',[])
        for entry in entries:
            child=await asyncio.to_thread(self.queue.get,entry['payload']['request_id'])
            if child is None:
                if not self.enabled():return True
                await self.queue.enqueue('recovery_entry',entry['payload'])
                task=self.queue.tasks.get(entry['payload']['request_id'])
                if task:await asyncio.shield(task)
                await self._state(state,'hedging','Verifying recovery entry',follow_up=True);return True
            if child['status'] in ('pending','opening','closing'):
                await self._state(state,'hedging','Recovery entry in progress');return True
            result=child.get('result')
            if not result:
                durable=await asyncio.to_thread(self.queue.dispatcher.result,child['id'])
                if child['status']=='failed' and child['id'] not in self.queue.tasks and durable is None:
                    # This finalized request never acquired a pre-send intent.
                    # Count its attempt, but never confuse it with a lost reply.
                    continue
                await self._state(state,'attention','Recovery entry admission failed before broker proof; exposure retained');return True
            index=entry['index'];leg=TradeLeg.model_validate(entry['payload']['legs'][0]);ack=result['legs'][0]
            proof=await (self.inspector or self.transports[leg.connection]).inspect_entry(leg,ack,result['created_at'])
            if not proof['known'] or not proof['terminal'] or proof.get('pending'):
                await self._state(state,'reconciling','Recovery entry outcome must be verified before retry',next_check_at=time.time()+.25);return True
            report=proof.get('report')
            if not report or report['status'] not in ('filled','partial','rejected'):
                await self._state(state,'reconciling','Recovery entry fill proof is incomplete');return True
            if any(report.get(field)!=ack.get(field) for field in ('status','filled_lots','order_id','deal_id','fill_price')):
                updated=await asyncio.to_thread(self.queue.dispatcher.reconcile_result,result['request_id'],[OrderAck.model_validate(report)])
                await asyncio.to_thread(self.queue._complete,child,updated)
            filled[index]+=Decimal(report.get('filled_lots') or '0')
            inspections[index]['positions']=inspections[index]['positions']+proof['positions']
            if report['status']=='rejected' and not retryable({**ack,**{k:v for k,v in report.items() if v is not None}}):
                permanent_rejection=True
        missing=[missing_lots(leg.lots,volume) for leg,volume in zip(legs,filled)]
        seen=set()
        for index,(leg,row) in enumerate(zip(legs,inspections)):
            current=Decimal('0')
            for position in row['positions']:
                key=(position['account'],position['ticket'])
                if key in seen or (position['account'],position['symbol'],position['side'])!=(leg.account,leg.symbol,leg.side):
                    raise ValueError('Recovery position ownership is ambiguous')
                seen.add(key);volume=Decimal(position['lots'])
                if not volume.is_finite() or volume<=0:raise ValueError('Invalid remaining recovery volume')
                current+=volume
            if current!=filled[index]:return False  # manual close / changed exposure: flatten, never reopen
        if not any(missing):
            await self._state(state,'balanced','Original hedge targets filled and position ownership verified',remaining=[p for row in inspections for p in row['positions']]);return True
        if permanent_rejection:return False
        # No verified live counterpart means no exposure to hedge.
        if not any(filled):return False
        if time.time()-state['created_at']>policy.max_age_seconds:return False
        orders=[]
        for index,(leg,volume) in enumerate(zip(legs,missing)):
            if not volume:continue
            if leg.order_type!='market' or volume>policy.max_recovery_lots:return False
            if reports[index]['status']=='rejected' and not retryable(reports[index]):return False
            attempt=sum(entry['index']==index for entry in entries)+1
            if attempt>policy.max_attempts:return False
            identity='re-'+hashlib.sha256(f"{state['id']}:{index}:{attempt}".encode()).hexdigest()[:32]
            orders.append(dict(index=index,payload=dict(request_id=identity,parent_id=state['id'],legs=[leg.model_copy(update={'lots':volume}).model_dump(mode='json')])))
        positions=[p for row in inspections for p in row['positions']]
        try:await asyncio.to_thread(self.queue.reserve_hedge_sources,state['id'],positions)
        except ValueError:
            await self._state(state,'waiting','A close owns the hedge source; reconciling before new entry');return True
        entries.extend(orders)
        state.setdefault('retry_started_at',time.time())
        await self._state(state,'hedging','Submitting exact missing hedge exposure',remaining=positions,follow_up=True)
        # Admission uses the same persisted IDs after crash or acknowledgement loss.
        async def submit(entry):
            if not self.enabled():return
            await self.queue.enqueue('recovery_entry',entry['payload'])
            task=self.queue.tasks.get(entry['payload']['request_id'])
            if task:await asyncio.shield(task)
        await asyncio.gather(*(submit(entry) for entry in orders))
        return True

    async def _append_entry_positions(self,state,inspections):
        for entry in state.get('entries',[]):
            child=await asyncio.to_thread(self.queue.get,entry['payload']['request_id'])
            if child and not child.get('result') and child['status']=='failed' and child['id'] not in self.queue.tasks:
                if await asyncio.to_thread(self.queue.dispatcher.result,child['id']) is None:continue
            if not child or not child.get('result'):raise ValueError('Recovery entry intent requires broker review')
            result=child['result'];leg=TradeLeg.model_validate(entry['payload']['legs'][0])
            proof=await (self.inspector or self.transports[leg.connection]).inspect_entry(leg,result['legs'][0],result['created_at'])
            if not proof['known'] or not proof['terminal'] or proof.get('pending'):raise ValueError('Recovery entry exposure is uncertain; no close replay')
            inspections[entry['index']]['positions']+=proof['positions']

    async def validate_entry(self,entry):
        """Fence admission against resolution, stop, ownership and stale children."""
        if not self.enabled():raise ValueError('Hedge recovery paused by execution controls')
        def check():
            with self.queue.dispatcher._db() as db:
                row=db.execute('SELECT data FROM pair_recovery WHERE id=?',(entry.parent_id,)).fetchone()
                parent=db.execute('SELECT data FROM execution_requests WHERE id=?',(entry.parent_id,)).fetchone()
                state=json.loads(row[0]) if row else {};job=json.loads(parent[0]) if parent else {}
                if state.get('connection_key')!=self.connection_key() or job.get('exposure_resolved') or state.get('status') not in ('hedging','reconciling'):
                    raise ValueError('Recovery parent ownership or execution state changed')
                matches=[item for item in state.get('entries',[]) if item['payload']==entry.model_dump(mode='json')]
                if len(matches)!=1:raise ValueError('Recovery entry is not the persisted planned child')
                if not state.get('remaining'):raise ValueError('No hedge source exposure was reserved')
                for position in state['remaining']:
                    owner=db.execute('SELECT request_id FROM execution_positions WHERE account=? AND ticket=?',(position['account'],position['ticket'])).fetchone()
                    if not owner or owner[0]!=entry.parent_id:raise ValueError('Hedge source reservation changed')
        await asyncio.to_thread(check)
