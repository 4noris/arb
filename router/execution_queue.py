"""Durable asynchronous request admission with ticket-scoped reservations."""
import asyncio
import hashlib
import json
import time
import threading
import uuid
from router.dual_trade import TradePair,TradeBatch,CloseBatch,RecoveryEntry

ACTIVE={'pending','opening','closing'}
class PositionBusy(ValueError):pass

class ExecutionQueue:
    def __init__(self,dispatcher,wake=lambda:None):
        self.dispatcher=dispatcher;self.wake=wake;self.tasks={};self.admissions=set();self.listeners=set();self.listener_lock=threading.Lock();self.version=0;self.instance=uuid.uuid4().hex
        self.recovery=None
        with dispatcher._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS execution_requests (id TEXT PRIMARY KEY,digest TEXT NOT NULL,data TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS execution_positions (account TEXT,ticket TEXT,request_id TEXT,PRIMARY KEY(account,ticket))')
        self._restore()
        self._import_legacy()

    def add_listener(self,listener):
        with self.listener_lock:self.listeners.add(listener)
    def remove_listener(self,listener):
        with self.listener_lock:self.listeners.discard(listener)
    def _notify(self):
        with self.listener_lock:
            self.version+=1;listeners=list(self.listeners)
        for listener in listeners:
            try:listener()
            except RuntimeError:pass

    def _restore(self):
        with self.dispatcher._db() as db:
            rows=db.execute("SELECT id,data FROM execution_requests WHERE json_extract(data,'$.status') IN ('pending','opening','closing')").fetchall()
            for identity,raw in rows:
                job=json.loads(raw)
                if job['status'] not in ACTIVE:continue
                result=self.dispatcher.batch_result(identity) if job['kind'] not in ('pair','recovery_entry') else self.dispatcher.result(identity)
                if result:self._apply(db,job,result)
                else:
                    job.update(status='failed',error='Service restarted before any durable trade intent; request was not sent.')
                    db.execute('DELETE FROM execution_positions WHERE request_id=?',(identity,))
                    db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),identity))

    def _import_legacy(self):
        with self.dispatcher._db() as db:
            for identity,raw in db.execute('SELECT p.id,p.result FROM manual_pairs p WHERE p.unresolved=1 AND NOT EXISTS (SELECT 1 FROM manual_batch_members m JOIN execution_requests parent ON parent.id=m.batch_id WHERE m.pair_id=p.id)').fetchall():
                if db.execute('SELECT 1 FROM execution_requests WHERE id=?',(identity,)).fetchone():continue
                result=json.loads(raw);legs=result.get('settings',{}).get('legs',[])
                positions=[{'account':leg['account'],'ticket':leg['position_id']} for leg in legs if leg.get('position_id')]
                if not positions:continue
                job={'id':identity,'kind':'pair','operation':'close','status':'uncertain','created_at':result.get('created_at',time.time()),
                     'positions':positions,'payload':result['settings'],'result':result,'error':'Recovered unresolved close. Reconcile with MT5 before retrying.'}
                db.execute('INSERT INTO execution_requests VALUES (?,?,?)',(identity,'legacy-unresolved',json.dumps(job)))
                for row in positions:db.execute('INSERT OR IGNORE INTO execution_positions VALUES (?,?,?)',(row['account'],row['ticket'],identity))
                self._apply(db,job,result)

    def _known(self,kind,model):
        payload=model.model_dump(mode='json');identity=payload.get('request_id') or payload['batch_id']
        digest=hashlib.sha256(json.dumps({'kind':kind,'payload':payload},sort_keys=True).encode()).hexdigest()
        with self.dispatcher._db() as db:
            row=db.execute('SELECT digest,data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            if row:
                if row[0]!=digest:raise ValueError('Request ID belongs to different settings')
                return json.loads(row[1])

    async def enqueue(self,kind,payload):
        task=asyncio.create_task(self._enqueue(kind,payload));self.admissions.add(task)
        def complete(done):
            self.admissions.discard(done)
            if not done.cancelled():done.exception()
        task.add_done_callback(complete)
        return await asyncio.shield(task)

    async def _enqueue(self,kind,payload):
        model={'pair':TradePair,'batch':TradeBatch,'close_all':CloseBatch,'recovery_entry':RecoveryEntry}[kind].model_validate(payload)
        known=await asyncio.to_thread(self._known,kind,model)
        if known:return known
        if self.dispatcher.admit and kind!='recovery_entry':
            if kind=='close_all':
                from router.dual_trade import SingleClose
                for leg in model.legs:await asyncio.to_thread(self.dispatcher.admit,SingleClose(request_id=model.batch_id,legs=(leg,)))
            else:await asyncio.to_thread(self.dispatcher.admit,TradePair(request_id=getattr(model,'request_id',None) or model.batch_id,legs=model.legs))
        job,created=await asyncio.to_thread(self._admit,kind,model)
        if created:
            task=asyncio.create_task(self._run(job));self.tasks[job['id']]=task
            def finished(done,identity=job['id']):
                self.tasks.pop(identity,None)
                self._notify()
                if not done.cancelled():
                    error=done.exception()
                    if error:
                        import logging
                        logging.getLogger('router.execution').error('Execution finalization needs recovery id=%s exception=%s',identity,type(error).__name__)
            task.add_done_callback(finished)
        self._notify()
        return job

    def _admit(self,kind,model):
        payload=model.model_dump(mode='json');identity=payload.get('request_id') or payload['batch_id']
        digest=hashlib.sha256(json.dumps({'kind':kind,'payload':payload},sort_keys=True).encode()).hexdigest()
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            old=db.execute('SELECT digest,data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            if old:
                if old[0]!=digest:raise ValueError('Request ID belongs to different settings')
                return json.loads(old[1]),False
            closing=all(leg.position_id for leg in model.legs)
            reserved=[];skipped=[];accepted=[]
            for leg in model.legs:
                if leg.position_id and db.execute('SELECT request_id FROM execution_positions WHERE account=? AND ticket=?',(leg.account,leg.position_id)).fetchone():
                    if kind=='close_all':skipped.append({'account':leg.account,'ticket':leg.position_id});continue
                    raise PositionBusy('A selected position already has an active or uncertain close request')
                accepted.append(leg.model_dump(mode='json'))
                if leg.position_id:
                    db.execute('INSERT INTO execution_positions VALUES (?,?,?)',(leg.account,leg.position_id,identity))
                    reserved.append({'account':leg.account,'ticket':leg.position_id})
            if not accepted:raise PositionBusy('All requested positions are already closing or require reconciliation')
            if kind=='close_all':payload['legs']=accepted
            job={'id':identity,'kind':kind,'payload':payload,'positions':reserved,'skipped':skipped,'status':'pending',
                 'operation':'close' if closing else 'open','created_at':time.time(),'instance':self.instance,'result':None,
                 'auto_recover':bool(self.recovery and self.recovery.enabled())}
            if job['auto_recover']:
                from router.recovery_policy import RecoveryPolicy
                job['recovery_policy']=RecoveryPolicy.model_validate(self.recovery.policy()).model_dump(mode='json')
                job['recovery_connection_key']=self.recovery.connection_key()
            db.execute('INSERT INTO execution_requests VALUES (?,?,?)',(identity,digest,json.dumps(job)))
            return job,True

    async def _run(self,job):
        job={**job,'status':'closing' if job['operation']=='close' else 'opening'}
        await asyncio.to_thread(self._save,job)
        try:
            model={'pair':TradePair,'batch':TradeBatch,'close_all':CloseBatch,'recovery_entry':RecoveryEntry}[job['kind']].model_validate(job['payload'])
            result=await (self.dispatcher.execute_recovery_entry(model) if job['kind']=='recovery_entry' else self.dispatcher.execute(model) if job['kind'] in ('pair','recovery_entry') else self.dispatcher.execute_batch(model) if job['kind']=='batch' else self.dispatcher.execute_close_batch(model))
            await asyncio.to_thread(self._complete,job,result)
            if self.recovery:await self.recovery.start(job,result)
        except asyncio.CancelledError:
            # Durable reservations remain for restart reconciliation.
            raise
        except Exception as error:
            result=await asyncio.to_thread(self.dispatcher.result if job['kind'] in ('pair','recovery_entry') else self.dispatcher.batch_result,job['id'])
            if result:await asyncio.to_thread(self._complete,job,result)
            else:
                job.update(status='failed',error=str(error)[:500]);await asyncio.to_thread(self._fail,job)
        finally:self.wake()

    def _save(self,job):
        with self.dispatcher._db() as db:db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),job['id']))
        self._notify()

    def update_recovery(self,identity,state):
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            self._update_recovery(db,identity,state)
        self._notify()

    def _update_recovery(self,db,identity,state):
        row=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
        if not row:return
        job=json.loads(row[0])
        if job.get('exposure_resolved'):
            state={**state,'status':'recovered','message':'Authoritative exposure check confirmed no remaining exposure','remaining':[]}
        job['recovery']={key:value for key,value in state.items() if key not in ('result','connection_key')}
        if state['status']=='recovered':job.update(exposure_resolved=True,remaining_exposure=[],exposure_checked_at=time.time())
        if state['status'] in ('recovered','balanced'):
            db.execute('DELETE FROM execution_positions WHERE request_id=?',(identity,))
        db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),identity))

    def reserve_hedge_sources(self,identity,positions):
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            raw=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            job=json.loads(raw[0]) if raw else None
            if not job or job.get('exposure_resolved'):raise ValueError('Recovery parent is already resolved')
            for position in positions:
                key=(position['account'],position['ticket'])
                owner=db.execute('SELECT request_id FROM execution_positions WHERE account=? AND ticket=?',key).fetchone()
                if owner and owner[0]!=identity:raise PositionBusy('A close already owns a hedge source position')
                db.execute('INSERT OR IGNORE INTO execution_positions VALUES(?,?,?)',(*key,identity))
            job['positions']=[dict(account=p['account'],ticket=p['ticket']) for p in positions]
            db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),identity))
        self._notify()

    def release_hedge_sources(self,identity):
        with self.dispatcher._db() as db:db.execute('DELETE FROM execution_positions WHERE request_id=?',(identity,))
        self._notify()
    def _fail(self,job):
        with self.dispatcher._db() as db:
            db.execute('DELETE FROM execution_positions WHERE request_id=?',(job['id'],))
            db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),job['id']))
        self._notify()
    @staticmethod
    def execution_facts(result):
        result=result or {}
        rows=[result] if 'request_id' in result else [row for row in result.get('results',[]) if row]
        return [[{key:ack.get(key) for key in ('client_order_id','status','order_id','deal_id','filled_lots','close_verified')} for ack in row.get('legs',[])] for row in rows]

    def _complete(self,job,result):
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT data FROM execution_requests WHERE id=?',(job['id'],)).fetchone()
            current=json.loads(row[0]) if row else job
            if self.execution_facts(current.get('result'))!=self.execution_facts(result):
                current.pop('exposure_resolved',None);current.pop('exposure_checked_at',None);current.pop('remaining_exposure',None)
                if current.get('close_observation'):
                    current['close_observation']={**current['close_observation'],'status':'checking','next_check_at':0,'attempts':0}
            self._apply(db,current,result)
        self._notify()
    def _apply(self,db,job,result):
        job.pop('error',None)
        rows=[result] if job['kind'] in ('pair','recovery_entry') else [row for row in result.get('results',[]) if row]
        statuses=[leg['status'] for row in rows for leg in row.get('legs',[])]
        # Only ambiguous/partial ticket outcomes retain a reservation. Unsent
        # rounds and definite rejections can be retried with a new request ID.
        uncertain=set()
        for row in rows:
            for leg,ack in zip(row.get('settings',{}).get('legs',[]),row.get('legs',[])):
                if leg.get('position_id') and (ack['status'] in ('unknown','accepted') or ack['status']=='partial' and not row.get('reconciled_at')):
                    uncertain.add((leg['account'],leg['position_id']))
        for position in job['positions']:
            if (position['account'],position['ticket']) not in uncertain:
                db.execute('DELETE FROM execution_positions WHERE account=? AND ticket=? AND request_id=?',(position['account'],position['ticket'],job['id']))
            else:
                db.execute('INSERT OR IGNORE INTO execution_positions VALUES (?,?,?)',(position['account'],position['ticket'],job['id']))
        complete=bool(statuses) and all(status=='filled' for status in statuses) and (job['kind'] in ('pair','recovery_entry') or result.get('status')=='completed')
        if job['kind']=='close_all' and result.get('status')=='completed' and result.get('completed')==result.get('count'):
            complete=all(status=='filled' for status in statuses) and bool(statuses or result.get('already_closed'))
        job.update(result=result,completed_at=time.time(),status=('closed' if job['operation']=='close' else 'filled') if complete else
                   'placed' if job['operation']=='open' and statuses and all(status=='placed' for status in statuses) else
                   'partially_closed' if job['operation']=='close' and any(status in ('filled','partial') for status in statuses) else
                   'uncertain' if any(status in ('unknown','partial','accepted') for status in statuses) else 'failed')
        if job['operation']=='open' and any(status in ('placed','filled','partial') for status in statuses) and job['status'] not in ('placed','filled'):
            details=[]
            for row in rows:
                for leg,ack in zip(row.get('settings',{}).get('legs',[]),row.get('legs',[])):
                    detail=f"Account {leg['account']}: {ack['status']}"
                    if ack.get('order_id'):detail+=f" (ticket {ack['order_id']})"
                    if ack.get('retcode') and ack['status']=='rejected':detail+=f" ({ack['retcode']}: {ack.get('message') or 'Broker rejection'})"
                    details.append(detail)
            job['status']='uncertain';job['error']='Pair incomplete. '+ '; '.join(details)+'. Check pending orders and open positions before retrying.'
        elif job['status']=='uncertain' or uncertain:job['error']='Unmatched or uncertain exposure remains. Reconcile with MT5 before retrying these tickets.'
        elif job['status']=='partially_closed':job['error']=(result.get('reason')+'. ' if result.get('reason') else '')+'Partially closed. Remaining open exposure is retained; close only its current volume.'
        elif job['status']=='failed':job['error']=result.get('reason') or 'Request failed or was rejected. Check individual leg results.'
        db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),job['id']))

    def record_exposure_check(self,identity,remaining,expected_result=None):
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            saved=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            job=json.loads(saved[0]) if saved else None
            if not job or job['status'] in ACTIVE:raise ValueError('A completed request is required')
            if job['operation']=='open' and not remaining:
                recovery=db.execute('SELECT data FROM pair_recovery WHERE id=?',(identity,)).fetchone() if self.recovery else None
                if recovery and json.loads(recovery[0]).get('entries'):
                    raise ValueError('Recovery child orders require combined exposure reconciliation')
            result=job.get('result') or {}
            if expected_result is not None and self.execution_facts(expected_result)!=self.execution_facts(result):
                raise ValueError('Execution changed during exposure check; check again')
            rows=[result] if job['kind'] in ('pair','recovery_entry') else [row for row in result.get('results',[]) if row]
            if any(leg['status'] in ('unknown','accepted') for row in rows for leg in row.get('legs',[])):
                raise ValueError('Reconcile uncertain broker outcomes before checking remaining exposure')
            if job['operation']=='open' and (not rows or any(leg['status'] not in ('filled','rejected') for row in rows for leg in row.get('legs',[]))):
                raise ValueError('Opening outcomes must be filled or rejected before checking exposure')
            job.update(exposure_resolved=not remaining,remaining_exposure=remaining,exposure_checked_at=time.time())
            if not remaining and job.get('recovery'):
                job['recovery']={**job['recovery'],'status':'recovered','message':'Authoritative exposure check confirmed no remaining exposure','remaining':[]}
            if not remaining:
                db.execute('DELETE FROM execution_positions WHERE request_id=?',(identity,))
                db.execute('DELETE FROM execution_positions WHERE request_id IN (SELECT pair_id FROM manual_batch_members WHERE batch_id=?)',(identity,))
            db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(job),identity))
        if not remaining and self.recovery:
            state=self.recovery._load(identity)
            if state:self.recovery._save({**state,'status':'recovered','message':'Authoritative exposure check confirmed no remaining exposure','remaining':[]})
        self._notify();return job

    def recover_missing(self,identity):
        import re
        if not re.fullmatch(r'[A-Za-z0-9_-]{8,80}',identity):raise ValueError('Invalid request ID')
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            old=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
            if old:return json.loads(old[0])
            result=self.dispatcher.result(identity) or self.dispatcher.batch_result(identity)
            if result:
                kind='pair' if 'request_id' in result else 'close_all' if result.get('operation')=='close' else 'batch'
                payload=result.get('settings',{})
                positions=[{'account':leg['account'],'ticket':leg['position_id']} for leg in payload.get('legs',[]) if leg.get('position_id')]
                job={'id':identity,'kind':kind,'operation':result.get('operation','open'),'status':'uncertain','positions':positions,
                     'payload':payload,'created_at':result.get('created_at',time.time()),'result':result}
                db.execute('INSERT INTO execution_requests VALUES (?,?,?)',(identity,'legacy-recovered',json.dumps(job)))
                for row in positions:db.execute('INSERT OR IGNORE INTO execution_positions VALUES (?,?,?)',(row['account'],row['ticket'],identity))
                self._apply(db,job,result)
            else:
                job={'id':identity,'kind':'pair','operation':'close','status':'failed','positions':[],'payload':{'legs':[]},
                     'created_at':time.time(),'error':'No request was recorded. This ID has been cancelled before submission.','result':None}
                db.execute('INSERT INTO execution_requests VALUES (?,?,?)',(identity,'cancelled-before-submission',json.dumps(job)))
        self._notify()
        return job

    def get(self,identity):
        with self.dispatcher._db() as db:
            row=db.execute('SELECT data FROM execution_requests WHERE id=?',(identity,)).fetchone()
        return json.loads(row[0]) if row else None

    def snapshot(self):
        with self.listener_lock:version=self.version
        with self.dispatcher._db() as db:
            rows=db.execute("SELECT data FROM execution_requests WHERE (json_extract(data,'$.status') IN ('pending','opening','closing','uncertain','partially_closed') AND COALESCE(json_extract(data,'$.exposure_resolved'),0)=0) OR rowid IN (SELECT rowid FROM execution_requests ORDER BY rowid DESC LIMIT 100) ORDER BY rowid DESC").fetchall()
            positions=db.execute('SELECT account,ticket,request_id FROM execution_positions').fetchall()
        jobs=[json.loads(raw) for raw, in rows]
        # Persist independent broker reconciliation performed through the existing
        # endpoint without replaying any execution command.
        for job in jobs:
            if job['status'] in ('uncertain','partially_closed') or job['status'] in ('opening','closing') and job['id'] not in self.tasks:
                result=self.dispatcher.result(job['id']) if job['kind'] in ('pair','recovery_entry') else self.dispatcher.batch_result(job['id'])
                if result and result!=job.get('result'):self._complete(job,result)
        with self.dispatcher._db() as db:
            jobs=[json.loads(raw) for raw, in db.execute("SELECT data FROM execution_requests WHERE (json_extract(data,'$.status') IN ('pending','opening','closing','uncertain','partially_closed') AND COALESCE(json_extract(data,'$.exposure_resolved'),0)=0) OR rowid IN (SELECT rowid FROM execution_requests ORDER BY rowid DESC LIMIT 100) ORDER BY rowid DESC")]
            positions=db.execute('SELECT account,ticket,request_id FROM execution_positions').fetchall()
        with self.dispatcher._db() as db:
            canonical_children={row[0] for row in db.execute('SELECT m.pair_id FROM manual_batch_members m JOIN execution_requests parent ON parent.id=m.batch_id JOIN execution_requests child ON child.id=m.pair_id')}
        jobs=[job for job in jobs if job['id'] not in canonical_children]
        for job in jobs:
            if job['status'] in ACTIVE and job['kind'] not in ('pair','recovery_entry'):
                progress=self.dispatcher.batch_result(job['id'])
                if progress:job['result']=progress
        return {'instance':self.instance,'version':version,'items':jobs,'positions':[{'account':a,'ticket':t,'request_id':r} for a,t,r in positions]}
