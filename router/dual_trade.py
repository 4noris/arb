"""Transport-independent manual pair dispatch. Adapters must use persistent sessions.

An adapter response is an acknowledgement, never an inferred fill. Unknown outcomes
are retained across restart and require reconciliation before another pair is sent.
"""
import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from contextvars import ContextVar
from contextlib import contextmanager
from contextlib import asynccontextmanager,contextmanager
from decimal import Decimal
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, model_validator
from router.precision_clock import epoch_time


class TradeLeg(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True, str_strip_whitespace=True)
    connection: str = Field(min_length=1, max_length=100)
    account: str = Field(min_length=1, max_length=100)
    symbol: str = Field(min_length=1, max_length=100)
    side: Literal['buy', 'sell']
    lots: Decimal = Field(gt=0, allow_inf_nan=False)
    deviation_points: int = Field(default=20, ge=0, le=100000)
    position_id: str | None = Field(default=None,pattern=r'^[1-9][0-9]{0,19}$',exclude_if=lambda value:value is None)
    order_type: Literal['market','limit'] = Field(default='market',exclude_if=lambda value:value=='market')
    limit_price: Decimal | None = Field(default=None,gt=0,max_digits=24,decimal_places=12,allow_inf_nan=False,exclude_if=lambda value:value is None)

    @model_validator(mode='after')
    def limit_parameters(self):
        if self.order_type=='limit' and self.position_id:raise ValueError('Limit entries cannot close a position')
        if self.order_type=='market' and self.limit_price is not None:raise ValueError('Limit price requires limit order type')
        return self


class TradePair(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    request_id: str = Field(pattern=r'^[A-Za-z0-9_-]{8,80}$')
    legs: tuple[TradeLeg, TradeLeg]

    @model_validator(mode='after')
    def distinct_accounts(self):
        if self.legs[0].order_type!=self.legs[1].order_type:raise ValueError('Both entry legs must use the same order type')
        if bool(self.legs[0].position_id)!=bool(self.legs[1].position_id):
            raise ValueError('Both legs must open or both must close positions')
        if (self.legs[0].connection, self.legs[0].account) == (self.legs[1].connection, self.legs[1].account):
            raise ValueError('Select two different accounts')
        if all(leg.connection.startswith('mt5-') for leg in self.legs):
            if any(not leg.account.isascii() or not leg.account.isdecimal() or not 0 < int(leg.account) < 2**64 for leg in self.legs):
                raise ValueError('Use positive MT5 account logins')
            if int(self.legs[0].account) == int(self.legs[1].account):
                raise ValueError('Select two different MT5 accounts')
        return self


class SingleClose(BaseModel):
    model_config=ConfigDict(extra='forbid',frozen=True)
    request_id:str=Field(pattern=r'^[A-Za-z0-9_-]{8,80}$')
    legs:tuple[TradeLeg]
    @model_validator(mode='after')
    def closing_only(self):
        if not self.legs[0].position_id:raise ValueError('A position ticket is required')
        return self


class RecoveryEntry(BaseModel):
    """Internal recovery request, never accepted by the public execution API."""
    model_config=ConfigDict(extra='forbid',frozen=True)
    request_id:str=Field(pattern=r'^[A-Za-z0-9_-]{8,80}$')
    parent_id:str=Field(pattern=r'^[A-Za-z0-9_-]{8,80}$')
    legs:tuple[TradeLeg]
    @model_validator(mode='after')
    def entry_only(self):
        if self.legs[0].position_id or self.legs[0].order_type!='market':raise ValueError('Recovery entries require market opening legs')
        return self

class CloseBatch(BaseModel):
    model_config=ConfigDict(extra='forbid',frozen=True)
    batch_id:str=Field(pattern=r'^[A-Za-z0-9_-]{8,48}$')
    legs:tuple[TradeLeg,...]=Field(min_length=1,max_length=200)
    @model_validator(mode='after')
    def exact_tickets(self):
        if any(not leg.position_id for leg in self.legs):raise ValueError('Close all requires exact position tickets')
        if len({(leg.account,leg.position_id) for leg in self.legs})!=len(self.legs):raise ValueError('Duplicate close ticket')
        if any(leg.connection not in ('mt5-1','mt5-2') for leg in self.legs):raise ValueError('Invalid close connection')
        return self


class OrderAck(BaseModel):
    status: Literal['accepted', 'placed', 'filled', 'partial', 'rejected', 'unknown']
    order_id: str | None = None
    deal_id: str | None = None
    retcode: int | None = None
    filled_lots: str | None = None
    fill_price: str | None = None
    send_started_ns: int | None = None
    ack_received_ns: int | None = None
    sdk_call_us: float | None = None
    sent: bool | None = None
    message: str | None = None
    execution_status: str | None = None
    close_verified: bool | None = None
    remaining_lots: str | None = None


class TradeBatch(BaseModel):
    model_config=ConfigDict(extra='forbid',frozen=True)
    batch_id:str=Field(pattern=r'^[A-Za-z0-9_-]{8,48}$')
    count:int=Field(ge=2,le=20)
    legs:tuple[TradeLeg,TradeLeg]

    @model_validator(mode='after')
    def opening_only(self):
        TradePair(request_id=self.batch_id,legs=self.legs)
        if any(leg.position_id for leg in self.legs):raise ValueError('Batches open positions; close exact tickets separately')
        if any(leg.order_type=='limit' for leg in self.legs):raise ValueError('Submit one limit pair at a time')
        return self


class TradeTransport(Protocol):
    async def prepare(self, leg: TradeLeg) -> None:
        """Verify session, permissions, symbol, lot conversion/step and quote freshness.

        Must not send orders. Raise to reject the whole pair before dispatch.
        """

    async def submit(self, leg: TradeLeg, client_order_id: str) -> OrderAck:
        """Send once over an established session; never retry an uncertain send."""


class PaperTransport:
    async def prepare(self, leg):
        pass

    async def submit(self, leg, client_order_id):
        await asyncio.sleep(0)
        return OrderAck(status='accepted', order_id='paper-' + client_order_id)


class ExecutionGate:
    """Exclusive preparation/sends; concurrent confirmation RPCs on owner threads."""
    def __init__(self):
        self.condition=asyncio.Condition();self.writer=False;self.readers=0
        self.priority=ContextVar('execution_priority',default=1);self.waiters=[];self.sequence=0
    @contextmanager
    def recovery_priority(self):
        token=self.priority.set(0)
        try:yield
        finally:self.priority.reset(token)
    def locked(self):return self.writer or self.readers>0
    async def __aenter__(self):
        async with self.condition:
            self.sequence+=1;ticket=(self.priority.get(),self.sequence);self.waiters.append(ticket)
            try:
                await self.condition.wait_for(lambda:not self.writer and self.readers==0 and ticket==min(self.waiters))
                self.writer=True
            finally:
                self.waiters.remove(ticket);self.condition.notify_all()
        return self
    async def __aexit__(self,*exc):
        async with self.condition:
            self.writer=False;self.condition.notify_all()
    @asynccontextmanager
    async def confirmation(self):
        async with self.condition:
            await self.condition.wait_for(lambda:not self.writer)
            self.readers+=1
        try:yield
        finally:
            async with self.condition:
                self.readers-=1;self.condition.notify_all()


class DualTradeDispatcher:
    def __init__(self, database, transports: dict[str, TradeTransport], timeout=5.0, admit=None, context=None):
        if timeout <= 0:
            raise ValueError('Positive timeout required')
        self.database, self.transports, self.timeout = str(database), transports, timeout
        self.admit = admit
        self.context = context
        self.lock = ExecutionGate()
        self.batch_lock=asyncio.Lock()
        for adapter in transports.values():
            if hasattr(adapter,'dispatch'):adapter.execution_gate=self.lock
        self.instance_id=uuid.uuid4().hex
        with self._db() as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS manual_pairs (id TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT NOT NULL, unresolved INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS manual_batches (id TEXT PRIMARY KEY,digest TEXT NOT NULL,result TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS manual_batch_members(pair_id TEXT PRIMARY KEY,batch_id TEXT NOT NULL)')
            db.execute("INSERT OR IGNORE INTO manual_batch_members SELECT member.value,b.id FROM manual_batches b,json_each(b.result,'$.pair_ids') member")

    async def recover_unsubmitted(self,identity):
        import re
        if not re.fullmatch(r'[A-Za-z0-9_-]{8,80}',identity):raise ValueError('Invalid request ID')
        # Wait for active execution before deciding whether intent is absent.
        # A durable tombstone also prevents a delayed socket message from sending.
        async with self.lock:
            with self._db() as db:
                db.execute('BEGIN IMMEDIATE')
                old=db.execute('SELECT result FROM manual_pairs WHERE id=?',(identity,)).fetchone()
                if old:return json.loads(old[0])
                result={'request_id':identity,'operation':'cancel_unsent','status':'rejected','created_at':time.time(),
                        'completed_at':epoch_time(),'reason':'No trade intent was recorded. Request cancelled before submission.',
                        'legs':[{'client_order_id':identity+'-'+str(index+1),'status':'rejected','sent':False,'filled_lots':'0',
                                 'message':'Cancelled before submission'} for index in range(2)]}
                db.execute('INSERT INTO manual_pairs VALUES (?,?,?,0)',(identity,'cancelled-before-submission',json.dumps(result)))
                return result

    async def recover_unsubmitted_batch(self,identity):
        import re
        if not re.fullmatch(r'[A-Za-z0-9_-]{8,48}',identity):raise ValueError('Invalid batch ID')
        async with self.batch_lock:
            with self._db() as db:
                db.execute('BEGIN IMMEDIATE')
                old=db.execute('SELECT result FROM manual_batches WHERE id=?',(identity,)).fetchone()
                if not old:
                    result={'batch_id':identity,'instance_id':self.instance_id,'status':'interrupted','created_at':time.time(),
                            'count':0,'completed':0,'pair_ids':[],'reason':'No batch intent was recorded. Cancelled before submission.'}
                    db.execute('INSERT INTO manual_batches VALUES (?,?,?)',(identity,'cancelled-before-submission',json.dumps(result)))
            return self.batch_result(identity)

    def history(self,limit=30):
        with self._db() as db:
            rows=db.execute('SELECT result FROM manual_pairs ORDER BY rowid DESC LIMIT ?',(max(1,min(100,limit)),)).fetchall()
        return [json.loads(row[0]) for row in rows]

    def batch_result(self,identity):
        with self._db() as db:row=db.execute('SELECT result FROM manual_batches WHERE id=?',(identity,)).fetchone()
        if not row:return None
        result=json.loads(row[0])
        if result['status']=='running' and result.get('instance_id')!=self.instance_id:
            result['status']='interrupted'
        result['results']=[self.result(pair_id) or result.get('preflight_results',{}).get(pair_id) for pair_id in result['pair_ids']]
        return result

    def _old_batch(self,identity,digest):
        with self._db() as db:
            old=db.execute('SELECT digest FROM manual_batches WHERE id=?',(identity,)).fetchone()
            if old:
                if old[0]!=digest:raise ValueError('Batch ID already belongs to different settings')
                return self.batch_result(identity)

    def _insert_batch(self,identity,digest,result):
        with self._db() as db:
            if any(db.execute('SELECT 1 FROM manual_pairs WHERE id=?',(pair_id,)).fetchone() for pair_id in result['pair_ids']):raise ValueError('A batch pair ID is already in use')
            db.execute('INSERT INTO manual_batches VALUES (?,?,?)',(identity,digest,json.dumps(result)))
            db.executemany('INSERT INTO manual_batch_members VALUES (?,?)',[(child,identity) for child in result['pair_ids']])

    def _write_batch(self,identity,result):
        with self._db() as db:db.execute('UPDATE manual_batches SET result=? WHERE id=?',(json.dumps(result),identity))

    async def execute_batch(self,batch:TradeBatch):
        digest=hashlib.sha256(batch.model_dump_json().encode()).hexdigest()
        async with self.batch_lock:
            old=await asyncio.to_thread(self._old_batch,batch.batch_id,digest)
            if old:return old
            result={'batch_id':batch.batch_id,'instance_id':self.instance_id,'status':'running','created_at':time.time(),
                    'count':batch.count,'completed':0,'planned_lots':[str(leg.lots*batch.count) for leg in batch.legs],
                    'pair_ids':['b-'+batch.batch_id+'-'+str(index+1) for index in range(batch.count)]}
            await asyncio.to_thread(self._insert_batch,batch.batch_id,digest,result)
        try:
            for pair_id in result['pair_ids']:
                pair=await self.execute(TradePair(request_id=pair_id,legs=batch.legs))
                result['completed']+=1
                if pair['status']!='filled':
                    result.update(status='stopped',reason='Batch stopped after '+pair['status'])
                await asyncio.to_thread(self._write_batch,batch.batch_id,result)
                if result['status']=='stopped':break
            if result['status']=='running':result['status']='completed'
        except Exception:
            result.update(status='stopped',reason='Batch stopped; check trading controls and broker results')
        finally:
            if result['status']=='running':result['status']='interrupted'
            await asyncio.to_thread(self._write_batch,batch.batch_id,result)
        return await asyncio.to_thread(self.batch_result,batch.batch_id)

    async def execute_close_batch(self,batch:CloseBatch):
        digest=hashlib.sha256(batch.model_dump_json().encode()).hexdigest()
        queues=[[leg for leg in batch.legs if leg.connection==name] for name in ('mt5-1','mt5-2')]
        rounds=[tuple(queue[index] for queue in queues if index<len(queue)) for index in range(max(map(len,queues)))]
        async with self.batch_lock:
            old=await asyncio.to_thread(self._old_batch,batch.batch_id,digest)
            if old:return old
            result={'batch_id':batch.batch_id,'instance_id':self.instance_id,'operation':'close','status':'running',
                    'created_at':time.time(),'count':len(rounds),'completed':0,'settings':batch.model_dump(mode='json'),
                    'pair_ids':['c-'+batch.batch_id+'-'+str(index+1) for index in range(len(rounds))]}
            await asyncio.to_thread(self._insert_batch,batch.batch_id,digest,result)
        concurrency=asyncio.Semaphore(4)
        progress=asyncio.Lock()
        result.update(already_closed=[],preflight_results={},refresh_errors=[],failed_rounds=0)
        async def run_round(identity,legs):
            async with concurrency:
                skipped=[];current=[];outcome=None;refresh_errors=[];persisted=False
                try:
                    # Reservations belong to this batch. Refresh only these exact
                    # tickets; never include newly opened or unrelated positions.
                    async def refresh(leg):
                        adapter=self.transports.get(leg.connection)
                        return await adapter.refresh_close(leg) if hasattr(adapter,'refresh_close') else leg
                    snapshots=await asyncio.gather(*(refresh(leg) for leg in legs),return_exceptions=True)
                    for leg,fresh in zip(legs,snapshots):
                        if isinstance(fresh,Exception):refresh_errors.append({'account':leg.account,'ticket':leg.position_id,'reason':str(fresh)})
                        elif isinstance(fresh,BaseException):raise fresh
                        elif fresh is None:skipped.append({'account':leg.account,'ticket':leg.position_id})
                        else:current.append(fresh)
                    if current:
                        request=(TradePair if len(current)==2 else SingleClose)(request_id=identity,legs=tuple(current))
                        outcome=await self.execute(request);persisted=True
                except Exception as error:
                    # A send may already be journaled: preserve its unknown result.
                    # Only absent intent proves this round never sent an order.
                    outcome=await asyncio.to_thread(self.result,identity);persisted=outcome is not None
                    if outcome is None:
                        outcome={'request_id':identity,'operation':'close','status':'rejected','reason':str(error),'created_at':epoch_time(),
                                 'settings':{'request_id':identity,'legs':[leg.model_dump(mode='json') for leg in legs]},
                                 'legs':[{'client_order_id':identity+'-'+str(i+1),'status':'rejected','sent':False,
                                          'filled_lots':'0','message':'Not sent: '+str(error)} for i,_ in enumerate(legs)]}
                async with progress:
                    result['completed']+=1;result['already_closed'].extend(skipped)
                    result['refresh_errors'].extend(refresh_errors)
                    if refresh_errors or outcome and outcome['status']!='filled':result['failed_rounds']+=1
                    if outcome and not persisted:
                        result['preflight_results'][identity]=outcome
                    await asyncio.to_thread(self._write_batch,batch.batch_id,result)
        try:
            outcomes=await asyncio.gather(*(run_round(identity,legs) for identity,legs in zip(result['pair_ids'],rounds)),return_exceptions=True)
            if any(isinstance(outcome,BaseException) for outcome in outcomes):
                result.update(status='interrupted',reason='Bulk finalization failed; reconcile saved ticket outcomes')
                raise RuntimeError(result['reason'])
            result['status']='partial' if result['failed_rounds'] else 'completed'
            if result['failed_rounds']:result['reason']=str(result['failed_rounds'])+' close rounds need review; all independent rounds were attempted'
        finally:
            if result['status']=='running':result['status']='interrupted'
            await asyncio.to_thread(self._write_batch,batch.batch_id,result)
        return await asyncio.to_thread(self.batch_result,batch.batch_id)

    @contextmanager
    def _db(self):
        db = sqlite3.connect(self.database, timeout=5)
        try:
            db.execute('PRAGMA synchronous=FULL')
            with db:
                yield db
        finally:
            db.close()

    def result(self, request_id):
        with self._db() as db:
            row = db.execute('SELECT result FROM manual_pairs WHERE id=?', (request_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def unresolved(self):
        with self._db() as db:
            row=db.execute('SELECT id FROM manual_pairs WHERE unresolved=1 LIMIT 1').fetchone()
        return row[0] if row else None

    def reconcile_result(self, request_id, reports, acknowledge=False, evidence=None):
        if len(reports)!=len(self.result(request_id)['legs']):raise ValueError('All broker reports are required')
        if acknowledge and any(report.status not in ('filled','rejected','partial') for report in reports):
            raise ValueError('Both broker outcomes must be authoritative before acknowledging exposure')
        with self._db() as db:
            db.execute('BEGIN IMMEDIATE')
            saved=db.execute('SELECT result FROM manual_pairs WHERE id=?',(request_id,)).fetchone()
            if not saved:raise ValueError('Trade request not found')
            result=json.loads(saved[0])
            for row,report in zip(result['legs'],reports):
                if report.status!='unknown' or report.execution_status=='filled' and report.close_verified is not True:
                    row.update(report.model_dump(exclude_none=True))
            statuses=[row['status'] for row in result['legs']]
            result['status']=statuses[0] if len(set(statuses))==1 else 'mixed'
            known=all(status in ('filled','rejected','partial') for status in statuses)
            resolved=result['status'] in ('placed','filled','rejected') or (acknowledge and known)
            result['exposure_acknowledged']=bool(acknowledge and known)
            result['reconciled_at']=time.time()
            if evidence is not None:
                result['reconciliation_evidence']=evidence
            db.execute('UPDATE manual_pairs SET result=?,unresolved=? WHERE id=?',
                       (json.dumps(result),int(not resolved),request_id))
            if getattr(self,'source_index',None):self.source_index.update(db,result)
        return result

    def _existing_pair(self,identity,digest):
        with self._db() as db:
            row=db.execute('SELECT digest,result FROM manual_pairs WHERE id=?',(identity,)).fetchone()
            if row:
                if row[0]!=digest:raise ValueError('Request ID already belongs to different trade settings')
                return json.loads(row[1])

    def _write_intent(self,identity,digest,result):
        with self._db() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT digest,result FROM manual_pairs WHERE id=?',(identity,)).fetchone()
            if row:
                if row[0]!=digest:raise ValueError('Request ID already belongs to different trade settings')
                return json.loads(row[1])
            db.execute('INSERT INTO manual_pairs VALUES (?,?,?,1)',(identity,digest,json.dumps(result)))

    def _write_outcome(self,result,unresolved):
        with self._db() as db:
            db.execute('UPDATE manual_pairs SET result=?,unresolved=? WHERE id=?',(json.dumps(result),int(unresolved),result['request_id']))
            if getattr(self,'source_index',None):self.source_index.update(db,result)

    async def execute_recovery_entry(self,entry:RecoveryEntry):
        original=await asyncio.to_thread(self.result,entry.parent_id)
        if not original or original.get('operation')!='open':raise ValueError('Recovery parent opening intent is missing')
        if self.context and original.get('context',{}).get('server')!=self.context().get('server'):
            raise ValueError('Recovery parent broker differs from current execution broker')
        parent=TradePair.model_validate(original['settings']);leg=entry.legs[0]
        matching=[saved for saved in parent.legs if saved.model_dump(exclude={'lots'})==leg.model_dump(exclude={'lots'})]
        if len(matching)!=1 or leg.lots>matching[0].lots:raise ValueError('Recovery leg differs from original routing or volume limit')
        return await self.execute(entry,admission=parent)

    async def execute(self, pair: TradePair, *, admission=None):
        received=time.perf_counter_ns()
        payload = pair.model_dump_json()
        digest = hashlib.sha256(payload.encode()).hexdigest()
        # Serializes pair admission, not the two individual order submissions.
        async with self.lock:
            old=await asyncio.to_thread(self._existing_pair,pair.request_id,digest)
            if old:return old
            admission_context=json.loads(json.dumps(self.context())) if self.context else {}
            adapters = [self.transports.get(leg.connection) for leg in pair.legs]
            if any(adapter is None for adapter in adapters):
                raise ValueError('Trading transport is not configured for both accounts')
            if self.admit:
                await asyncio.to_thread(self.admit,admission or pair)
            if isinstance(pair,RecoveryEntry):await self.recovery_guard(pair)
            # Complete both preflights before either order is allowed onto the wire.
            preparation_started=time.perf_counter_ns()
            checks = await asyncio.gather(*(asyncio.wait_for(adapter.prepare(leg), self.timeout)
                                          for adapter, leg in zip(adapters, pair.legs)), return_exceptions=True)
            if any(isinstance(check, BaseException) for check in checks):
                details='; '.join(f'Leg {index+1}: {check}' if isinstance(check,ValueError) else f'Leg {index+1}: account check unavailable' for index,check in enumerate(checks) if isinstance(check,BaseException))
                raise ValueError('Account preflight failed; neither order was sent. '+details)
            preparation_ms=(time.perf_counter_ns()-preparation_started)/1e6
            validation_started=time.perf_counter_ns()
            # Recheck both prepared slots after the slower preflight completes.
            validations=await asyncio.gather(*(adapter.validate_prepared(leg) if hasattr(adapter,'validate_prepared') else asyncio.sleep(0) for adapter,leg in zip(adapters,pair.legs)),return_exceptions=True)
            if any(isinstance(check,BaseException) for check in validations):
                details='; '.join(f'Leg {index+1}: {check}' if isinstance(check,ValueError) else f'Leg {index+1}: final check unavailable' for index,check in enumerate(validations) if isinstance(check,BaseException))
                raise ValueError('Final validation failed; neither order was sent. '+details)
            if self.admit:
                await asyncio.to_thread(self.admit,pair)
            result = {'request_id': pair.request_id, 'status': 'unknown', 'created_at':time.time(),
                      'operation':'close' if all(leg.position_id for leg in pair.legs) else 'open',
                      'settings':pair.model_dump(mode='json'),
                      'context':admission_context,
                      'legs': [{'client_order_id': pair.request_id + '-' + str(i + 1), 'status': 'unknown'} for i in range(len(pair.legs))]}
            result['prepare_ms']=preparation_ms
            for leg,row,check in zip(pair.legs,result['settings']['legs'],checks):
                if leg.order_type=='limit' and isinstance(check,dict) and check.get('limit_price') is not None:
                    row['limit_price']=check['limit_price']
            result['validation_ms']=(time.perf_counter_ns()-validation_started)/1e6
            result['preflight_ms']=(time.perf_counter_ns()-received)/1e6
            journal_started=time.perf_counter_ns()
            # Durable intent before sends. Restart or caller cancellation leaves unknown.
            old=await asyncio.to_thread(self._write_intent,pair.request_id,digest,result)
            if old:return old
            result['journal_ms']=(time.perf_counter_ns()-journal_started)/1e6
            if self.admit or self.context or isinstance(pair,RecoveryEntry):
                try:
                    if isinstance(pair,RecoveryEntry):await self.recovery_guard(pair)
                    if self.context and self.context()!=admission_context:raise ValueError('Execution control generation or connection changed')
                    if self.admit:await asyncio.to_thread(self.admit,admission or pair)
                except Exception as error:
                    result.update(status='rejected',reason='Trading controls changed after durable intent; neither order was sent. '+str(error),completed_at=epoch_time())
                    for row in result['legs']:row.update(status='rejected',sent=False,filled_lots='0',message=result['reason'])
                    await asyncio.to_thread(self._write_outcome,result,False)
                    return result
            origin = time.perf_counter_ns()

            async def dispatch(index):
                adapter=adapters[index]
                if hasattr(adapter,'dispatch'):
                    return await adapter.dispatch(pair.legs[index],result['legs'][index]['client_order_id'])
                # Legacy/test adapters have no shared prepared slot. Native MT5
                # always completes its SDK invocation before this gate releases.
                return asyncio.create_task(adapter.submit(pair.legs[index],result['legs'][index]['client_order_id']))
            pending_acks=await asyncio.gather(*(dispatch(index) for index in range(len(pair.legs))),return_exceptions=True)
        # Broker acknowledgement and ticket reconciliation do not hold the shared
        # prepare/send gate; subsequent pairs can enter their owner threads.
        async def send(index):
            row = result['legs'][index]
            row['dispatch_ms'] = (time.perf_counter_ns() - origin) / 1e6
            try:
                pending=pending_acks[index]
                if isinstance(pending,BaseException):raise pending
                ack = await asyncio.wait_for(asyncio.shield(pending), self.timeout)
                row.update(OrderAck.model_validate(ack).model_dump())
                if row.get('send_started_ns') is not None:
                    started=row.pop('send_started_ns')
                    row['dispatch_ms'] = (started - origin) / 1e6
                    if row.get('ack_received_ns') is not None:
                        acknowledged=row.pop('ack_received_ns')
                        row['broker_ack_ms']=(acknowledged-started)/1e6
                        row['confirmation_ms']=(time.perf_counter_ns()-acknowledged)/1e6
                row['dispatch_us']=row['dispatch_ms']*1000
            except Exception:
                row['status'] = 'unknown'
            row['ack_ms'] = (time.perf_counter_ns() - origin) / 1e6
            # The pre-send FULL-synchronous intent already protects both legs.
            # Persist the completed pair once, without blocking the other callback.

        await asyncio.gather(*(send(index) for index in range(len(pair.legs))))
        statuses = [row['status'] for row in result['legs']]
        result['status'] = statuses[0] if len(set(statuses))==1 else 'mixed'
        result['dispatch_skew_ms'] = max(row['dispatch_ms'] for row in result['legs'])-min(row['dispatch_ms'] for row in result['legs']) if all(row.get('sent') is not False for row in result['legs']) else None
        result['dispatch_skew_us']=result['dispatch_skew_ms']*1000 if result['dispatch_skew_ms'] is not None else None
        result['timing_scope'] = 'Local adapter invocation and acknowledgement; not broker fill timing'
        result['total_ms']=(time.perf_counter_ns()-received)/1e6
        result['completed_at']=epoch_time()
        if result['status']=='filled' and result['operation']=='open' and len(pair.legs)==2:
            from router.hedge_math import entry_math
            try:result['hedge_math']=entry_math(pair.legs,result['legs'],checks)
            except (ValueError,TypeError,ArithmeticError):result['hedge_math']=None
        # Mixed outcomes also require reconciliation; no automatic compensating trade.
        unresolved = result['status'] not in ('accepted', 'placed', 'filled', 'rejected')
        await asyncio.to_thread(self._write_outcome,result,unresolved)
        return result
