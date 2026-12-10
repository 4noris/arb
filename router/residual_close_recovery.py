"""Bounded exact-ticket retries for newly enrolled close requests only."""
import asyncio
import hashlib
import json
import time
from decimal import Decimal
from router.execution_queue import PositionBusy
from router.recovery_policy import RecoveryPolicy,retryable


class ResidualCloseRecovery:
    def __init__(self,queue,allowed):
        self.queue_source=queue;self.allowed=allowed

    def queue(self):return self.queue_source() if callable(self.queue_source) else self.queue_source

    def _plan(self,job,positions):
        queue=self.queue()
        with queue.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS close_recovery_children(child_id TEXT PRIMARY KEY,parent_id TEXT NOT NULL)')
            if db.execute('SELECT 1 FROM close_recovery_children WHERE child_id=?',(job['id'],)).fetchone():return
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pair_recovery_closes'").fetchone():
                if db.execute('SELECT 1 FROM pair_recovery_closes WHERE child_id=?',(job['id'],)).fetchone():return
            raw=db.execute('SELECT data FROM execution_requests WHERE id=?',(job['id'],)).fetchone()
            current=json.loads(raw[0]) if raw else {}
            if current.get('exposure_resolved') or not current.get('auto_recover') or not current.get('recovery_policy'):return
            if queue.execution_facts(current.get('result'))!=queue.execution_facts(job.get('result')):return
            policy=RecoveryPolicy.model_validate(current['recovery_policy'])
            if time.time()-current['created_at']>policy.max_age_seconds:return
            previous=current.get('residual_retry')
            attempt=1
            if previous:
                child=db.execute('SELECT data FROM execution_requests WHERE id=?',(previous['payload']['batch_id'],)).fetchone()
                if not child:return previous
                child=json.loads(child[0])
                if child['status'] in ('pending','opening','closing'):return
                result=child.get('result') or {};rows=[row for row in result.get('results',[]) if row]
                if not result:
                    if child['status']!='failed' or child['id'] in queue.tasks or db.execute('SELECT 1 FROM manual_batches WHERE id=?',(child['id'],)).fetchone():return
                    # A restart tombstone plus absence of the batch's pre-send
                    # intent proves this child could not have sent any order.
                elif result.get('status') in ('running','interrupted','stopped'):return
                for row in rows:
                    for ack in row.get('legs',[]):
                        if ack['status'] in ('accepted','unknown','placed'):return
                        if ack['status']=='partial' and not row.get('reconciled_at'):return
                        if ack['status']=='rejected' and not retryable(ack):return
                attempt=previous['attempt']+1
            else:
                result=current.get('result') or {}
                rows=[result] if current['kind']=='pair' else [row for row in result.get('results',[]) if row]
                for row in rows:
                    for ack in row.get('legs',[]):
                        if ack['status'] in ('accepted','unknown','placed'):return
                        if ack['status']=='partial' and not row.get('reconciled_at'):return
                        if ack['status']=='rejected' and not retryable(ack):return
            if attempt>policy.max_attempts:return
            original={(leg['account'],leg['position_id']):leg for leg in current['payload']['legs']}
            legs=[]
            for position in positions:
                source=original.get((position['account'],position['ticket']));volume=Decimal(position['lots'])
                if not source or source['symbol']!=position['symbol'] or not volume.is_finite() or not 0<volume<=min(Decimal(source['lots']),policy.max_recovery_lots):return
                owner=db.execute('SELECT request_id FROM execution_positions WHERE account=? AND ticket=?',(position['account'],position['ticket'])).fetchone()
                if owner:return  # an active/uncertain close owns this ticket
                legs.append({**source,'lots':str(volume)})
            if not legs:return
            identity='rr-'+hashlib.sha256(f"{job['id']}:{attempt}".encode()).hexdigest()[:32]
            plan=dict(attempt=attempt,payload=dict(batch_id=identity,legs=legs))
            current['residual_retry']=plan
            db.execute('INSERT INTO close_recovery_children VALUES(?,?)',(identity,job['id']))
            db.execute('UPDATE execution_requests SET data=? WHERE id=?',(json.dumps(current),job['id']))
            return plan

    async def retry(self,job,positions):
        if not self.allowed() or not positions:return
        plan=await asyncio.to_thread(self._plan,job,positions)
        if not plan or not self.allowed():return
        queue=self.queue()
        try:
            with queue.dispatcher.lock.recovery_priority():
                await queue.enqueue('close_all',plan['payload'])
        except PositionBusy:
            pass  # a simultaneous explicit close won admission; never duplicate it
