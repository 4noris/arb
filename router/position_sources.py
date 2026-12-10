"""Persistent opening attribution, independent of the dashboard's recent history."""
import hashlib
import json
from decimal import Decimal

class PositionSources:
    def __init__(self,dispatcher):
        self.dispatcher=dispatcher
        with dispatcher._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS position_sources(client_id TEXT PRIMARY KEY,pair_id TEXT,account TEXT,symbol TEXT,side TEXT,comment TEXT,order_id TEXT,deal_id TEXT,lots TEXT,server TEXT)')
            db.execute('CREATE INDEX IF NOT EXISTS position_source_comment ON position_sources(account,symbol,comment)')
            db.execute('CREATE TABLE IF NOT EXISTS position_source_cursor(id INTEGER PRIMARY KEY,last_rowid INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO position_source_cursor VALUES(1,0)')
            db.execute('CREATE TABLE IF NOT EXISTS position_source_proofs(server TEXT,client_id TEXT,ticket TEXT,PRIMARY KEY(server,client_id))')
        dispatcher.source_index=self
    def update(self,db,result):
        if result.get('operation')!='open':return
        for leg,ack in zip(result.get('settings',{}).get('legs',[]),result.get('legs',[])):
            identity=ack.get('client_order_id')
            if not identity or ack['status'] not in ('filled','partial') or not ack.get('order_id') or not ack.get('deal_id') or Decimal(ack.get('filled_lots') or '0')<=0:continue
            comment='DT-'+hashlib.sha256(identity.encode()).hexdigest()[:24]
            previous=db.execute('SELECT order_id,deal_id,account,symbol,side,server FROM position_sources WHERE client_id=?',(identity,)).fetchone()
            current=(ack['order_id'],ack['deal_id'],leg['account'],leg['symbol'],leg['side'],result.get('context',{}).get('server'))
            if previous and tuple(previous)!=current:db.execute('DELETE FROM position_source_proofs WHERE client_id=?',(identity,))
            db.execute('INSERT OR REPLACE INTO position_sources VALUES(?,?,?,?,?,?,?,?,?,?)',(identity,result.get('settings',{}).get('parent_id',result['request_id']),leg['account'],leg['symbol'],leg['side'],comment,ack['order_id'],ack['deal_id'],ack['filled_lots'],result.get('context',{}).get('server')))
    def sync(self,limit=500):
        with self.dispatcher._db() as db:
            db.execute('BEGIN IMMEDIATE')
            cursor=db.execute('SELECT last_rowid FROM position_source_cursor WHERE id=1').fetchone()[0]
            rows=db.execute('SELECT rowid,result FROM manual_pairs WHERE rowid>? ORDER BY rowid LIMIT ?',(cursor,limit)).fetchall()
            for _,raw in rows:self.update(db,json.loads(raw))
            if rows:db.execute('UPDATE position_source_cursor SET last_rowid=? WHERE id=1',(rows[-1][0],))
        return len(rows)<limit
    def candidates(self,accounts,server):
        values=[]
        with self.dispatcher._db() as db:
            for account in accounts:
                for position in account.get('position_details',[]):
                    rows=db.execute('SELECT client_id,pair_id,account,symbol,side,comment,order_id,deal_id,lots FROM position_sources WHERE account=? AND symbol=? AND comment=? AND server=?',(account['account'],account['symbol'],position.get('comment',''),server)).fetchall()
                    if len(rows)!=1:continue
                    source=dict(zip(('client_id','pair_id','account','symbol','side','comment','order_id','deal_id','lots'),rows[0]))
                    proof=db.execute('SELECT ticket FROM position_source_proofs WHERE server=? AND client_id=?',(server,source['client_id'])).fetchone()
                    if position.get('side')!=source['side']:continue
                    source['ticket']=proof[0] if proof else None;source['observed_ticket']=position['ticket'];values.append(source)
        return values
    def save_proofs(self,server,proofs):
        with self.dispatcher._db() as db:
            for proof in proofs:db.execute('INSERT OR REPLACE INTO position_source_proofs VALUES(?,?,?)',(server,proof['client_id'],proof['ticket']))
    @staticmethod
    def groups(candidates):
        groups={}
        for source in candidates:
            if not source.get('ticket') or source['ticket']!=source['observed_ticket']:continue
            groups.setdefault(source['pair_id'],[]).append({**{key:source[key] for key in ('account','symbol','comment','ticket')},'recovery':source['client_id'].startswith('re-')})
        # Each absent counterpart is retained as a nonmatching identity placeholder
        # so a remaining original leg remains selectable without inventing a leg.
        return [dict(id=identity,expanded=any(leg['recovery'] for leg in legs),legs=legs if len(legs)>=2 else legs+[dict(account='',symbol='',comment='',ticket='')]) for identity,legs in groups.items()]
