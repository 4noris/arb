"""Durable routing ledger. Live execution requires a verified transport."""
import json
import secrets
import time
import uuid
from decimal import Decimal

from sqlalchemy import (create_engine, MetaData, Table, Column, String, Numeric,
                        Float, Text, Boolean, Integer, select, update, insert)
from router.operator_config import OperatorConfig

D = Decimal
metadata = MetaData()
control = Table('router_control', metadata, Column('id', String, primary_key=True),
                Column('killed', Boolean, nullable=False))
operator_config = Table('operator_config', metadata, Column('id', String, primary_key=True),
                        Column('revision', Integer, nullable=False), Column('payload', Text, nullable=False))
rules = Table('routing_rules', metadata, Column('id', String, primary_key=True),
              Column('symbol', String, nullable=False), Column('account', String, nullable=False),
              Column('group_name', String, nullable=False), Column('payload', Text, nullable=False))
deals = Table('client_deals', metadata, Column('id', String, primary_key=True),
              Column('payload', Text, nullable=False))
positions = Table('client_positions', metadata, Column('id', String, primary_key=True),
                  Column('symbol', String, nullable=False), Column('account', String, nullable=False),
                  Column('group_name', String, nullable=False), Column('volume', Numeric(28, 8), nullable=False),
                  Column('a_percent', Numeric(12, 8), nullable=False), Column('due', Float, nullable=False))
requests = Table('hedge_requests', metadata, Column('id', String, primary_key=True),
                 Column('symbol', String, nullable=False), Column('volume', Numeric(28, 8), nullable=False),
                 Column('filled', Numeric(28, 8), nullable=False), Column('status', String, nullable=False),
                 Column('created', Float, nullable=False), Column('mapping', Text, nullable=False))
executions = Table('hedge_executions', metadata, Column('id', String, primary_key=True),
                   Column('request_id', String, nullable=False), Column('volume', Numeric(28, 8), nullable=False),
                   Column('created', Float, nullable=False))
audit = Table('audit_logs', metadata, Column('id', String, primary_key=True),
              Column('created', Float, nullable=False), Column('actor', String, nullable=False),
              Column('event', String, nullable=False), Column('payload', Text, nullable=False))
monitored = Table('mt5_live_positions', metadata, Column('id', String, primary_key=True),
                  Column('payload', Text, nullable=False), Column('observed_at', Float, nullable=False))
DEFAULT_RULE = dict(a_percent='40', mode='fixed', minimum=60, maximum=300,
                    fixed=300, max_unhedged='100')


class ConfigConflict(ValueError):
    pass


def decimal(value):
    n = D(str(value))
    if not n.is_finite() or abs(n) > D('1000000000000') or n != n.quantize(D('.00000001')):
        raise ValueError('Volume must be finite, within 1e12, with at most 8 decimals')
    return n


class Engine:
    def __init__(self, url='sqlite:///data/router-live.db', clock=time.time):
        self.db = create_engine(url, connect_args={'timeout': 30} if url.startswith('sqlite') else {})
        metadata.create_all(self.db)
        self.clock = clock
        with self.db.begin() as c:
            if c.execute(select(control)).first() is None:
                c.execute(insert(control).values(id='singleton', killed=False))

    def transaction(self):
        return self.db.begin()

    def configuration(self):
        with self.db.connect() as c:
            row=c.execute(select(operator_config)).mappings().first()
            return dict(revision=row['revision'] if row else 0,
                        config=OperatorConfig.model_validate_json(row['payload']).model_dump(mode='json') if row else OperatorConfig().model_dump(mode='json'))

    def bridge_snapshot(self):
        """UI status only: never read client positions, routing rules or hedge ledgers."""
        with self.db.connect() as c:
            return dict(now=self.clock(),mode='real',killed=c.execute(select(control.c.killed)).scalar_one())

    def recent_events(self,limit=20):
        with self.db.connect() as c:
            return [dict(row) for row in c.execute(select(audit).order_by(audit.c.created.desc()).limit(limit)).mappings()]

    def configure(self, revision, config, actor):
        validated=OperatorConfig.model_validate(config).model_dump(mode='json')
        with self.transaction() as c:
            self.lock(c)
            row=c.execute(select(operator_config)).mappings().first()
            if revision!=(row['revision'] if row else 0):
                raise ConfigConflict('Settings changed in another session. Reload the saved settings before saving.')
            c.execute(operator_config.delete())
            c.execute(insert(operator_config).values(id='singleton',revision=revision+1,payload=json.dumps(validated)))
            # Configuration edits never arm trading or clear an emergency stop.
            c.execute(update(control).values(killed=True))
            self.log(c,'operator_settings_changed',dict(revision=revision+1,config=validated),actor)
        return dict(revision=revision+1,config=validated)

    def read_mode(self,actor):
        with self.transaction() as c:
            self.lock(c)
            c.execute(update(control).values(killed=True))
            self.log(c,'operating_mode_changed',dict(mode='read'),actor)

    def lock(self, c):
        # Serialize all writers across processes, including timer/report races.
        if self.db.dialect.name == 'sqlite':
            c.exec_driver_sql('UPDATE router_control SET killed=killed WHERE id=\'singleton\'')
        return c.execute(select(control).with_for_update()).mappings().one()['killed']

    def log(self, c, event, payload, actor):
        c.execute(insert(audit).values(id=uuid.uuid4().hex, created=self.clock(), actor=actor,
                                      event=event, payload=json.dumps(payload, default=str)))

    def set_rule(self, symbol, rule, actor='operator', account='*', group='*', original_id=None):
        symbol,account,group=symbol.strip(),account.strip(),group.strip()
        if not account or not group or len(account)>20 or len(group)>255:
            raise ValueError('Specify an account or group, or explicitly use * for all')
        if account!='*':
            if not account.isascii() or not account.isdigit() or int(account)<=0:
                raise ValueError('Account login must be a positive integer')
            account=str(int(account))
        if group!='*' and any(char in group for char in '*?'):
            raise ValueError('Use an exact MT5 group name; group masks are not supported')
        r = {**DEFAULT_RULE, **rule}
        a, limit = decimal(r['a_percent']), decimal(r['max_unhedged'])
        if not 0 <= a <= 100 or limit <= 0 or r['mode'] not in ('fixed', 'random', 'adaptive', 'immediate'):
            raise ValueError('Invalid allocation, risk threshold or delay mode')
        for key in ('minimum', 'maximum', 'fixed'):
            if not isinstance(r[key], int) or not 0 <= r[key] <= 604800:
                raise ValueError('Delays must be integer seconds from 0 to 604800')
        if r['minimum'] > r['maximum'] or not symbol.strip():
            raise ValueError('Invalid symbol or delay boundaries')
        r['a_percent'], r['max_unhedged'] = str(a), str(limit)
        key = json.dumps([symbol, account, group])
        with self.transaction() as c:
            self.lock(c)
            previous=None
            if original_id is not None:
                previous=c.execute(select(rules).where(rules.c.id==original_id)).mappings().first()
                if previous is None:
                    raise ValueError('This rule no longer exists. Reload the rules before editing.')
                if original_id!=key and c.execute(select(rules.c.id).where(rules.c.id==key)).first():
                    raise ValueError('A rule already exists for that symbol and account/group. Edit that rule or choose another target.')
                c.execute(rules.delete().where(rules.c.id==original_id))
            c.execute(rules.delete().where(rules.c.id == key))
            c.execute(insert(rules).values(id=key, symbol=symbol, account=account, group_name=group, payload=json.dumps(r)))
            self.log(c, 'rule_changed', dict(symbol=symbol, account=account, group=group, rule=r,
                previous_target=dict(symbol=previous['symbol'],account=previous['account'],group=previous['group_name']) if previous else None), actor)
        return key

    def rule(self, c, symbol, account='*', group='*'):
        rows = c.execute(select(rules).where(rules.c.symbol == symbol)).mappings().all()
        matches = [r for r in rows if r['account'] in ('*', account) and r['group_name'] in ('*', group)]
        if not matches:
            raise ValueError('Configure a symbol rule before accepting executions')
        chosen = max(matches, key=lambda r: (r['account'] != '*', r['group_name'] != '*'))
        return json.loads(chosen['payload'])

    def ingest(self, event, actor='mt5-deal-feed'):
        """Signed confirmed deal deltas; ID namespaced by source/server by caller."""
        volume = decimal(event['volume'])
        if not volume or not all(str(event[k]).strip() for k in ('id', 'position', 'symbol', 'account')):
            raise ValueError('Nonzero volume and execution identity required')
        when = float(event.get('executed_at', self.clock()))
        if not 0 < when <= self.clock() + 5:
            raise ValueError('Invalid execution time')
        event = {**event, 'volume': str(volume), 'executed_at': when, 'group': event.get('group', '*')}
        with self.transaction() as c:
            self.lock(c)
            old = c.execute(select(deals).where(deals.c.id == event['id'])).mappings().first()
            if old:
                prior = json.loads(old['payload'])
                if any(prior[k] != event[k] for k in ('position', 'symbol', 'account', 'volume', 'group')):
                    raise ValueError('Execution ID reused with different content')
                return False
            rule = self.rule(c, event['symbol'], event['account'], event['group'])
            p = c.execute(select(positions).where(positions.c.id == event['position'])).mappings().first()
            if p and any(p[k] != event[v] for k, v in [('symbol','symbol'), ('account','account'), ('group_name','group')]):
                raise ValueError('Position identity changed')
            net = (p['volume'] if p else D(0)) + volume
            delay = rule['fixed']
            if rule['mode'] in ('random', 'adaptive'):
                delay = rule['minimum'] + secrets.randbelow(rule['maximum'] - rule['minimum'] + 1)
            if rule['mode'] == 'immediate':
                delay = 0
            # Increases must not postpone an existing countdown. Flat -> new cycle.
            due = min(p['due'], when + delay) if p and p['volume'] else when + delay
            values = dict(id=event['position'], symbol=event['symbol'], account=event['account'],
                          group_name=event['group'], volume=net,
                          a_percent=p['a_percent'] if p and p['volume'] else decimal(rule['a_percent']), due=due)
            c.execute(positions.delete().where(positions.c.id == event['position']))
            c.execute(insert(positions).values(**values))
            c.execute(insert(deals).values(id=event['id'], payload=json.dumps(event)))
            self.log(c, 'confirmed_deal', dict(event=event, selected_delay=delay, due=due, net=net), actor)
        return True

    def kill(self, enabled, actor):
        with self.transaction() as c:
            self.lock(c)
            c.execute(update(control).values(killed=enabled))
            self.log(c, 'kill_switch', {'enabled': enabled}, actor)

    def emergency(self, symbol, actor):
        with self.transaction() as c:
            self.lock(c)
            c.execute(update(positions).where(positions.c.symbol == symbol).values(due=self.clock()))
            self.log(c, 'immediate_override', {'symbol': symbol}, actor)

    def retry_rejected(self, request_id, actor):
        with self.transaction() as c:
            self.lock(c)
            row = c.execute(select(requests).where(requests.c.id == request_id)).mappings().first()
            if not row or row['status'] != 'rejected':
                raise ValueError('Only a definitively rejected request can be retried')
            c.execute(update(requests).where(requests.c.id == request_id).values(status='canceled'))
            self.log(c, 'operator_retry_authorized', {'request_id': request_id}, actor)

    def reconcile(self, symbol, observed_client, observed_lp, actor='reconciliation'):
        """Compare externally supplied authoritative NET lots; halt on mismatch.

        Does not claim to fetch a live MT5/LP position snapshot. Caller must provide
        a common snapshot boundary and translate verified contract specifications.
        """
        observed_client, observed_lp = decimal(observed_client), decimal(observed_lp)
        with self.transaction() as c:
            self.lock(c)
            client = sum(c.execute(select(positions.c.volume).where(positions.c.symbol == symbol)).scalars(), D(0))
            lp = sum(c.execute(select(requests.c.filled).where(requests.c.symbol == symbol)).scalars(), D(0))
            matched = client == observed_client and lp == observed_lp
            if not matched:
                c.execute(update(control).values(killed=True))
            self.log(c, 'reconciliation', dict(symbol=symbol, matched=matched, client=client,
                     lp=lp, observed_client=observed_client, observed_lp=observed_lp), actor)
            return matched

    def report(self, request_id, execution_id, volume, status='filled', actor='lp-execution-feed'):
        with self.transaction() as c:
            self.lock(c)
            self._report(c, request_id, execution_id, decimal(volume), status, actor)

    def _report(self, c, request_id, execution_id, volume, status, actor):
        if status not in ('filled', 'partial', 'rejected', 'canceled'):
            raise ValueError('Invalid report status')
        previous = c.execute(select(executions).where(executions.c.id == execution_id)).mappings().first()
        if previous:
            if previous['request_id'] != request_id or previous['volume'] != volume:
                raise ValueError('Execution report identity conflict')
            return
        r = c.execute(select(requests).where(requests.c.id == request_id)).mappings().one()
        remaining = r['volume'] - r['filled']
        if r['status'] not in ('submitted', 'partial'):
            raise ValueError('Request is terminal')
        if volume and (volume * remaining <= 0 or abs(volume) > abs(remaining)):
            raise ValueError('Fill exceeds remaining order or has wrong side')
        filled = r['filled'] + volume
        if status == 'filled' and filled != r['volume']:
            raise ValueError('Filled report must account for full requested volume')
        if status == 'partial' and (not volume or filled == r['volume']):
            raise ValueError('Partial report must leave remaining volume')
        c.execute(insert(executions).values(id=execution_id, request_id=request_id, volume=volume, created=self.clock()))
        c.execute(update(requests).where(requests.c.id == request_id).values(filled=filled, status=status))
        self.log(c, 'execution_report', dict(request_id=request_id, execution_id=execution_id, volume=volume, status=status), actor)

    def tick(self):
        raise RuntimeError('Live execution transport is not verified. No hedge requests were submitted.')

    def plan_requests(self):
        """Reserved outbox planning; not dispatched until connector certification."""
        with self.transaction() as c:
            if self.lock(c):
                return
            ps = c.execute(select(positions)).mappings().all()
            rs = c.execute(select(requests)).mappings().all()
            for symbol in sorted({p['symbol'] for p in ps}):
                rows = [p for p in ps if p['symbol'] == symbol]
                history = [r for r in rs if r['symbol'] == symbol]
                actual = sum((r['filled'] for r in history), D(0))
                # Never stack another request while partial/unknown work is outstanding.
                if any(r['status'] in ('awaiting_transport', 'submitted', 'partial') for r in history):
                    continue
                client = sum((p['volume'] for p in rows), D(0))
                limits = [decimal(self.rule(c, symbol, p['account'], p['group_name'])['max_unhedged']) for p in rows]
                breach = abs(client - actual) > min(limits)
                target = sum((p['volume'] * (D(1) if breach or p['due'] <= self.clock() else p['a_percent']/100) for p in rows), D(0))
                delta = (target - actual).quantize(D('.00000001'))
                if not delta:
                    continue
                # A rejection requires explicit operator retry, avoiding unbounded retry storms.
                if any(r['status'] == 'rejected' for r in history):
                    continue
                identity = uuid.uuid4().hex
                mapping = json.dumps([dict(position=p['id'], volume=str(p['volume']), due=p['due']) for p in rows])
                c.execute(insert(requests).values(id=identity, symbol=symbol, volume=delta, filled=0,
                                                 status='awaiting_transport', created=self.clock(), mapping=mapping))
                self.log(c, 'hedge_planned', dict(id=identity, symbol=symbol, volume=delta,
                                                             reason='risk' if breach else 'allocation_or_timer', mapping=json.loads(mapping)), 'engine')

    def publish_mt5(self, rows, stamp):
        with self.transaction() as c:
            self.lock(c)
            c.execute(monitored.delete())
            if rows:
                c.execute(insert(monitored), [dict(id=p['id'],payload=json.dumps(p),observed_at=stamp) for p in rows])

    def snapshot(self):
        with self.db.connect() as c:
            result = {'mode': 'LIVE', 'production_enabled': False,
                      'killed': c.execute(select(control.c.killed)).scalar_one(), 'now': self.clock()}
            for name, table in [('positions', positions), ('requests', requests), ('rules', rules), ('audit', audit)]:
                query = select(table)
                if name == 'audit':
                    query = query.order_by(audit.c.created.desc()).limit(200)
                result[name] = [dict(r) for r in c.execute(query).mappings()]
            result['symbols'] = []
            for symbol in sorted({p['symbol'] for p in result['positions']}):
                ps = [p for p in result['positions'] if p['symbol'] == symbol]
                client = sum((p['volume'] for p in ps), D(0))
                lp = sum((r['filled'] for r in result['requests'] if r['symbol'] == symbol), D(0))
                a = sum((p['volume'] * p['a_percent']/100 for p in ps), D(0))
                result['symbols'].append(dict(symbol=symbol, client=client, a_book=a, b_book=client-a,
                                              lp=lp, unhedged=client-lp,
                                              pending=sum(1 for p in ps if p['volume'] and p['due'] > self.clock())))
            live = c.execute(select(monitored)).mappings().all()
            result['positions'] = [dict(json.loads(row['payload']),observed_at=row['observed_at']) for row in live]
            result['symbols'] = []
            for symbol in sorted({p['symbol'] for p in result['positions']}):
                ps = [p for p in result['positions'] if p['symbol']==symbol]
                client = sum((D(p['volume']) for p in ps), D(0))
                result['symbols'].append(dict(symbol=symbol,client=client,lp=None,unhedged=None,
                                              positions=len(ps),pending=None))
            return json.loads(json.dumps(result, default=str))
