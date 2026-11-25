"""Read-only provider/symbol directory from credential-free SDK config projections."""
import threading
import time
import uuid


def rows(value,section):
    if isinstance(value,list):return [row for row in value if isinstance(row,dict)]
    if isinstance(value,dict):
        if section in value:return rows(value[section],section)
        if 'key' in value or 'settings' in value:return [value]
    return []


def identity(record):
    key=record.get('key') or {};settings=record.get('settings') or {}
    return str(key.get('id') or settings.get('name') or record.get('name') or '')


def normalize(responses):
    directory={}
    def add(provider,symbol=''):
        if isinstance(provider,str) and provider:
            directory.setdefault(provider,set())
            if isinstance(symbol,str) and symbol:directory[provider].add(symbol)
    def sources(node):
        if isinstance(node,list):
            for row in node:sources(row)
        elif isinstance(node,dict):
            key=node.get('key') or {};settings=node.get('settings') or {}
            provider=key.get('provider') or settings.get('provider') or node.get('provider')
            if provider:add(provider,key.get('id') or settings.get('name') or node.get('provider_symbol') or node.get('symbol') or '')
            for value in node.values():
                if isinstance(value,(dict,list)):sources(value)
    for scope,response in responses.items():
        if not response.get('ok'):continue
        config=response.get('config')
        if scope=='providers':
            for record in rows(config,'providers'):
                provider=identity(record);add(provider)
                settings=record.get('settings') or {}
                for symbol in rows(record.get('symbols',settings.get('symbols',[])),'symbols'):
                    add(provider,identity(symbol))
        sources(config)
    return directory


class HubCatalog:
    def __init__(self,bridge,clock=time.monotonic):
        self.bridge=bridge;self.clock=clock;self.lock=threading.Lock();self.pending={};self.pending_lock=threading.Lock()
        self.cache={};self.updated=None;self.generation=None

    def receive(self,event):
        with self.pending_lock:
            pending=self.pending.get(event.get('request_id'))
            if pending is None:return
            pending['responses'][event.get('scope')]=event
            if all(scope in pending['responses'] for scope in ('providers','symbols')):pending['done'].set()

    def invalidate(self):
        with self.pending_lock:
            for request in self.pending.values():request['done'].set()
        self.updated=None

    def directory(self):
        if self.bridge.state()['status']!='connected':raise ValueError('Connect Bridge first')
        with self.lock:
            generation=self.bridge.proc
            if self.updated is not None and self.generation is generation and self.clock()-self.updated<60:return self.cache
            request_id=uuid.uuid4().hex;request=dict(done=threading.Event(),responses={})
            with self.pending_lock:self.pending[request_id]=request
            try:
                self.bridge._send(dict(type='catalog',request_id=request_id))
                if not request['done'].wait(10):raise ValueError('Bridge directory request timed out')
                responses=request['responses']
                if not responses or not any(r.get('ok') for r in responses.values()):raise ValueError('Bridge directory unavailable. Check API configuration access.')
                directory=normalize(responses)
                if self.bridge.proc is not generation or self.bridge.state()['status']!='connected':raise ValueError('Bridge reconnected. Retry selection.')
                self.cache=directory;self.updated=self.clock();self.generation=generation
                return directory
            finally:
                with self.pending_lock:self.pending.pop(request_id,None)

    def options(self,kind,provider='',query='',limit=50):
        directory=self.directory()
        values=directory.keys() if kind=='providers' else directory.get(provider,set())
        terms=query.casefold().split();matched=sorted((value for value in values if all(term in value.casefold() for term in terms)),key=str.casefold)
        return dict(items=[dict(value=value,label=value,detail='') for value in matched[:limit]],matched=len(matched),total=len(values),has_more=len(matched)>limit,updated_at=time.time(),error=None,connection='connected')
