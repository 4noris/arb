"""Live MT5 monitoring and manual FXCubic SDK connection configuration."""
import asyncio
import json
import os
import secrets
import time
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from router.log_view import project_event, RuntimeLogs
from router.engine import Engine, ConfigConflict
from router.operator_config import ConfigInput, ModeInput, readiness
from router.connections import ConnectionSettings, ROOT, parse_bridge_endpoint
from router.mt5_bridge import MT5Bridge
from router.bridge_live import BridgeLive
from router.synthetic import SyntheticInput, load_registry, save_registry
from router.feeder import export_ticks

(ROOT/'data').mkdir(exist_ok=True)
engine = Engine(os.getenv('ROUTER_DATABASE_URL', 'sqlite:///'+str(ROOT/'data'/'router-live.db')))
settings = ConnectionSettings(os.getenv('ROUTER_CONNECTIONS_PATH',str(ROOT/'config'/'router-connections.json')))
bridge = BridgeLive(settings)
mt5 = MT5Bridge(settings, bridge.book)
mt5.hub_connected=lambda: bridge.state()['status']=='connected'
bridge.add_listener(mt5.offer)
runtime_logs=RuntimeLogs()


async def monitor_logs():
    while True:
        connections={'mt5':mt5.state(),'bridge':bridge.state()}
        runtime_logs.observe(connections,bridge.book.snapshot(connections['bridge']['status']=='connected'),mt5.publisher_state(),time.time())
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app):
    mt5.start()
    bridge.start()
    monitor=asyncio.create_task(monitor_logs())
    try:yield
    finally:
        monitor.cancel()
        try:await monitor
        except asyncio.CancelledError:pass
    await asyncio.to_thread(mt5.stop)
    await asyncio.to_thread(bridge.stop)


app = FastAPI(title='MT5 Synthetic Bridge', lifespan=lifespan)
local_sessions = {}


def attach_local_session(response,request):
    now=time.time()
    for session in list(local_sessions):
        if local_sessions[session]<=now:local_sessions.pop(session,None)
    session=secrets.token_urlsafe(32)
    local_sessions[session]=now+8*3600
    response.set_cookie('router_local_session',session,httponly=True,samesite='strict',secure=request.url.scheme=='https',max_age=8*3600)
    return response


def direct_local(connection):
    """Only the direct loopback app, never a proxy or a rebound hostname."""
    return (os.getenv('ROUTER_LOCAL_AUTO_CONNECT','1')=='1'
            and connection.client is not None
            and connection.client.host in ('127.0.0.1','::1')
            and connection.url.hostname in ('127.0.0.1','localhost','::1')
            and not any(h in connection.headers for h in ('forwarded','x-forwarded-for','x-forwarded-host','x-real-ip'))
            and connection.headers.get('sec-fetch-site') not in ('cross-site',))


def same_origin(connection):
    scheme='https' if connection.url.scheme in ('https','wss') else 'http'
    origin=connection.headers.get('origin')
    return not origin or origin==f"{scheme}://{connection.headers.get('host')}"


def role(headers, connection=None):
    token = headers.get('authorization', '').removeprefix('Bearer ')
    for env, name in [('ROUTER_OPERATOR_TOKEN','operator'),('ROUTER_VIEWER_TOKEN','viewer')]:
        expected = os.getenv(env)
        if expected and secrets.compare_digest(expected, token):
            return name
    if not token and connection is not None and direct_local(connection) and same_origin(connection):
        session=connection.cookies.get('router_local_session','')
        if local_sessions.get(session,0)>time.time():
            return 'operator'
    raise HTTPException(401, 'Access key required')


def viewer(request: Request):
    return role(request.headers,request)


def operator(request: Request):
    actor = viewer(request)
    if actor != 'operator':
        raise HTTPException(403,'Operator access required')
    if request.headers.get('origin') and request.headers['origin'] != str(request.base_url).rstrip('/'):
        raise HTTPException(403,'Cross-origin mutation refused')
    return actor


@app.middleware('http')
async def no_cache(request, call_next):
    response = await call_next(request)
    response.headers['Cache-Control'] = 'no-store'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    return response


@app.exception_handler(ValueError)
async def validation_error(request,error):
    return JSONResponse(status_code=422, content={'detail':str(error)})


def snapshot(actor):
    data=engine.bridge_snapshot()
    connections={'mt5':mt5.state(),'bridge':bridge.state()}
    market=bridge.market_state()
    public=settings.public()
    return {**data,'access_role':actor,'connections':connections,'settings':{kind:public.get(kind,{}) for kind in ('mt5','bridge')},
            'synthetics':bridge.book.snapshot(connections['bridge']['status']=='connected'),
            'publishing':mt5.publisher_state(),
            'capabilities':{'mt5_symbol_creation':False,'mt5_client_subscription_events':False,'live_execution':False},
            'trading':readiness(engine.configuration(),connections,market,data['killed']),
            'execution_ready':False,'execution_status':'unavailable',
            'execution_reason':'Bridge execution reports, LP reconciliation and symbol contract mapping are not verified. No live hedge transport is enabled.',
            'scheduler':'blocked','error':None}


@app.get('/api/state')
def state(actor=Depends(viewer)):
    return snapshot(actor)


@app.get('/api/feeder/ticks')
def feeder_ticks(request:Request):
    # A dedicated local credential avoids sharing operator authority with the feeder.
    expected=os.getenv('ROUTER_FEEDER_TOKEN','')
    supplied=request.headers.get('authorization','').removeprefix('Bearer ')
    if not direct_local(request) or not same_origin(request) or not expected or not secrets.compare_digest(expected,supplied):
        raise HTTPException(401,'Feeder access required')
    if mt5.transport!='native':
        raise HTTPException(409,'Native transport is not selected')
    if mt5.state()['status']!='connected':
        raise HTTPException(503,'MT5 metadata and clock unavailable')
    try:
        return {'ticks':export_ticks(bridge.book,mt5,bridge.state()['status']=='connected')}
    except RuntimeError:
        raise HTTPException(503,'MT5 clock unavailable')


@app.get('/api/audit')
def recent_events(limit:int=Query(20,ge=1,le=100),actor=Depends(viewer)):
    return {'events':engine.recent_events(limit)}


@app.get('/api/logs')
def logs(limit:int=Query(100,ge=1,le=200),actor=Depends(viewer)):
    events=[project_event(row) for row in engine.recent_events(limit)]+runtime_logs.recent()
    return {'events':sorted(events,key=lambda row:row['time'],reverse=True)[:limit]}


@app.get('/api/operator/settings')
def get_operator_settings(actor=Depends(viewer)):
    return engine.configuration()


@app.post('/api/synthetics')
def configure_synthetics(item:SyntheticInput,actor=Depends(operator)):
    previous={d['name']:d for d in load_registry(settings)['definitions']}
    mt5.validate_symbols([d.name for d in item.definitions
                          if d.name not in previous or d.publish_to_mt5])
    changed=[d for d in item.definitions if d.subscribed and
             (d.name not in previous or not previous[d.name]['subscribed'] or
              d.publish_to_mt5 and not previous[d.name]['publish_to_mt5'] or
              any(getattr(d,side).model_dump()!=previous[d.name][side] for side in ('bid','ask')))]
    if changed:
        directory=bridge.catalog.directory()
        for definition in changed:
            for side in (definition.bid,definition.ask):
                if side.symbol not in directory.get(side.provider,set()):
                    raise ValueError('Select a Bridge provider and its symbol')
    try:
        result=save_registry(settings,item)
    except ValueError as error:
        raise HTTPException(409,str(error))
    engine.read_mode(actor)
    audit_change('synthetic_mappings_changed',result,actor)
    # Persist first. An unknown subscription-send outcome never rolls back the saved mapping.
    try:
        bridge.refresh_subscriptions()
    except (OSError,ValueError):
        bridge.settings_changed()
    return result


@app.post('/api/operator/settings')
def save_operator_settings(item:ConfigInput,actor=Depends(operator)):
    try:
        return engine.configure(item.revision,item.config.model_dump(mode='json'),actor)
    except ConfigConflict as error:
        raise HTTPException(409,str(error))


@app.post('/api/operator/mode')
def operating_mode(item:ModeInput,actor=Depends(operator)):
    if item.mode=='read':
        engine.read_mode(actor)
        return {'mode':'read','execution_ready':False}
    current=snapshot(actor)['trading']
    audit_change('trade_mode_refused',{'blockers':current['blockers']},actor)
    raise HTTPException(409,'Trade mode remains disabled: '+ '; '.join(current['blockers']))


@app.get('/api/mt5/options')
def mt5_options(kind:Literal['accounts','groups','symbols'],q:str=Query('',max_length=255),
                limit:int=Query(50,ge=1,le=100),actor=Depends(viewer)):
    return mt5.options(kind,q,limit)


@app.get('/api/bridge/options')
def bridge_options(kind:Literal['providers','symbols'],provider:str=Query('',max_length=100),
                   q:str=Query('',max_length=255),limit:int=Query(50,ge=1,le=100),actor=Depends(viewer)):
    return bridge.catalog.options(kind,provider,q,limit)


@app.get('/api/mt5/tick')
def mt5_tick(symbol:str=Query(...,max_length=100),actor=Depends(viewer)):
    if symbol not in bridge.book.definitions:raise ValueError('Select a configured symbol')
    return mt5.last_tick(symbol)


@app.get('/api/access')
def access(request:Request):
    try:
        actor=role(request.headers,request)
        return {'connected':True,'role':actor}
    except HTTPException:
        if direct_local(request) and same_origin(request) and not request.headers.get('authorization'):
            return attach_local_session(JSONResponse({'connected':True,'role':'operator'}),request)
        return {'connected':False}


@app.get('/health')
def service_health():
    lag=time.monotonic()-mt5.last_progress
    healthy=mt5.thread is not None and mt5.thread.is_alive() and lag<120
    healthy=healthy and bridge.thread is not None and bridge.thread.is_alive()
    return JSONResponse({'status':'healthy' if healthy else 'unhealthy'},status_code=200 if healthy else 503)


class RuleInput(BaseModel):
    original_id:str|None=Field(default=None,max_length=2000)
    symbol:str=Field(min_length=1,max_length=100)
    account:str='*'
    group:str='*'
    a_percent:str='40'
    mode:str='fixed'
    minimum:int=60
    maximum:int=300
    fixed:int=300
    max_unhedged:str='100'


@app.post('/api/rules')
def save_rule(item:RuleInput,actor=Depends(operator)):
    raise HTTPException(410,'Allocation routing was removed. Configure synthetic symbol leg mappings instead.')


class SwitchInput(BaseModel):
    enabled:bool


@app.post('/api/kill')
def kill(item:SwitchInput,actor=Depends(operator)):
    engine.kill(item.enabled,actor)
    return {'killed':item.enabled,'execution_ready':False}


@app.post('/api/emergency/{symbol}')
def emergency(symbol:str,actor=Depends(operator)):
    raise HTTPException(409,'Cannot submit a hedge: verified LP execution transport and reconciliation are unavailable')


class MT5Settings(BaseModel):
    server:str=Field(min_length=1,max_length=255)
    login:int=Field(gt=0)
    password:str=Field(default='',max_length=512)


class BridgeSettings(BaseModel):
    endpoint:str=Field(default='',max_length=300)
    server:str=Field(default='',max_length=255)
    port:int|None=Field(default=None,ge=1,le=65535)
    username:str=Field(default='',max_length=255)
    password:str=Field(default='',max_length=512)


class MarketSettings(BaseModel):
    symbol:Literal['XAUFUT']='XAUFUT'
    spot_provider:str=Field(default='',max_length=100)
    spot_symbol:str=Field(default='',max_length=100)
    future_provider:str=Field(default='',max_length=100)
    future_symbol:str=Field(default='',max_length=100)
    max_age_ms:int=Field(default=2000,ge=100,le=60000)
    tolerance:str=Field(default='0.01',max_length=30)


@app.post('/api/market/settings')
def configure_market(item:MarketSettings,actor=Depends(operator)):
    from decimal import Decimal, InvalidOperation
    try:
        tolerance=Decimal(item.tolerance)
        if not tolerance.is_finite() or tolerance<0:raise ValueError('Tolerance must be finite and nonnegative')
    except InvalidOperation:
        raise ValueError('Tolerance must be a decimal number')
    values=item.model_dump()
    for key in ('spot_provider','spot_symbol','future_provider','future_symbol'):
        values[key]=values[key].strip()
    if bool(values['spot_provider'])!=bool(values['spot_symbol']) or bool(values['future_provider'])!=bool(values['future_symbol']):
        raise ValueError('Enter both a provider and symbol for each source')
    if values['spot_provider'] and values['spot_provider']==values['future_provider']:
        raise ValueError('Spot and futures must use different LP providers')
    settings.save('market',values)
    bridge.settings_changed()
    audit_change('market_sources_changed',values,actor)
    return {'saved':True,'execution_ready':False}


def audit_change(event,payload,actor):
    with engine.transaction() as c:
        engine.lock(c)
        engine.log(c,event,payload,actor)


@app.post('/api/connections/mt5')
def configure_mt5(item:MT5Settings,actor=Depends(operator)):
    if not item.password and not settings.public().get('mt5',{}).get('password_saved'):
        raise ValueError('Enter the MT5 manager password')
    settings.save('mt5',{'server':item.server.strip(),'login':item.login},item.password)
    audit_change('mt5_settings_changed',{'server':item.server,'login':item.login},actor)
    mt5.request_reconnect()
    return {'saved':True,'status':'reconnecting'}


@app.post('/api/connections/mt5/reconnect')
def reconnect_mt5(actor=Depends(operator)):
    mt5.request_reconnect()
    return {'status':'reconnecting'}


@app.post('/api/connections/bridge')
def configure_bridge(item:BridgeSettings,actor=Depends(operator)):
    host,port=parse_bridge_endpoint(item.endpoint) if item.endpoint else (item.server.strip(),item.port)
    if '://' in host or '/' in host or ':' in host:
        raise ValueError('Enter only the API hostname or IP address, and enter its API port separately')
    settings.save('bridge',{'server':host,'port':port,'username':item.username.strip(),'auto_connect':True},item.password)
    bridge.settings_changed()
    audit_change('bridge_settings_changed',{'server':host,'port':port,'username':item.username},actor)
    return {'saved':True,'status':'connecting' if host and port else 'not_configured'}


@app.post('/api/connections/bridge/connect')
def connect_bridge(actor=Depends(operator)):
    bridge.connect()
    audit_change('bridge_connection_requested',{},actor)
    return {'status':'connecting'}


@app.post('/api/connections/bridge/disconnect')
def disconnect_bridge(actor=Depends(operator)):
    bridge.disconnect()
    audit_change('bridge_disconnected',{},actor)
    return {'status':'paused'}


@app.websocket('/ws')
async def websocket(ws:WebSocket):
    await ws.accept()
    loop=asyncio.get_running_loop()
    changed=asyncio.Event()
    signal_lock=threading.Lock()
    scheduled=False
    def quote_changed():
        nonlocal scheduled
        with signal_lock:
            if scheduled:return
            scheduled=True
        try:loop.call_soon_threadsafe(changed.set)
        except RuntimeError:pass
    try:
        hello=json.loads(await asyncio.wait_for(ws.receive_text(),timeout=5))
        actor=role({'authorization':'Bearer '+str(hello.get('token',''))},ws)
        bridge.add_listener(quote_changed)
        next_state=0
        last_quote_states={}
        last_config_revision=None
        while True:
            now=time.monotonic()
            if now>=next_state:
                full=await asyncio.to_thread(snapshot,actor)
                revision=full['trading']['revision']
                if revision==last_config_revision:
                    full['trading'].pop('config',None)
                last_config_revision=revision
                last_quote_states={r['name']:(r['sequence'],r['reason'],r['can_publish'],r['expected']['bid'],r['expected']['ask']) for r in full['synthetics']['symbols']}
                await asyncio.wait_for(ws.send_json(full),timeout=5)
                next_state=now+1
            try:
                await asyncio.wait_for(changed.wait(),timeout=max(.001,min(.1,next_state-time.monotonic())))
            except asyncio.TimeoutError:
                pass
            # Send immediately on quotes; bounded idle checks also invalidate expired prices.
            # Each client reads the latest cache after send, never queues historical ticks.
            changed.clear()
            with signal_lock:scheduled=False
            latest=bridge.book.snapshot(bridge.state()['status']=='connected')
            updates=[{key:value for key,value in row.items() if key!='definition'}
                     for row in latest['symbols'] if last_quote_states.get(row['name'])!=(row['sequence'],row['reason'],row['can_publish'],row['expected']['bid'],row['expected']['ask'])]
            last_quote_states={r['name']:(r['sequence'],r['reason'],r['can_publish'],r['expected']['bid'],r['expected']['ask']) for r in latest['symbols']}
            if updates:
                await asyncio.wait_for(ws.send_json({'type':'quotes','revision':latest['revision'],'updates':updates}),timeout=5)
    except (HTTPException,ValueError,asyncio.TimeoutError):
        await ws.close(code=1008)
    except WebSocketDisconnect:
        pass
    finally:
        bridge.remove_listener(quote_changed)


@app.get('/')
def index(request:Request):
    path=ROOT/'router'/'web'/'dist'/'index.html'
    if not path.exists():
        raise HTTPException(503,'Build the dashboard first')
    response=FileResponse(path)
    if direct_local(request) and same_origin(request):
        attach_local_session(response,request)
    return response


app.mount('/assets',StaticFiles(directory=ROOT/'router'/'web'/'dist'/'assets',check_dir=False),name='assets')
