"""Live MT5 monitoring and manual FXCubic SDK connection configuration."""
import asyncio
import json
import logging
import os
import secrets
import time
import threading
import hashlib
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import FileResponse, JSONResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, ValidationError

from router.log_view import project_event, RuntimeLogs
from router.engine import Engine, ConfigConflict
from router.operator_config import ConfigInput, ModeInput, readiness
from router.connections import ConnectionSettings, ROOT, parse_bridge_endpoint
from router.mt5_bridge import MT5Bridge
from router.bridge_live import BridgeLive
from router.synthetic import SyntheticInput, load_registry, save_registry
from router.feeder import export_ticks
from router.execution_queue import ExecutionQueue,PositionBusy
from router.dual_trade import DualTradeDispatcher, TradePair, TradeLeg,TradeBatch,SingleClose,CloseBatch
from router.mt5_trading import MT5TradeTransport
from router.execution_metadata import ExecutionMetadata
from router.pair_recovery import PairRecovery
from router.recovery_policy import RecoveryPolicy
from router.residual_close_recovery import ResidualCloseRecovery
from router.close_reconciliation import CloseReconciler
from router.position_sources import PositionSources
from router.resource_usage import ResourceMonitor
from router.hedge_pnl import HedgePnLMonitor
from router.arbitrage import ArbitrageEngine,ArbitrageInput,ArbitrageJournal
from router.arbitrage_risk import ArbitrageRiskMonitor
from router.mt5_directory import MT5Directory

(ROOT/'data').mkdir(exist_ok=True)
engine = Engine(os.getenv('ROUTER_DATABASE_URL', 'sqlite:///'+str(ROOT/'data'/'router-live.db')))
settings = ConnectionSettings(os.getenv('ROUTER_CONNECTIONS_PATH',str(ROOT/'config'/'router-connections.json')))
bridge = BridgeLive(settings)
mt5 = MT5Bridge(settings, bridge.book)
mt5.hub_connected=lambda: bridge.state()['status']=='connected'
bridge.add_listener(mt5.offer)
runtime_logs=RuntimeLogs()
execution_metadata=ExecutionMetadata(settings)
trading_connections={name:MT5TradeTransport(settings,name,metadata_source=execution_metadata.get) for name in ('mt5-1','mt5-2')}
manual_enabled_revision=None
manual_generation=0
manual_trade_tasks=set()
manual_control_lock=asyncio.Lock()
hedge_pnl=HedgePnLMonitor(settings)
hedge_pnl.keep_warm=lambda:manual_enabled_revision is not None
execution_metadata.keep_warm=lambda:manual_enabled_revision is not None or bool(hedge_pnl.listeners)
account_directory=MT5Directory(settings)


class ManualTradeSettings(BaseModel):
    revision: int = Field(ge=0)
    legs: tuple[TradeLeg, TradeLeg]
    execution_mode: Literal['normal','bridge'] = 'normal'
    recovery_policy: RecoveryPolicy | None = None


def disarm_manual_trade():
    global manual_enabled_revision,manual_generation
    manual_enabled_revision=None
    manual_generation+=1


def manual_trade_state():
    stored=settings.read().get('manual_trade',{})
    execution_mode=stored.get('execution_mode','normal')
    route_ready=execution_mode=='normal'
    connections={name:transport.state() for name,transport in trading_connections.items()}
    connected=all(row['status']=='connected' for row in connections.values())
    killed=engine.bridge_snapshot()['killed']
    enabled=manual_enabled_revision==stored.get('revision',0) and not killed
    blocked=live_trades.unresolved()
    valid=False
    try:
        preset=TradePair(request_id='readiness_check',legs=stored.get('legs',[]))
        valid=[leg.connection for leg in preset.legs]==['mt5-1','mt5-2']
    except ValueError:pass
    return {'revision':stored.get('revision',0),'legs':stored.get('legs',[]),
            'recovery_policy':stored.get('recovery_policy',RecoveryPolicy().model_dump(mode='json')),
            'submitting':bool(manual_trade_tasks),'execution_mode':execution_mode,'bridge_available':False,'route_ready':route_ready,
            'live_ready':route_ready and connected and enabled and valid,'enabled':enabled and valid and route_ready,'connections':connections,'blocked_request':blocked,
            'can_enable':route_ready and connected and valid,'preset_valid':valid,
            'reason':'Bridge LP execution is not verified. Configure a supported Bridge order route; Normal execution will not be used as a fallback.' if not route_ready else
                'Read mode / emergency stop is active. Turn Trade mode on to validate accounts and release the stop.' if killed else
                'Save two valid MT5 accounts and symbols before enabling Trade mode.' if not valid else
                'MT5 trading connections are unavailable.' if not connected else
                'Save your settings, then enable account trading.' if not enabled else 'Ready for live MT5 account orders.'}


def admit_manual_trade(pair):
    state=manual_trade_state()
    if not state['live_ready']:
        raise ValueError(state['reason'])
    if all(leg.position_id for leg in pair.legs):
        if any((leg.connection,leg.account,leg.symbol) not in [(saved['connection'],saved['account'],saved['symbol']) for saved in state['legs']] for leg in pair.legs):
            raise ValueError('Close positions only for the saved accounts and symbols')
        return
    # Size is an order parameter; account/routing/direction/deviation remain pinned
    # to the enabled preset. Native preflight enforces each symbol's volume rules.
    submitted=[leg.model_dump(mode='json',exclude={'lots','order_type','limit_price'}) for leg in pair.legs]
    configured=[{key:value for key,value in leg.items() if key not in ('lots','order_type','limit_price')} for leg in state['legs']]
    if submitted!=configured:
        raise ValueError('Save and enable these trade settings before submitting')


live_trades=DualTradeDispatcher(os.getenv('ROUTER_MANUAL_LIVE_DATABASE',str(ROOT/'data'/'manual-pairs-live.db')),
                              trading_connections,timeout=15,admit=admit_manual_trade,
                              context=lambda:{'server':settings.credentials('mt5').get('server'),
                                  'execution_mode':settings.read().get('manual_trade',{}).get('execution_mode','normal'),'control_generation':manual_generation})
execution_queue=ExecutionQueue(live_trades,lambda:hedge_pnl.wake.set())

def manual_dispatch_allowed():
    stored=settings.read().get('manual_trade',{})
    return (manual_enabled_revision==stored.get('revision',0) and stored.get('execution_mode','normal')=='normal'
            and not engine.bridge_snapshot()['killed'])

for transport in trading_connections.values():
    transport.can_dispatch=manual_dispatch_allowed
    transport.control_version=lambda:manual_generation


def recovery_allowed():
    stored=settings.read().get('manual_trade',{})
    return (manual_enabled_revision==stored.get('revision',0) and stored.get('auto_recovery',True)
            and stored.get('execution_mode','normal')=='normal' and not engine.bridge_snapshot()['killed']
            and all(isinstance(adapter,MT5TradeTransport) for adapter in trading_connections.values()))

def recovery_connection_key():
    # Fence server/login/secret changes using DPAPI ciphertext, never persist a
    # password-derived verifier in the execution journal.
    return hashlib.sha256(json.dumps(settings.read().get('mt5',{}),sort_keys=True).encode()).hexdigest()

recovery_reader=MT5TradeTransport(settings,'recovery-readonly',read_only=True)
def track_recovery_task(task):
    manual_trade_tasks.add(task);task.add_done_callback(manual_trade_tasks.discard)

pair_recovery=PairRecovery(execution_queue,trading_connections,recovery_allowed,recovery_connection_key,inspector=recovery_reader,on_task=track_recovery_task,
    policy=lambda:RecoveryPolicy.model_validate(settings.read().get('manual_trade',{}).get('recovery_policy',{})))
execution_queue.recovery=pair_recovery
close_reconciler=CloseReconciler(lambda:current_execution_queue(),recovery_reader,
    enabled=lambda:all(isinstance(adapter,MT5TradeTransport) for adapter in trading_connections.values()) and bool(settings.read().get('mt5')),
    server=lambda:settings.credentials('mt5').get('server'),
    recover_residual=ResidualCloseRecovery(lambda:current_execution_queue(),recovery_allowed).retry)
resource_monitor=ResourceMonitor()
def current_execution_queue():
    global execution_queue
    if execution_queue.dispatcher is not live_trades:
        execution_queue=ExecutionQueue(live_trades,lambda:hedge_pnl.wake.set())
    return execution_queue

arbitrage_risk=ArbitrageRiskMonitor(settings)
arbitrage=ArbitrageEngine(settings,bridge,
    ArbitrageJournal(os.getenv('ROUTER_ARBITRAGE_DATABASE',str(ROOT/'data'/'arbitrage-live.db'))),
    arbitrage_risk,lambda:engine.bridge_snapshot()['killed'])
bridge.add_price_listener(arbitrage.on_quote)


async def monitor_trading():
    global manual_enabled_revision
    while True:
        # Background RPCs must not queue ahead of validation, sends or confirmation.
        if not live_trades.lock.locked():
            await asyncio.gather(*(transport.heartbeat() for transport in trading_connections.values()))
            if not all(transport.state()['status']=='connected' for transport in trading_connections.values()):
                disarm_manual_trade()
        await asyncio.sleep(5)


async def monitor_logs():
    while True:
        connections={'mt5':mt5.state(),'bridge':bridge.state()}
        runtime_logs.observe(connections,bridge.book.snapshot(connections['bridge']['status']=='connected'),mt5.publisher_state(),time.time())
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app):
    mt5.start()
    bridge.start()
    hedge_pnl.start()
    execution_metadata.start()
    arbitrage_risk.add_listener(lambda:None)
    arbitrage_risk.start()
    monitor=asyncio.create_task(monitor_logs())
    trade_monitor=asyncio.create_task(monitor_trading())
    arbitrage_task=asyncio.create_task(arbitrage.run())
    recovery_task=asyncio.create_task(pair_recovery.run())
    close_reconciliation_task=asyncio.create_task(close_reconciler.run())
    resource_task=asyncio.create_task(resource_monitor.run())
    try:yield
    finally:
        await close_reconciler.stop()
        await pair_recovery.stop()
        for task in (close_reconciliation_task,recovery_task,resource_task):
            task.cancel()
            try:await task
            except asyncio.CancelledError:pass
        monitor.cancel()
        try:await monitor
        except asyncio.CancelledError:pass
        arbitrage.disarm('Service is stopping')
        # Finish an admitted pair before cancelling the strategy loop.
        async with arbitrage.operation:pass
        arbitrage_task.cancel()
        try:await arbitrage_task
        except asyncio.CancelledError:pass
        if current_execution_queue().admissions:
            await asyncio.gather(*list(current_execution_queue().admissions),return_exceptions=True)
        if current_execution_queue().tasks:
            await asyncio.gather(*list(current_execution_queue().tasks.values()),return_exceptions=True)
        if manual_trade_tasks:
            await asyncio.gather(*list(manual_trade_tasks),return_exceptions=True)
        trade_monitor.cancel()
        try:await trade_monitor
        except asyncio.CancelledError:pass
        await asyncio.gather(*(transport.close() for transport in trading_connections.values()))
        await recovery_reader.close()
        await asyncio.to_thread(execution_metadata.stop)
        await asyncio.to_thread(hedge_pnl.stop)
        await asyncio.to_thread(arbitrage_risk.stop)
        await account_directory.close()
    await asyncio.to_thread(mt5.stop)
    await asyncio.to_thread(bridge.stop)


app = FastAPI(title='MT5 Synthetic Bridge', lifespan=lifespan)
local_sessions = {}
login_failures = {}


@app.get('/login',response_class=HTMLResponse)
def login_page():
    return HTMLResponse('''<!doctype html><html><meta name="viewport" content="width=device-width"><title>MT5 Bridge · Sign in</title><style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#101113;color:#eee;font:15px system-ui}form{width:280px;padding:32px;border:1px solid #333;border-radius:12px}h1{font-size:20px;margin:0 0 24px}label{display:block;margin:16px 0 6px}input,button{box-sizing:border-box;width:100%;padding:12px;border-radius:6px;border:1px solid #444;background:#202226;color:inherit}button{margin-top:24px;background:#eee;color:#111;cursor:pointer}#error{color:#ff8585}</style><form method="post" action="/login"><h1>MT5 Bridge</h1><label for="username">Username</label><input id="username" name="username" autocomplete="username" required maxlength="100"><label for="password">Password</label><input id="password" name="password" type="password" autocomplete="current-password" required maxlength="200"><p id="error"></p><button>Sign in</button></form><script>if(location.search.includes('error'))document.getElementById('error').textContent='Invalid username or password';</script></html>''',headers={'Cache-Control':'no-store'})


@app.post('/login')
async def login(request:Request):
    from urllib.parse import parse_qs
    if not same_origin(request):raise HTTPException(403,'Cross-origin login refused')
    if int(request.headers.get('content-length','0'))>2048:raise HTTPException(413,'Login request too large')
    body=await request.body()
    if len(body)>2048:raise HTTPException(413,'Login request too large')
    now=time.monotonic();key=request.client.host if request.client else 'unknown'
    for host,(_,expires) in list(login_failures.items()):
        if expires<=now:login_failures.pop(host,None)
    count,expires=login_failures.get(key,(0,now+60))
    if count>=10:raise HTTPException(429,'Too many login attempts; try again in one minute')
    values=parse_qs(body.decode('utf-8',errors='replace'))
    username=values.get('username',[''])[0];password=values.get('password',[''])[0]
    valid_user=secrets.compare_digest(username.encode(),os.getenv('ROUTER_LOGIN_USER','admin').encode())
    valid_password=secrets.compare_digest(password.encode(),os.getenv('ROUTER_LOGIN_PASSWORD','admin').encode())
    if not (valid_user and valid_password):
        if len(login_failures)<4096 or key in login_failures:login_failures[key]=(count+1,expires)
        return RedirectResponse('/login?error=1',status_code=303)
    login_failures.pop(key,None)
    local_sessions.pop(request.cookies.get('router_local_session',''),None)
    return attach_local_session(RedirectResponse('/',status_code=303),request)


@app.post('/logout')
def logout(request:Request):
    if not same_origin(request):raise HTTPException(403,'Cross-origin logout refused')
    local_sessions.pop(request.cookies.get('router_local_session',''),None)
    response=RedirectResponse('/login',status_code=303)
    response.delete_cookie('router_local_session')
    return response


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


@app.get('/api/manual-trade')
def get_manual_trade(actor=Depends(viewer)):
    return {**manual_trade_state(),'auto_recovery_enabled':bool(settings.read().get('manual_trade',{}).get('auto_recovery',True)),
            'auto_recovery_available':all(isinstance(adapter,MT5TradeTransport) for adapter in trading_connections.values())}


@app.get('/api/system/resources')
def system_resources(actor=Depends(viewer)):
    return resource_monitor.snapshot()


@app.post('/api/manual-trade')
async def save_manual_trade(item:ManualTradeSettings,actor=Depends(operator)):
    global manual_enabled_revision
    # Reuse pair validation before persisting a preset.
    TradePair(request_id='settings_check',legs=item.legs)
    if any(leg.position_id for leg in item.legs):
        raise ValueError('Position tickets cannot be saved as entry settings')
    if any(leg.order_type!='market' for leg in item.legs):raise ValueError('Select limit prices per order, rather than saving them as an account preset')
    if [leg.connection for leg in item.legs]!=['mt5-1','mt5-2']:
        raise ValueError('Use one dedicated MT5 connection per account')
    async with manual_control_lock:
        if manual_trade_tasks:raise HTTPException(409,'Wait for the current trade result before changing settings')
        with settings.lock:
            if item.revision!=manual_trade_state()['revision']:
                raise HTTPException(409,'Trade settings changed; reload before saving')
            disarm_manual_trade()
            settings.save('manual_trade',{'revision':item.revision+1,
                                         'execution_mode':item.execution_mode,
                                         'recovery_policy':item.recovery_policy.model_dump(mode='json') if item.recovery_policy else settings.read().get('manual_trade',{}).get('recovery_policy',RecoveryPolicy().model_dump(mode='json')),
                                         'legs':[leg.model_dump(mode='json') for leg in item.legs]})
    return manual_trade_state()


class ExecutionInput(BaseModel):
    kind:Literal['pair','batch','close_all']
    payload:dict


@app.post('/api/manual-trade/requests',status_code=202)
async def submit_execution(item:ExecutionInput,actor=Depends(operator)):
    try:job=await current_execution_queue().enqueue(item.kind,item.payload)
    except PositionBusy as error:raise HTTPException(409,str(error))
    task=current_execution_queue().tasks.get(job['id'])
    if task:
        manual_trade_tasks.add(task);task.add_done_callback(manual_trade_tasks.discard)
    return job


@app.get('/api/manual-trade/requests')
def execution_status(actor=Depends(operator)):
    return current_execution_queue().snapshot()


@app.post('/api/manual-trade/requests/{identity}/check-exposure')
async def check_close_exposure(identity:str,actor=Depends(operator)):
    queue=current_execution_queue();job=await asyncio.to_thread(queue.get,identity)
    if not job or job['status'] not in ('partially_closed','failed','uncertain'):
        raise ValueError('Select a completed request with remaining exposure')
    original=job.get('result') or {}
    rows=[original] if job['kind']=='pair' else [row for row in original.get('results',[]) if row]
    cfg=settings.credentials('mt5')
    if any(row.get('context',{}).get('server') not in (None,cfg.get('server')) for row in rows):raise ValueError('The original MT5 server differs from the current connection')
    if job['operation']=='open':
        if job['kind']!='pair' or len(original.get('legs',[]))!=2:raise ValueError('Reconcile this opening batch separately')
        pair=TradePair.model_validate(original['settings'])
        exposure=await asyncio.gather(*(trading_connections[leg.connection].opening_exposure(leg,ack) for leg,ack in zip(pair.legs,original['legs'])))
        if cfg!=settings.credentials('mt5'):raise ValueError('MT5 connection changed during exposure check')
        return await asyncio.to_thread(queue.record_exposure_check,identity,[p for batch in exposure for p in batch],original)
    grouped={}
    for leg in job['payload']['legs']:grouped.setdefault(leg['connection'],[]).append(leg['position_id'])
    positions=await asyncio.gather(*(trading_connections[name].open_tickets(tickets) for name,tickets in grouped.items()))
    if cfg!=settings.credentials('mt5'):raise ValueError('MT5 connection changed during exposure check')
    expected={(leg['account'],leg['position_id'],leg['symbol']) for leg in job['payload']['legs']}
    remaining=[row for batch in positions for row in batch]
    if any((row['account'],row['ticket'],row['symbol']) not in expected for row in remaining):raise ValueError('MT5 position identity does not match the original request')
    return await asyncio.to_thread(queue.record_exposure_check,identity,remaining)


@app.post('/api/manual-trade/requests/{identity}/recover')
def recover_execution_request(identity:str,actor=Depends(operator)):
    return current_execution_queue().recover_missing(identity)


@app.get('/api/manual-trade/live/{request_id}')
def manual_trade_result(request_id:str,actor=Depends(operator)):
    result=live_trades.result(request_id)
    if result is None:raise HTTPException(404,'Request not found; do not assume an earlier submission failed')
    return {**result,'mode':'live'}


@app.post('/api/manual-trade/live/{request_id}/recover')
async def recover_unsubmitted_manual_trade(request_id:str,actor=Depends(operator)):
    result=await live_trades.recover_unsubmitted(request_id)
    return {**result,'mode':'live'}


@app.get('/api/manual-trade/position-groups')
async def current_position_groups(actor=Depends(viewer)):
    dispatcher=live_trades
    index=getattr(dispatcher,'source_index',None)
    if index is None:index=await asyncio.to_thread(PositionSources,dispatcher)
    complete=await asyncio.to_thread(index.sync)
    data=hedge_pnl.snapshot();server=settings.credentials('mt5').get('server')
    sources=await asyncio.to_thread(index.candidates,data.get('accounts',[]),server)
    missing=[source for source in sources if not source.get('ticket')]
    if missing and all(isinstance(adapter,MT5TradeTransport) for adapter in trading_connections.values()):
        proofs=await recovery_reader.source_positions(missing)
        await asyncio.to_thread(index.save_proofs,server,proofs)
        known={proof['client_id']:proof['ticket'] for proof in proofs}
        for source in sources:source['ticket']=source.get('ticket') or known.get(source['client_id'])
    return {'groups':index.groups(sources),'index_complete':complete,'revision':data.get('revision'),'status':data.get('status')}


@app.get('/api/manual-trade/history')
def manual_trade_history(limit:int=Query(30,ge=1,le=100),actor=Depends(operator)):
    return {'items':live_trades.history(limit)}


@app.get('/api/manual-trade/batches/{batch_id}')
def manual_batch_result(batch_id:str,actor=Depends(operator)):
    result=live_trades.batch_result(batch_id)
    if result is None:raise HTTPException(404,'Batch not found; verify before submitting again')
    return result


@app.post('/api/manual-trade/batches/{batch_id}/recover')
async def recover_unsubmitted_manual_batch(batch_id:str,actor=Depends(operator)):
    return await live_trades.recover_unsubmitted_batch(batch_id)


class ManualEnableInput(BaseModel):
    revision:int=Field(ge=0)
    enabled:bool
    release_stop:bool=False


class ReconcileInput(BaseModel):
    acknowledge_exposure:bool=False


@app.post('/api/manual-trade/live/{request_id}/reconcile')
async def reconcile_manual_trade(request_id:str,item:ReconcileInput,actor=Depends(operator)):
    async with manual_control_lock:
        if request_id in current_execution_queue().tasks:raise HTTPException(409,'Wait for this request to finish')
        result=live_trades.result(request_id)
        if not result:raise HTTPException(404,'Trade request not found')
        if result['context'].get('server')!=settings.credentials('mt5').get('server'):
            raise ValueError('Reconnect to the original MT5 server before reconciliation')
        pair=(SingleClose if len(result['settings']['legs'])==1 else TradePair).model_validate(result['settings'])
        from router.dual_trade import OrderAck
        async def report(leg,row):
            # A final callback rejection may never create an order/history row.
            if row['status'] in ('filled','rejected'):
                return OrderAck.model_validate({key:value for key,value in row.items() if key in OrderAck.model_fields})
            return await trading_connections[leg.connection].reconcile(leg,row['client_order_id'],result['created_at'])
        reports=await asyncio.gather(*(report(leg,row) for leg,row in zip(pair.legs,result['legs'])))
        result=await asyncio.to_thread(live_trades.reconcile_result,request_id,reports,item.acknowledge_exposure)
        audit_change('manual_account_trade_reconciled',{'request_id':request_id,'status':result['status'],
                     'exposure_acknowledged':result['exposure_acknowledged']},actor)
        return {**result,'mode':'live'}


@app.post('/api/manual-trade/enable')
async def enable_manual_trade(item:ManualEnableInput,actor=Depends(operator)):
    global manual_enabled_revision
    async with manual_control_lock:
        if not item.enabled:
            disarm_manual_trade()
            return manual_trade_state()
        if manual_trade_tasks:raise HTTPException(409,'Wait for the current trade result')
        state=manual_trade_state()
        if not state['route_ready']:raise ValueError(state['reason'])
        if state['revision']!=item.revision:raise HTTPException(409,'Reload the saved trade settings')
        was_killed=engine.bridge_snapshot()['killed']
        if was_killed and not item.release_stop:raise ValueError('Clear the emergency stop in Safety first')
        pair=TradePair(request_id='enable_check',legs=state['legs'])
        generation=manual_generation
        connection=settings.credentials('mt5')
        async with live_trades.lock:
            await asyncio.gather(*(trading_connections[leg.connection].prepare(leg) for leg in pair.legs))
        if generation!=manual_generation or engine.bridge_snapshot()['killed']!=was_killed or connection!=settings.credentials('mt5'):
            raise ValueError('Trading controls changed during account checks; enable again')
        if item.release_stop and was_killed:engine.kill(False,actor)
        manual_enabled_revision=item.revision
        audit_change('manual_account_trading_enabled',{'revision':item.revision},actor)
        return manual_trade_state()


@app.websocket('/ws/execution-requests')
async def execution_request_socket(ws:WebSocket):
    await ws.accept()
    queue=current_execution_queue();loop=asyncio.get_running_loop();changed=asyncio.Event()
    def notify():
        if not loop.is_closed():loop.call_soon_threadsafe(changed.set)
    try:
        hello=json.loads(await asyncio.wait_for(ws.receive_text(),5))
        if not isinstance(hello,dict):await ws.close(code=1008);return
        headers={'authorization':'Bearer '+str(hello.get('token',''))}
        if role(headers,ws)!='operator' or not same_origin(ws):await ws.close(code=1008);return
        queue.add_listener(notify);changed.set()
        while True:
            try:await asyncio.wait_for(changed.wait(),5)
            except asyncio.TimeoutError:
                await ws.send_json({'type':'heartbeat'});continue
            changed.clear()
            if role(headers,ws)!='operator':await ws.close(code=1008);return
            snapshot=await asyncio.to_thread(queue.snapshot)
            await asyncio.wait_for(ws.send_json({'type':'execution_requests',**snapshot}),5)
    except HTTPException:
        # An upgraded WebSocket cannot send an HTTP error response. Expired
        # sessions must use a policy close and let the browser reauthenticate.
        try:await ws.close(code=1008)
        except (WebSocketDisconnect,RuntimeError,OSError):pass
    except (WebSocketDisconnect,RuntimeError,OSError,ValueError,asyncio.TimeoutError):pass
    finally:queue.remove_listener(notify)


@app.websocket('/ws/dual-trade')
async def manual_trade_socket(ws:WebSocket):
    await ws.accept()
    send_lock=asyncio.Lock()
    try:
        hello=json.loads(await asyncio.wait_for(ws.receive_text(),5))
        actor=role({'authorization':'Bearer '+str(hello.get('token',''))},ws)
        if actor!='operator' or not same_origin(ws):
            await ws.close(code=1008);return
        await ws.send_json({'type':'ready',**manual_trade_state()})
        while True:
            message=await ws.receive_json()
            try:
                # Recheck cookie/token expiry for every command.
                if role({'authorization':'Bearer '+str(hello.get('token',''))},ws)!='operator':
                    raise HTTPException(403,'Operator access required')
                if message.get('mode')!='live':
                    raise ValueError('This endpoint submits live MT5 account orders')
                close_batch=CloseBatch.model_validate(message['close_all']) if 'close_all' in message else None
                batch=close_batch or (TradeBatch.model_validate(message['batch']) if 'batch' in message else None)
                pair=TradePair(request_id=batch.batch_id,legs=batch.legs[:2]) if batch and not close_batch else None if close_batch else TradePair.model_validate(message.get('pair'))
                if close_batch:
                    for leg in close_batch.legs:admit_manual_trade(SingleClose(request_id=close_batch.batch_id,legs=(leg,)))
                if pair and [leg.connection for leg in pair.legs]!=['mt5-1','mt5-2']:
                    raise ValueError('Use one dedicated MT5 connection per account')
                kind='close_all' if close_batch else 'batch' if batch else 'pair'
                model=close_batch or batch or pair
                job=await current_execution_queue().enqueue(kind,model.model_dump(mode='json'))
                async def deliver(identity=job['id'],batch_reply=bool(batch)):
                    task=current_execution_queue().tasks.get(identity)
                    if task:await asyncio.shield(task)
                    completed=await asyncio.to_thread(current_execution_queue().get,identity)
                    result=completed.get('result')
                    try:
                        async with send_lock:
                            if result:await ws.send_json({'type':'batch_result' if batch_reply else 'result','mode':'live',**result})
                            else:await ws.send_json({'type':'error','request_id':identity,'detail':completed.get('error','Request failed')})
                    except (WebSocketDisconnect,RuntimeError,OSError):pass
                task=asyncio.create_task(deliver())
                manual_trade_tasks.add(task);task.add_done_callback(manual_trade_tasks.discard)
            except (ValueError,HTTPException) as error:
                hedge_pnl.wake.set()
                state=manual_trade_state()
                detail=str(error) if isinstance(error,ValueError) else str(error.detail)
                request=message.get('pair') or message.get('batch') or message.get('close_all') or {}
                identity=request.get('request_id') or request.get('batch_id') or 'invalid'
                if not isinstance(identity,str) or len(identity)>80 or not identity.replace('-','').replace('_','').isalnum():identity='invalid'
                logged_detail='Invalid trade request fields' if isinstance(error,ValidationError) else detail.replace('\n',' ')[:500]
                logging.getLogger('router.execution').warning('Trade request refused id=%s reason=%s',identity,logged_detail)
                async with send_lock:
                    await ws.send_json({'type':'error','detail':state['reason'] if not state['live_ready'] else detail})
    except (ValueError,HTTPException,asyncio.TimeoutError):
        await ws.close(code=1008)
    except WebSocketDisconnect:
        pass


@app.get('/api/hedge-pnl')
def hedge_pnl_snapshot(actor=Depends(viewer)):
    return hedge_pnl.snapshot()


@app.get('/api/arbitrage')
def arbitrage_snapshot(actor=Depends(viewer)):
    return arbitrage.snapshot()


@app.get('/api/directory/options')
async def account_options(kind:Literal['accounts','symbols'],q:str=Query('',max_length=100),
                          account:str=Query('',max_length=20),limit:int=Query(20,ge=1,le=30),actor=Depends(viewer)):
    return await account_directory.options(kind,q,account,limit)


@app.get('/api/directory/spec')
async def account_symbol_spec(account:str=Query(...,max_length=20),symbol:str=Query(...,min_length=1,max_length=100),actor=Depends(viewer)):
    return await account_directory.spec(account,symbol)


@app.get('/api/arbitrage/trades')
def arbitrage_trades(actor=Depends(viewer)):
    return {'trades':arbitrage.journal.recent()}


@app.post('/api/arbitrage')
async def configure_arbitrage(item:ArbitrageInput,actor=Depends(operator)):
    async with arbitrage.operation:
        if item.revision!=arbitrage.revision:raise HTTPException(409,'Arbitrage configuration changed; reload before saving')
        if item.config.subscribed:
            catalog=bridge.catalog.directory()
            for lp in (item.config.lp1,item.config.lp2):
                if lp.symbol not in catalog.get(lp.provider,set()):raise ValueError('Select a verified Bridge provider and its exact symbol')
        settings.save('arbitrage',{'revision':item.revision+1,'config':item.config.model_dump(mode='json')})
        arbitrage.refresh()
        audit_change('arbitrage_settings_changed',{'revision':arbitrage.revision},actor)
        try:bridge.refresh_subscriptions()
        except (OSError,ValueError):bridge.settings_changed()
    return arbitrage.snapshot()


class ArbitrageArmInput(BaseModel):
    revision:int=Field(ge=0)
    enabled:bool


@app.post('/api/arbitrage/arm')
async def arm_arbitrage(item:ArbitrageArmInput,actor=Depends(operator)):
    if not item.enabled:
        arbitrage.disarm('Operator stopped automatic arbitrage')
        return arbitrage.snapshot()
    if item.revision!=arbitrage.revision:raise HTTPException(409,'Reload saved arbitrage settings before arming')
    result=await arbitrage.arm(True)
    audit_change('arbitrage_armed',{'revision':arbitrage.revision},actor)
    return result


@app.post('/api/arbitrage/trades/{identity}/reconcile')
async def reconcile_arbitrage(identity:str,item:ReconcileInput,actor=Depends(operator)):
    result=await arbitrage.reconcile(identity,item.acknowledge_exposure)
    audit_change('arbitrage_reconciled',{'id':identity,'status':result['status']},actor)
    return result


@app.websocket('/ws/arbitrage')
async def arbitrage_socket(ws:WebSocket):
    await ws.accept()
    try:
        hello=json.loads(await asyncio.wait_for(ws.receive_text(),5))
        headers={'authorization':'Bearer '+str(hello.get('token',''))}
        role(headers,ws)
        if not same_origin(ws):raise HTTPException(403,'Cross-origin monitoring refused')
        while True:
            role(headers,ws)
            await asyncio.wait_for(ws.send_json({'type':'arbitrage',**arbitrage.snapshot()}),5)
            await asyncio.sleep(.05)
    except (ValueError,HTTPException,asyncio.TimeoutError):
        await ws.close(code=1008)
    except WebSocketDisconnect:pass


@app.websocket('/ws/hedge-pnl')
async def hedge_pnl_socket(ws:WebSocket):
    await ws.accept()
    loop=asyncio.get_running_loop()
    changed=asyncio.Event()
    def notify():
        try:loop.call_soon_threadsafe(changed.set)
        except RuntimeError:pass
    try:
        hello=json.loads(await asyncio.wait_for(ws.receive_text(),5))
        headers={'authorization':'Bearer '+str(hello.get('token',''))}
        role(headers,ws)
        if not same_origin(ws):raise HTTPException(403,'Cross-origin monitoring refused')
        hedge_pnl.add_listener(notify)
        while True:
            role(headers,ws)
            changed.clear()
            await asyncio.wait_for(ws.send_json({'type':'hedge_pnl',**hedge_pnl.snapshot()}),5)
            try:await asyncio.wait_for(changed.wait(),.5)
            except asyncio.TimeoutError:pass
    except (ValueError,HTTPException,asyncio.TimeoutError):
        await ws.close(code=1008)
    except WebSocketDisconnect:
        pass
    finally:hedge_pnl.remove_listener(notify)


@app.middleware('http')
async def no_cache(request, call_next):
    if request.method not in ('GET','HEAD','OPTIONS') and not same_origin(request):
        return JSONResponse({'detail':'Cross-origin request refused'},status_code=403)
    if request.url.path not in ('/login','/health','/api/feeder/ticks'):
        try:role(request.headers,request)
        except HTTPException:
            if request.url.path.startswith('/api/'):
                return JSONResponse({'detail':'Sign in required'},status_code=401,headers={'Cache-Control':'no-store'})
            return RedirectResponse('/login',status_code=303,headers={'Cache-Control':'no-store'})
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
    manual=manual_trade_state()
    trading=readiness(engine.configuration(),connections,market,data['killed'])
    checks=[{'name':'Two saved MT5 accounts and symbols','ok':manual['preset_valid']},
            {'name':'Both MT5 trading sessions connected','ok':all(row['status']=='connected' for row in manual['connections'].values())},
            {'name':'Independent position reservations enabled','ok':True}]
    trading.update(effective_mode='trade' if manual['live_ready'] or arbitrage.armed else 'read',can_enable_trade=manual['can_enable'],
                   manual_revision=manual['revision'],checks=checks,blockers=[row['name'] for row in checks if not row['ok']])
    return {**data,'access_role':actor,'connections':connections,'settings':{kind:public.get(kind,{}) for kind in ('mt5','bridge')},
            'synthetics':bridge.book.snapshot(connections['bridge']['status']=='connected'),
            'publishing':mt5.publisher_state(),
            'capabilities':{'mt5_symbol_creation':False,'mt5_client_subscription_events':False,'live_execution':True,'synthetic_lp_execution':False},
            'trading':trading,'manual_trade':manual,
            'execution_ready':manual['live_ready'],'execution_status':'ready' if manual['live_ready'] else 'read',
            'execution_reason':manual['reason'],'scheduler':'manual','error':None}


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


from router.replication_preview import ReplicationPreview, ReplicationPreviewRunner
replication_previews = ReplicationPreviewRunner(ROOT)


@app.post('/api/synthetics/replication/validate')
def validate_replication(item:ReplicationPreview,actor=Depends(operator)):
    # Sync endpoint runs in FastAPI's worker pool, never the quote event loop.
    result=replication_previews.run(item,load_registry(settings))
    audit_change('synthetic_replication_simulated',{'request_id':result['request_id'],'symbol':item.symbol},actor)
    return result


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
async def operating_mode(item:ModeInput,actor=Depends(operator)):
    global manual_enabled_revision
    if item.mode=='read':
        arbitrage.disarm('Read mode selected')
        disarm_manual_trade()
        engine.read_mode(actor)
        return {'mode':'read','execution_ready':False}
    state=manual_trade_state()
    if not state['can_enable']:
        audit_change('trade_mode_refused',{'reason':state['reason']},actor)
        raise HTTPException(409,state['reason'])
    if item.revision is None or item.revision!=state['revision']:
        raise HTTPException(409,'Trade settings changed. Reload the saved settings before enabling Trade mode.')
    await enable_manual_trade(ManualEnableInput(revision=item.revision,enabled=True,release_stop=True),actor)
    return {'mode':'trade','execution_ready':True}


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
    global manual_enabled_revision
    if item.enabled:
        disarm_manual_trade()
        arbitrage.disarm('Emergency stop is active')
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
    global manual_enabled_revision
    if manual_trade_tasks:raise HTTPException(409,'Wait for the current trade result before changing MT5 connections')
    disarm_manual_trade()
    arbitrage.disarm('MT5 connection settings changed')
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
    path=Path(os.getenv('ROUTER_WEB_DIST',str(ROOT/'router'/'web'/'dist')))/'index.html'
    if not path.exists():
        raise HTTPException(503,'Build the dashboard first')
    response=FileResponse(path)
    return response


app.mount('/assets',StaticFiles(directory=Path(os.getenv('ROUTER_WEB_DIST',str(ROOT/'router'/'web'/'dist')))/'assets',check_dir=False),name='assets')
