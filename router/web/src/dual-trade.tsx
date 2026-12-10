import {memo,useCallback,useEffect,useMemo,useRef,useState} from 'react';
import type {Action} from './shared';
import {HedgePnl} from './hedge-pnl';
import type {ClosePosition} from './hedge-pnl';
import {SearchSelect} from './search-select';
import {useExecutionRequests} from './execution-requests';
import {ToggleSwitch} from './toggle-switch';
import {ExecutionNotices} from './execution-notices';
import {executionWarnings} from './execution-warnings';

type Leg={connection:string;account:string;symbol:string;side:'buy'|'sell';lots:string;deviation_points:number;position_id?:string};
type Result={request_id:string;status:string;exposure_acknowledged?:boolean;dispatch_skew_ms?:number;dispatch_skew_us?:number;operation?:string;created_at?:number;completed_at?:number;settings?:{legs:Leg[]};hedge_math?:{signed_units:string[];residual_units:string|null;hedge_ratio:string|null;entry_basis_cash:string|null;base_currency:string|null;quote_currency:string|null};legs:{client_order_id:string;status:string;order_id?:string;deal_id?:string;retcode?:number;message?:string;filled_lots?:string;fill_price?:string;dispatch_ms?:number;dispatch_us?:number;sdk_call_us?:number;broker_ack_ms?:number;confirmation_ms?:number;ack_ms?:number}[]};
type BatchResult={operation?:string;batch_id:string;status:string;count:number;completed:number;reason?:string;results:(Result|null)[]};
type TradingState={auto_recovery_enabled?:boolean;auto_recovery_available?:boolean;submitting?:boolean;execution_mode?:'normal'|'bridge';bridge_available?:boolean;revision:number;legs:Leg[];enabled:boolean;live_ready:boolean;reason:string;blocked_request:string|null;connections:Record<string,{status:string;error:string|null}>};
const defaults:Leg[]=[{connection:'mt5-1',account:'',symbol:'',side:'buy',lots:'0.01',deviation_points:20},{connection:'mt5-2',account:'',symbol:'',side:'sell',lots:'0.01',deviation_points:20}];

export const DualTrade=memo(function DualTrade({token,ready,action,active,authorized=true}:{token:string;ready:boolean;action:Action;active:boolean;authorized?:boolean}){
  const orderForm=useRef<HTMLFormElement>(null);
  const placeFromComparison=useCallback(()=>orderForm.current?.requestSubmit(),[]);
  const [legs,setLegs]=useState<Leg[]>(defaults),[baseline,setBaseline]=useState(''),[revision,setRevision]=useState(0);
  const execution=useExecutionRequests(token,authorized);
  const {jobs,locks:positionLocks}=execution;
  const [loaded,setLoaded]=useState(false);
  const [orderType,setOrderType]=useState<'market'|'limit'>('market');
  const online=execution.connected;
  const [pairCount,setPairCount]=useState(1),[batchResult,setBatchResult]=useState<BatchResult|null>(null),[history,setHistory]=useState<Result[]>([]);
  const [positionGroups,setPositionGroups]=useState<import('./hedge-pnl').PositionGroup[]>([]);
  const configLocked=jobs.some(job=>['pending','opening','closing'].includes(job.status));
  const [closeConfirmation,setCloseConfirmation]=useState<{tickets:string[];completedAt:number}|null>(null);
  const [executionMode,setExecutionMode]=useState<'normal'|'bridge'>('normal');
  const [trading,setTrading]=useState<TradingState|null>(null);
  const [specs,setSpecs]=useState<Record<number,{contract_size:string;lot_step:string;minimum_lots:string;maximum_lots:string;price_tick:string;filling_flags?:number;digits?:number}>>({});
  const [error,setError]=useState(''),[result,setResult]=useState<Result|null>(null);
  const dirty=JSON.stringify({legs,execution_mode:executionMode})!==baseline;
  const savedPreset=baseline?JSON.parse(baseline) as {legs:Leg[];execution_mode:string}:null;
  const withoutLots=(items:Leg[])=>items.map(({lots:_,...leg})=>leg);
  const lotOnlyChange=dirty&&!!savedPreset&&executionMode===savedPreset.execution_mode&&JSON.stringify(withoutLots(legs))===JSON.stringify(withoutLots(savedPreset.legs));
  const needsSave=dirty&&!lotOnlyChange;
  const selection=legs.map(leg=>leg.account+'\0'+leg.symbol).join('\n');
  useEffect(()=>{
    const abort=new AbortController();
    setSpecs({});
    async function load(){for(const [index,leg] of legs.entries()){
      if(!leg.account||!leg.symbol)continue;
      try{const response=await fetch(`/api/directory/spec?account=${encodeURIComponent(leg.account)}&symbol=${encodeURIComponent(leg.symbol)}`,{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])});if(!response.ok)continue;const data=await response.json();if(!abort.signal.aborted)setSpecs(current=>({...current,[index]:data}));}catch{if(abort.signal.aborted)return;}
    }}
    void load();return()=>abort.abort();
  },[selection,token]);
  useEffect(()=>{
    let stopped=false,first=true;
    let timer:ReturnType<typeof setTimeout>|undefined;
    const controller=new AbortController();
    async function poll(){
      try{
        const response=await fetch('/api/manual-trade',{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([controller.signal,AbortSignal.timeout(5000)])});
        if(!response.ok)throw new Error('Unable to load MT5 trading status');
        const data:TradingState=await response.json();
        if(stopped)return;
        setTrading(current=>current&&['revision','enabled','live_ready','reason','blocked_request','execution_mode','submitting','auto_recovery_enabled','auto_recovery_available'].every(key=>current[key as keyof TradingState]===data[key as keyof TradingState])&&JSON.stringify(current.legs)===JSON.stringify(data.legs)&&Object.keys(data.connections).every(key=>current.connections[key]?.status===data.connections[key].status&&current.connections[key]?.error===data.connections[key].error)?current:data);

        if(first){const saved=data.legs.length===2?data.legs:defaults;setLegs(saved.map((leg,index)=>({...leg,connection:`mt5-${index+1}`})));setExecutionMode(data.execution_mode??'normal');setBaseline(JSON.stringify({legs:saved,execution_mode:data.execution_mode??'normal'}));setRevision(data.revision);setLoaded(true);first=false;}
      }catch(e){if(!stopped){setError(e instanceof Error?e.message:'Unable to load trading status');}}
      finally{if(!stopped)timer=setTimeout(poll,2000);}
    }
    void poll();return()=>{stopped=true;clearTimeout(timer);controller.abort();};
  },[token]);
  useEffect(()=>{
    if(!active)return;
    const abort=new AbortController();let timer:ReturnType<typeof setTimeout>|undefined;
    async function poll(){try{const headers=token?{Authorization:'Bearer '+token}:undefined;void fetch('/api/manual-trade/position-groups',{headers,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])}).then(response=>response.ok?response.json():null).then(data=>{if(data&&!abort.signal.aborted&&Array.isArray(data.groups))setPositionGroups(current=>{const combined=new Map(current.map(group=>[group.id,group]));for(const group of data.groups)combined.set(group.id,group);const next=[...combined.values()].slice(-2048);return JSON.stringify(current)===JSON.stringify(next)?current:next;});}).catch(()=>{});const response=await fetch('/api/manual-trade/history?limit=100',{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])});if(response.ok){const data=await response.json();if(!abort.signal.aborted)setHistory(current=>JSON.stringify(current)===JSON.stringify(data.items)?current:data.items);}}catch{/* Keep the last journal snapshot. */}finally{if(!abort.signal.aborted)timer=setTimeout(poll,2000);}}
    void poll();return()=>{abort.abort();clearTimeout(timer);};
  },[active,token]);
  useEffect(()=>{
    let cancelled=false;
    void Promise.all(history.filter(row=>row.operation==='open'&&row.settings?.legs.length===2).map(async row=>({id:row.request_id,legs:await Promise.all(row.legs.map(async (leg,index)=>{const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(leg.client_order_id));const comment='DT-'+Array.from(new Uint8Array(digest)).map(byte=>byte.toString(16).padStart(2,'0')).join('').slice(0,24);return {...row.settings!.legs[index],comment,ticket:leg.order_id??'unverified-'+leg.client_order_id};}))}))).then(groups=>{if(!cancelled)setPositionGroups(previous=>{const combined=new Map(previous.map(group=>[group.id,group]));for(const group of groups)if(!combined.get(group.id)?.expanded)combined.set(group.id,group);return [...combined.values()].slice(-2048);});}).catch(()=>{});
    return()=>{cancelled=true;};
  },[history]);
  const observedJobs=useRef(new Map<string,string>());
  useEffect(()=>{
    const currentIds=new Set(jobs.map(job=>job.id));for(const id of observedJobs.current.keys())if(!currentIds.has(id))observedJobs.current.delete(id);
    for(const job of [...jobs].reverse()){
      const signature=JSON.stringify(job.result);
      if(!job.result||observedJobs.current.get(job.id)===signature)continue;
      observedJobs.current.set(job.id,signature);
      if(['pair','recovery_entry'].includes(job.kind))acceptResult(job.result as Result);
      else {setBatchResult(job.result as BatchResult);(job.result.results??[]).filter(Boolean).forEach((row:Result)=>acceptResult(row));}
    }
  },[jobs]);
  function acceptResult(value:Result){setResult(value);if(value.operation==='close'&&value.completed_at){const tickets=value.legs.flatMap((leg,index)=>leg.status==='filled'&&value.settings?.legs[index]?.position_id?[value.settings.legs[index].position_id!]:[]);if(tickets.length)setCloseConfirmation(previous=>({tickets:[...new Set([...(previous?.tickets??[]),...tickets])].slice(-200),completedAt:Math.max(previous?.completedAt??0,value.completed_at!)}));}}
  function update(index:number,patch:Partial<Leg>){setLegs(current=>current.map((leg,i)=>i===index?{...leg,...patch}:leg));}
  const submit=useCallback((orderLegs=legs,all=false)=>{
    const closing=orderLegs.every(leg=>!!leg.position_id);
    if(!closing&&orderType==='limit'){
      orderLegs=orderLegs.map(leg=>({...leg,order_type:'limit'}));
    }
    if(!authorized||needsSave&&!closing||!trading?.live_ready){setError(trading?.reason??'Trading is not ready.');return;}
    const request_id=crypto.randomUUID(),isBatch=all||pairCount>1&&!closing;
    setError('');
    void execution.submit(all?'close_all':isBatch?'batch':'pair',isBatch?{batch_id:request_id,...(all?{}:{count:pairCount}),legs:orderLegs}:{request_id,legs:orderLegs},orderLegs);
  },[legs,pairCount,orderType,needsSave,trading?.live_ready,trading?.reason,authorized,execution.submit]);
  const closePositions=useCallback((positions:ClosePosition[])=>{
    const saved:Leg[]=baseline?JSON.parse(baseline).legs:legs;
    const orders=positions.map(position=>{const leg=saved.find(leg=>leg.account===position.account&&leg.symbol===position.symbol);return leg?{...leg,position_id:position.ticket,side:position.side==='buy'?'sell' as const:'buy' as const,lots:position.lots}:null;});
    if(orders.some(order=>!order)){setError('Position does not belong to the saved accounts and symbols.');return;}
    submit(orders as Leg[],orders.length!==2||orders[0]?.account===orders[1]?.account);
  },[baseline,legs,submit]);
  const closeAll=useCallback((positions:ClosePosition[])=>{
    const saved:Leg[]=baseline?JSON.parse(baseline).legs:legs;
    const orders=positions.map(position=>{const leg=saved.find(leg=>leg.account===position.account&&leg.symbol===position.symbol);return leg?{...leg,position_id:position.ticket,side:position.side==='buy'?'sell' as const:'buy' as const,lots:position.lots}:null;});
    if(orders.some(order=>!order)){setError('Position does not belong to the saved accounts and symbols.');return;}
    submit(orders as Leg[],true);
  },[baseline,legs,submit]);
  const priceDigits=useMemo(()=>needsSave?undefined:legs.map((_,index)=>specs[index]?.digits??specs[index]?.price_tick.split('.')[1]?.length),[legs,specs,needsSave]);
  const conflict=trading!==null&&trading.revision!==revision;
  const closeBlockedReason=!authorized?'Operator access required.':conflict?'Saved settings changed. Reload the dashboard.':!trading?.live_ready?(trading?.reason??'Checking trading status...'):'';
  const openingDisabled=!authorized||!loaded||needsSave||conflict||!trading?.live_ready;
  const placeLabel=orderType==='limit'?'Place both limits':pairCount>1?`Place ${pairCount} pairs`:'Place both trades';
  return <section className="panel dual-trade-panel">
    <div className="panel-heading"><h2>Dual Trade</h2>{trading?.auto_recovery_available&&<span className="pnl-caption" title="Cancel or close verified unmatched exposure when the other opening leg is rejected">Auto recovery {trading.auto_recovery_enabled?'On':'Off'}</span>}</div>
    {trading&&!trading.live_ready&&<p role="status">{trading.reason}</p>}
    {error&&<p role="alert" className="alert error">{error}</p>}
    {conflict&&<p role="alert">Saved settings changed in another session. Reload this page before trading.</p>}
    <HedgePnl positionLocks={positionLocks} executionJobs={jobs} onPlace={placeFromComparison} placeDisabled={openingDisabled} placeLabel={placeLabel} onCloseAll={closeAll} positionGroups={positionGroups} closeConfirmation={closeConfirmation} token={token} active={active} revision={revision} priceDigits={priceDigits} closeBlockedReason={closeBlockedReason} closeDisabled={!!closeBlockedReason} onClose={closePositions}/>
    <details className="trade-configuration" open><summary><span>Trade setup</span><span className="trade-configuration-caption">{legs.map((leg,index)=>leg.symbol||`Account ${index+1}`).join(' / ')}</span></summary>
    <form ref={orderForm} onSubmit={event=>{event.preventDefault();submit();}}>
      <div className="dual-trade-actions"><label>Order type<select aria-label="Order type" value={orderType} onChange={event=>{setOrderType(event.target.value as 'market'|'limit');setPairCount(1);}}><option value="market">Market</option><option value="limit">Limit</option></select></label><span title={trading?.bridge_available?'Use the verified Bridge route':'Bridge order execution is unavailable'}>Bridge execution</span><ToggleSwitch label="Bridge execution" on={executionMode==='bridge'} disabled={!ready||!loaded||configLocked||executionMode==='normal'&&!trading?.bridge_available} onChange={()=>setExecutionMode(current=>current==='bridge'?'normal':'bridge')}/></div>
      <div className="dual-trade-grid">{legs.map((leg,index)=><fieldset key={index} disabled={!authorized||!loaded}>
        <legend>Account {index+1} - {trading?.connections[leg.connection]?.status??'connecting'}</legend>
        <SearchSelect label="MT5 login" kind="accounts" endpoint="directory" value={leg.account} onChange={account=>update(index,{account,symbol:''})} token={token} allowManual={false} compact/>
        <SearchSelect label="Symbol" kind="symbols" endpoint="directory" account={leg.account} value={leg.symbol} onChange={symbol=>update(index,{symbol})} token={token} allowManual={false} disabled={!leg.account} compact/>
        <label>Direction<select value={leg.side} onChange={e=>update(index,{side:e.target.value as Leg['side']})}><option value="buy">Buy</option><option value="sell">Sell</option></select></label>
        <label>Lots<input required type="number" min={specs[index]?.minimum_lots??'0.00000001'} max={specs[index]?.maximum_lots} step={specs[index]?.lot_step??'any'} value={leg.lots} onChange={e=>update(index,{lots:e.target.value})}/></label>
        {orderType==='limit'&&<p className="account-spec">Limit price: Auto (live market)</p>}
        <label>{orderType==='limit'?'Limit buffer (points)':'Allowed deviation (points)'}<input required type="number" min="0" max="100000" step="1" value={leg.deviation_points} onChange={e=>update(index,{deviation_points:Number(e.target.value)})}/></label>
        {specs[index]&&<p className="account-spec">MT5: {specs[index].contract_size} units / lot · Lots {specs[index].minimum_lots} to {specs[index].maximum_lots} / Step {specs[index].lot_step} · Price tick {specs[index].price_tick}{specs[index].filling_flags!=null&&<> · Filling: {((specs[index].filling_flags??0)&1)?'FOK':((specs[index].filling_flags??0)&2)?'IOC (partial fill possible)':'Unavailable'}</>}</p>}
      </fieldset>)}</div>
      <div className="dual-trade-actions trade-submit-row">
        <button type="button" disabled={!ready||!loaded||configLocked||conflict} onClick={()=>void action('manual-trade',{revision,legs,execution_mode:executionMode},'Trade settings saved',data=>{setRevision(Number(data.revision));setBaseline(JSON.stringify({legs,execution_mode:executionMode}));setTrading(data as unknown as TradingState);})}>Save settings</button>
        <label className="pair-count" title="One pair submits one order to each account. Three pairs submit six orders.">Pairs<input type="number" min="1" max={orderType==='limit'?1:20} disabled={orderType==='limit'} step="1" value={pairCount} onChange={event=>setPairCount(Math.min(20,Math.max(1,Math.trunc(Number(event.target.value))||1)))}/></label>
        {pairCount>1&&<span title="Pairs execute sequentially, with both legs sent concurrently. Netting accounts combine positions.">{pairCount*2} orders &middot; {legs.map(leg=>(Number(leg.lots)*pairCount).toFixed(8).replace(/0+$/,'').replace(/\.$/,'')).join(' / ')} lots</span>}
        <button type="submit" className="primary" disabled={openingDisabled}>{placeLabel}</button>
        {dirty&&<span className="trade-mode-hint">{lotOnlyChange?'Lots apply to next trade':'Save settings to apply changes'}</span>}
        {!online&&<span role="status">Reconnecting...</span>}
      </div>
    </form>
    {orderType==='limit'&&<p className="account-spec">Prices are selected automatically from live Bid/Ask. Limits fill independently. Manage pending orders in MT5.</p>}
    {batchResult&&<p role="status">{batchResult.operation==='close'?'Close all':'Batch'} <span title={batchResult.batch_id}>{batchResult.batch_id.slice(0,8)}</span>: {batchResult.completed} / {batchResult.count} attempted &middot; {batchResult.status}{batchResult.reason?' ? '+batchResult.reason:''}</p>}
    </details>
    <ExecutionNotices jobs={jobs}/><div aria-label="Execution warnings">{executionWarnings(jobs).map(job=><div key={job.id} role={job.error?'alert':'status'} className={job.error?'alert error':''}>
      <span>{job.operation==='close'?'Close':'Open'} <span title={job.id}>{job.id.slice(0,8)}</span>: {job.status.replaceAll('_',' ')}</span>{job.recovery?<span> - Recovery: {job.recovery.status.replaceAll('_',' ')}{job.recovery.message?' / '+job.recovery.message:''}</span>:job.error&&<span> - {job.error}</span>}
      {job.close_observation&&!job.exposure_resolved&&<span> - Exposure check: {job.close_observation.status} / {job.close_observation.message}</span>}
      {(job.status==='partially_closed'||job.operation==='open'&&job.status==='uncertain')&&<button type="button" onClick={()=>void action(`manual-trade/requests/${job.id}/check-exposure`,{},'MT5 exposure checked',()=>execution.refresh())}>Check exposure</button>}
      {['uncertain','partially_closed'].includes(job.status)&&(['pair','recovery_entry'].includes(job.kind)?[job.result]:(job.result?.results??[])).filter(Boolean).filter((row:Result)=>row.status==='mixed'||row.legs.some(leg=>['unknown','partial','accepted','placed'].includes(leg.status))).map((row:Result)=><button key={row.request_id} type="button" onClick={()=>void action(`manual-trade/live/${row.request_id}/reconcile`,{acknowledge_exposure:false},'MT5 broker records checked',()=>execution.refresh())}>Reconcile {row.request_id}</button>)}
    </div>)}</div>

    {history.length>0&&<details><summary>Trades ({history.length})</summary><div className="table-wrap"><table><thead><tr><th>Pair ID</th><th>Action</th><th>Status</th><th>Leg 1</th><th>Leg 2</th><th>Send gap (&micro;s)</th></tr></thead><tbody>{history.map(row=><tr key={row.request_id}><td><button type="button" onClick={()=>setResult(row)}>{row.request_id}</button></td><td>{row.operation??'open'}</td><td>{row.status}</td>{row.legs.map(leg=><td key={leg.client_order_id} title={leg.client_order_id}>{leg.deal_id??leg.order_id??leg.status}</td>)}<td>{(row.dispatch_skew_us??(row.dispatch_skew_ms!=null?row.dispatch_skew_ms*1000:undefined))?.toFixed(0)??'\u2014'}</td></tr>)}</tbody></table></div></details>}
    {result&&<div aria-live="polite"><h3>Trade result: {result.status}</h3><p>Request: {result.request_id}. Send gap: {(result.dispatch_skew_us??(result.dispatch_skew_ms!=null?result.dispatch_skew_ms*1000:undefined))?.toFixed(0)??'Unknown'} &micro;s.</p>
      <div className="table-wrap"><table><thead><tr><th>Leg</th><th>Trade ID</th><th>Status</th><th>Order</th><th>Deal</th><th>Filled lots</th><th>Fill price</th><th>Code</th><th style={{textTransform:'none'}}>SDK (ms)</th><th style={{textTransform:'none'}}>Ack (ms)</th><th style={{textTransform:'none'}}>Confirm (ms)</th><th>Total (ms)</th></tr></thead><tbody>{result.legs.map((leg,index)=><tr key={leg.client_order_id}><td>{index+1}</td><td>{leg.client_order_id}</td><td title={leg.message}>{leg.status}</td><td>{leg.order_id??'Unknown'}</td><td>{leg.deal_id??'Unknown'}</td><td>{leg.filled_lots??'Unknown'}</td><td>{leg.fill_price??'Unknown'}</td><td>{leg.retcode??'Unknown'}</td><td>{(leg.sdk_call_us==null?undefined:leg.sdk_call_us/1000)?.toFixed(3)??'\u2014'}</td><td>{leg.broker_ack_ms?.toFixed(1)??'\u2014'}</td><td>{leg.confirmation_ms?.toFixed(1)??'\u2014'}</td><td>{leg.ack_ms?.toFixed(1)??'\u2014'}</td></tr>)}</tbody></table></div>
      {result.hedge_math&&<details><summary>Hedge math</summary><p>Units: {result.hedge_math.signed_units.join(' / ')} {result.hedge_math.base_currency??''}. Residual: {result.hedge_math.residual_units??'Not comparable'}. Ratio: {result.hedge_math.hedge_ratio??'Not comparable'}.</p>{result.hedge_math.entry_basis_cash!=null&&<p>Entry basis: {result.hedge_math.entry_basis_cash} {result.hedge_math.quote_currency}. Excludes costs and exit basis.</p>}</details>}
      <p>Send timings measure local SDK invocation. Broker execution times can differ. Uncertain or partial closes reserve only their affected tickets until reconciled.</p></div>}
  </section>;
});
