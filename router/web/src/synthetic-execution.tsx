import {useRef,useState} from 'react';
import type {SyntheticDefinition} from './shared';
type Result={request_id:string;parents:{Order:{Id:string};State:string;Reason:string;Children:{Order:{Id:string;Provider:string;Symbol:string;Side:string;Lots:number;CloseOfChildId?:string}}[]}[];positions:{gross_ounces:number;positions:{position_id:string;remaining_lots:number;close_outcome_unknown:boolean}[]}};
export function SyntheticExecution({definition,token,onDismiss}:{definition:SyntheticDefinition;token:string;onDismiss:()=>void}){
  const [side,setSide]=useState('Buy'),[lots,setLots]=useState('0.01'),[spot,setSpot]=useState('bid'),[scenario,setScenario]=useState('filled');
  const [busy,setBusy]=useState(false),[error,setError]=useState(''),[result,setResult]=useState<Result|null>(null),[opened,setOpened]=useState<Result|null>(null);
  const [pendingId,setPendingId]=useState<string|null>(null);
  const pending=useRef<Record<string,unknown>|null>(null);
  const active=useRef(false),frozen=useRef<{side:string;lots:string;spot_source:string}|null>(null);
  async function run(close=false,recheck=false){
    if(active.current)return;active.current=true;setBusy(true);setError('');
    const inputs=close&&frozen.current?frozen.current:{side,lots,spot_source:spot};
    const payload=recheck?pending.current:{symbol:definition.name,...inputs,request_id:crypto.randomUUID(),scenario,test_close:close,close_of:close?opened?.request_id:null};
    if(!payload){active.current=false;setBusy(false);return;}
    pending.current=payload;setPendingId(String(payload.request_id));
    try{
      const response=await fetch('/api/synthetics/replication/validate',{method:'POST',headers:{'Content-Type':'application/json',...(token?{Authorization:'Bearer '+token}:{})},body:JSON.stringify(payload),signal:AbortSignal.timeout(35000)});
      const data=await response.json();if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Validation failed');
      setResult(data);if(!payload.test_close){setOpened(data);frozen.current={side:String(payload.side),lots:String(payload.lots),spot_source:String(payload.spot_source)};}pending.current=null;setPendingId(null);
    }catch(e){setError(e instanceof Error?e.message:'Validation failed');}finally{active.current=false;setBusy(false);}
  }
  const lp1=definition[spot as 'bid'|'ask'],lp2=definition[spot==='bid'?'ask':'bid'];
  return <section className="panel" aria-label="Synthetic execution"><div className="panel-heading"><h2>{definition.name} · Execution</h2><button onClick={onDismiss}>Hide</button></div>
    <p>1:1 replication · Simulation only</p><p className="muted">Artificial quotes and sample contract sizes. Live execution is blocked pending FxCubic verification.</p>
    <div className="fields"><label>LP1 · Spot<select value={spot} disabled={busy} onChange={e=>setSpot(e.target.value)}><option value="bid">{definition.bid.provider} · {definition.bid.symbol}</option><option value="ask">{definition.ask.provider} · {definition.ask.symbol}</option></select></label><label>Direction<select value={side} disabled={busy} onChange={e=>setSide(e.target.value)}><option>Buy</option><option>Sell</option></select></label><label>Lots per LP<input type="number" min="0.01" max="10" step="0.01" value={lots} disabled={busy} onChange={e=>setLots(e.target.value)}/></label><label>Test scenario<select value={scenario} disabled={busy} onChange={e=>setScenario(e.target.value)}><option value="filled">Filled</option><option value="reject-lp2">LP2 rejected</option><option value="partial-lp2">LP2 partial fill</option><option value="timeout-lp2">LP2 timeout</option><option value="reject-close-lp2">LP2 close rejected</option></select></label></div>
    <p>{lp1.provider} · {lp1.symbol}: {side} {lots} / {lp2.provider} · {lp2.symbol}: {side==='Buy'?'Sell':'Buy'} {lots}</p>
    <div className="button-row"><button className="primary" disabled={busy||!!pendingId||!lots} onClick={()=>void run()}>{busy?'Validating…':'Simulate open'}</button><button disabled={busy||!!pendingId||opened?.parents[0]?.State!=='Done'} onClick={()=>void run(true)}>Test close by ID</button></div>
    <p className="muted">Close tests replay the selected open in an isolated simulator. Failed closes retain exposure; no leg is reopened.</p>
    {opened&&<p>Selected pair: <code>{opened.request_id}</code></p>}{error&&<p role="alert">{error}</p>}{pendingId&&<p>Unresolved request: <code>{pendingId}</code> <button disabled={busy} onClick={()=>void run(false,true)}>Check request</button></p>}
    {result&&<div aria-live="polite"><p>Request: <code>{result.request_id}</code> · Remaining gross exposure: {result.positions.gross_ounces} oz</p>
      {result.parents.map(parent=><div key={parent.Order.Id}><p><b>{parent.State}</b> · {parent.Reason}</p><div className="table-wrap"><table><thead><tr><th>Leg ID</th><th>Close target</th><th>LP / symbol</th><th>Side</th><th>Lots</th></tr></thead><tbody>{parent.Children.map(leg=><tr key={leg.Order.Id}><td><code>{leg.Order.Id}</code></td><td><code>{leg.Order.CloseOfChildId??'—'}</code></td><td>{leg.Order.Provider} / {leg.Order.Symbol}</td><td>{leg.Order.Side}</td><td>{leg.Order.Lots}</td></tr>)}</tbody></table></div></div>)}
      <div className="table-wrap"><table><thead><tr><th>Position ID</th><th>Remaining lots</th><th>Outcome</th></tr></thead><tbody>{result.positions.positions.map(p=><tr key={p.position_id}><td><code>{p.position_id}</code></td><td>{p.remaining_lots}</td><td>{p.close_outcome_unknown?'Unknown · reconcile':'Confirmed in simulation'}</td></tr>)}</tbody></table></div>
    </div>}
  </section>;
}
