import {useState} from 'react';
import {SearchSelect} from './search-select';
import {ToggleSwitch} from './toggle-switch';
import {format,type AccountPolicy,type OperatorConfig,type RiskPolicy,type SymbolPolicy,type TradingControl,type Action} from './shared';

const newAccount:AccountPolicy={login:'',label:'',enabled:false,allowed_side:'both',max_order_lots:'1',max_open_lots:'10',max_orders_per_minute:30};
const clone=(config:OperatorConfig):OperatorConfig=>structuredClone(config);

export function OperatorSettings({trading,ready,action,token,killed,openSources}:{trading:TradingControl;ready:boolean;action:Action;token:string;killed:boolean;openSources:()=>void}){
  const [draft,setDraft]=useState(()=>clone(trading.config));
  const [revision,setRevision]=useState(trading.revision),[baseline,setBaseline]=useState(()=>JSON.stringify(trading.config));
  const [tab,setTab]=useState<'Accounts'|'Symbol'|'Risk'>('Accounts');
  const conflict=trading.revision!==revision,dirty=JSON.stringify(draft)!==baseline;
  async function save(){await action('operator/settings',{revision,config:draft},'Settings saved. Read mode and emergency stop remain active.',result=>{const config=result.config as OperatorConfig;setDraft(clone(config));setBaseline(JSON.stringify(config));setRevision(Number(result.revision));});}
  function reload(){setDraft(clone(trading.config));setRevision(trading.revision);setBaseline(JSON.stringify(trading.config));}
  function exportSettings(){const url=URL.createObjectURL(new Blob([JSON.stringify({schema_version:1,config:draft},null,2)],{type:'application/json'}));const link=document.createElement('a');link.href=url;link.download='xaufut-settings.json';link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);}
  return <div className="operator-settings">
    <section className="panel safety-compact"><div className="safety-row"><h2>Safety</h2><div className="stop-controls"><strong>Emergency stop</strong><ToggleSwitch label="Emergency stop" on={killed} disabled={!ready} onChange={()=>void action('kill',{enabled:!killed},killed?'Stop off':'Stop on')}/></div><details className="readiness-menu"><summary>Trade checks ({trading.blockers.length})</summary><div className="readiness-grid">{trading.checks.map(check=><div className="readiness-item" key={check.name}><span className={check.ok?'check-result pass':'check-result'}>{check.ok?'Ready':'Blocked'}</span><span>{check.name}</span></div>)}</div></details></div>
      <div className="quick-limits"><DecimalInput label="Order limit (lots)" value={draft.risk.max_order_lots} positive onChange={v=>setDraft(d=>({...d,risk:{...d.risk,max_order_lots:v}}))}/><DecimalInput label="Exposure limit (lots)" value={draft.risk.max_open_lots} positive onChange={v=>setDraft(d=>({...d,risk:{...d.risk,max_open_lots:v}}))}/><IntegerInput label="Orders / min" value={draft.risk.max_orders_per_minute} min={1} max={10000} onChange={v=>setDraft(d=>({...d,risk:{...d.risk,max_orders_per_minute:v}}))}/><button type="button" className="primary" disabled={!ready||!dirty||conflict} onClick={()=>void save()}>Save limits</button></div>
    </section>
    <details className="advanced-safety"><summary>Accounts & advanced</summary>
    <section className="panel settings-editor"><div className="panel-heading"><div><h2>Bridge configuration</h2><p>Revision {revision} / {dirty?'Unsaved changes':'Saved settings'}</p></div><div className="button-row"><button type="button" onClick={exportSettings}>Export settings</button><button type="button" disabled={!ready||(!dirty&&!conflict)} onClick={reload}>Reload saved settings</button></div></div>
      {conflict&&<p role="alert" className="form-error">Settings changed in another session. Export your draft if needed, then reload before saving.</p>}
      <div className="settings-tabs" role="group" aria-label="Configuration sections">{(['Accounts','Symbol','Risk'] as const).map(name=><button key={name} type="button" aria-pressed={tab===name} onClick={()=>setTab(name)}>{name}</button>)}</div>
      {tab==='Accounts'&&<Accounts accounts={draft.accounts} onChange={accounts=>setDraft(d=>({...d,accounts}))} ready={ready} token={token}/>}
      {tab==='Symbol'&&<SymbolSettings value={draft.symbol} onChange={symbol=>setDraft(d=>({...d,symbol}))} ready={ready} openSources={openSources}/>}
      {tab==='Risk'&&<RiskSettings value={draft.risk} onChange={risk=>setDraft(d=>({...d,risk}))} ready={ready}/>}
      <div className="settings-save"><button type="button" className="primary" disabled={!ready||!dirty||conflict} onClick={()=>void save()}>Save all settings</button><span></span></div>
    </section></details>
  </div>;
}

function Accounts({accounts,onChange,ready,token}:{accounts:AccountPolicy[];onChange:(accounts:AccountPolicy[])=>void;ready:boolean;token:string}){
  const [form,setForm]=useState<AccountPolicy>(newAccount),[editing,setEditing]=useState<string|null>(null),[error,setError]=useState('');
  function reset(){setForm({...newAccount});setEditing(null);setError('');}
  function add(){
    if(!/^[0-9]{1,20}$/.test(form.login)||BigInt(form.login)<=0n){setError('Choose a positive MT5 account login.');return;}
    const normalized={...form,login:BigInt(form.login).toString()};
    if(accounts.some(a=>a.login===normalized.login&&a.login!==editing)){setError('This account is already listed. Edit its existing policy.');return;}
    onChange([...accounts.filter(a=>a.login!==editing),normalized]);reset();
  }
  return <><h3>MT5 client accounts</h3>
    <div className="table-wrap"><table><thead><tr><th scope="col">Login / label</th><th scope="col">Eligibility</th><th scope="col">Sides</th><th scope="col">Order / open lots</th><th scope="col">Orders / min</th><th scope="col">Actions</th></tr></thead><tbody>{accounts.length?accounts.map(a=><tr key={a.login}><td>{a.login}{a.label&&<small className="account-label">{a.label}</small>}</td><td>{a.enabled?'Eligible':'Disabled'}</td><td>{a.allowed_side}</td><td>{a.max_order_lots} / {a.max_open_lots}</td><td>{a.max_orders_per_minute}</td><td><div className="button-row"><button type="button" disabled={!ready} onClick={()=>{setEditing(a.login);setForm({...a});setError('');}}>Edit</button><button type="button" disabled={!ready} onClick={()=>onChange(accounts.map(row=>row.login===a.login?{...row,enabled:!row.enabled}:row))}>{a.enabled?'Disable':'Make eligible'}</button><button type="button" disabled={!ready} onClick={()=>{onChange(accounts.filter(row=>row.login!==a.login));if(editing===a.login)reset();}}>Remove</button></div></td></tr>):<tr><td colSpan={6} className="empty">No accounts configured. All accounts are excluded from trading.</td></tr>}</tbody></table></div>
    <form className="account-editor" onSubmit={e=>{e.preventDefault();add();}}><fieldset disabled={!ready}><legend>{editing?'Edit account policy':'Add an account policy'}</legend>
      <SearchSelect label="MT5 account login" kind="accounts" value={form.login} onChange={login=>setForm({...form,login})} disabled={!ready} token={token}/>
      <div className="fields two"><label>Account label<input maxLength={100} value={form.label} onChange={e=>setForm({...form,label:e.target.value})}/></label><label>Allowed client side<select value={form.allowed_side} onChange={e=>setForm({...form,allowed_side:e.target.value as AccountPolicy['allowed_side']})}><option value="both">BUY and SELL</option><option value="buy">BUY only</option><option value="sell">SELL only</option></select></label>
      <DecimalInput label="Account max order lots" value={form.max_order_lots} positive onChange={max_order_lots=>setForm({...form,max_order_lots})}/><DecimalInput label="Account max open lots" value={form.max_open_lots} positive onChange={max_open_lots=>setForm({...form,max_open_lots})}/><IntegerInput label="Account max orders per minute" value={form.max_orders_per_minute} min={1} max={10000} onChange={max_orders_per_minute=>setForm({...form,max_orders_per_minute})}/><label className="check-label"><input type="checkbox" checked={form.enabled} onChange={e=>setForm({...form,enabled:e.target.checked})}/>Eligible for trade mode</label></div>
      {error&&<p role="alert" className="form-error">{error}</p>}<div className="button-row"><button className="primary">{editing?'Update draft account':'Add to draft'}</button><button type="button" onClick={reset}>Clear account form</button></div>
    </fieldset></form>
  </>;
}

function SymbolSettings({value,onChange,ready,openSources}:{value:SymbolPolicy;onChange:(value:SymbolPolicy)=>void;ready:boolean;openSources:()=>void}){
  const decimalFields=[['lot_ounces','Ounces per MT5 lot'],['spot_ounces_per_contract','Spot ounces per contract'],['spot_quantity_step','Spot quantity step'],['future_ounces_per_contract','Futures ounces per contract'],['future_quantity_step','Futures quantity step']] as const;
  return <><div className="panel-heading"><div><h3>XAUFUT symbol</h3></div><button type="button" onClick={openSources}>Configure LP sources</button></div><fieldset disabled={!ready}><label className="check-label"><input type="checkbox" checked={value.enabled} onChange={e=>onChange({...value,enabled:e.target.checked})}/>Symbol eligible for trade mode</label><div className="fields two">{decimalFields.map(([key,label])=><DecimalInput key={key} label={label} positive value={value[key]} onChange={v=>onChange({...value,[key]:v})}/>)}</div>
      <p className="sizing-preview">One-lot sizing preview: {format(value.lot_ounces)} oz / spot {format(Number(value.lot_ounces)/Number(value.spot_ounces_per_contract))} contracts / futures {format(Number(value.lot_ounces)/Number(value.future_ounces_per_contract))} contracts. This preview does not certify step compatibility.</p>
      <h3>Leg directions</h3><div className="fields two">{([['buy_spot_side','Client BUY / spot leg'],['buy_future_side','Client BUY / futures leg'],['sell_spot_side','Client SELL / spot leg'],['sell_future_side','Client SELL / futures leg']] as const).map(([key,label])=><label key={key}>{label}<select value={value[key]} onChange={e=>onChange({...value,[key]:e.target.value as 'buy'|'sell'})}><option value="buy">BUY</option><option value="sell">SELL</option></select></label>)}</div>
      <h3>Quote protection</h3><div className="fields">{([['min_spread_floor','Minimum spread floor'],['min_basis','Minimum absolute basis'],['max_basis','Maximum absolute basis']] as const).map(([key,label])=><DecimalInput key={key} label={label} value={value[key]} positive={key==='max_basis'} onChange={v=>onChange({...value,[key]:v})}/>)}</div>
      <h3>Futures rollover</h3><div className="fields"><label>Next futures LP symbol<input maxLength={100} value={value.next_future_symbol} onChange={e=>onChange({...value,next_future_symbol:e.target.value})}/></label><label>Roll block start (UTC)<input placeholder="2026-12-01T20:00:00Z" value={value.roll_start_utc??''} onChange={e=>onChange({...value,roll_start_utc:e.target.value||null})}/></label><label>Roll block end (UTC)<input placeholder="2026-12-01T21:00:00Z" value={value.roll_end_utc??''} onChange={e=>onChange({...value,roll_end_utc:e.target.value||null})}/></label></div>
    </fieldset></>;
}
function RiskSettings({value,onChange,ready}:{value:RiskPolicy;onChange:(value:RiskPolicy)=>void;ready:boolean}){
  return <fieldset disabled={!ready}><legend>Global execution limits</legend>
    <div className="fields">{([['max_order_lots','Global max order lots'],['max_open_lots','Global max open lots'],['max_slippage','Maximum slippage (price units)'],['max_price_deviation','Maximum client price deviation'],['max_reject_rate','Maximum reject rate (0 to 1)']] as const).map(([key,label])=><DecimalInput key={key} label={label} value={value[key]} positive={key==='max_order_lots'||key==='max_open_lots'} onChange={v=>onChange({...value,[key]:v})}/>)}</div>
    <div className="fields">{([['max_orders_per_minute','Global max orders per minute',1,10000],['leg_timeout_ms','Per-leg timeout (ms)',100,60000],['unwind_retries','Maximum unwind attempts',1,10],['recovery_hold_ms','Clean recovery hold (ms)',0,600000],['reject_window_seconds','Reject rolling window (seconds)',1,3600],['reject_minimum_samples','Minimum reject samples',1,10000]] as const).map(([key,label,min,max])=><IntegerInput key={key} label={label} value={value[key]} min={min} max={max} onChange={v=>onChange({...value,[key]:v})}/>)}</div>
    <h3>Trading hours</h3><div className="fields two"><label>Trading start (UTC)<input type="time" required value={value.trading_start_utc} onChange={e=>onChange({...value,trading_start_utc:e.target.value})}/></label><label>Trading end (UTC)<input type="time" required value={value.trading_end_utc} onChange={e=>onChange({...value,trading_end_utc:e.target.value})}/></label></div>
  </fieldset>;
}
function DecimalInput({label,value,onChange,positive=false}:{label:string;value:string;onChange:(value:string)=>void;positive?:boolean}){return <label>{label}<input type="number" step="0.00000001" min={positive?'0.00000001':'0'} required value={value} onChange={e=>onChange(e.target.value)}/></label>;}
function IntegerInput({label,value,onChange,min,max}:{label:string;value:number;onChange:(value:number)=>void;min:number;max:number}){return <label>{label}<input type="number" step="1" min={min} max={max} required value={Number.isNaN(value)?'':value} onChange={e=>onChange(e.target.value===''?NaN:Number(e.target.value))}/></label>;}
