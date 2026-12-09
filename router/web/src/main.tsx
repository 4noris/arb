import React,{useCallback,useEffect,useRef,useState} from 'react';
import {createRoot} from 'react-dom/client';

import {Symbols} from './symbols';
import {DualTrade} from './dual-trade';
import {ModeControl} from './mode-control';
import {ConnectionStatus} from './connection-status';
import {ThemeSwitch} from './theme-switch';
import {type State,type Action} from './shared';
import './simple.css';
type Page='Symbols'|'Dual Trade'|'Arbitrage'|'Connections'|'Safety'|'Logs';
const Arbitrage=React.lazy(()=>import('./arbitrage').then(module=>({default:module.Arbitrage})));
const Logs=React.lazy(()=>import('./logs').then(module=>({default:module.Logs})));
const Connections=React.lazy(()=>import('./connections').then(module=>({default:module.Connections})));
const OperatorSettings=React.lazy(()=>import('./operator-settings').then(module=>({default:module.OperatorSettings})));
function App(){
  const [visited,setVisited]=useState<Page[]>(['Dual Trade']);
  function openPage(next:Page){setPage(next);setVisited(current=>current.includes(next)?current:[...current,next]);}
  const [page,setPage]=useState<Page>('Dual Trade'),[token,setToken]=useState(''),[input,setInput]=useState('');
  const [connected,setConnected]=useState(false),[state,setState]=useState<State|null>(null);
  const [localAccess,setLocalAccess]=useState(false),[checkingAccess,setCheckingAccess]=useState(true);
  const [error,setError]=useState(''),[connectionError,setConnectionError]=useState(''),[notice,setNotice]=useState(''),[busy,setBusy]=useState(false);
  const working=useRef(false);
  useEffect(()=>{
    let stopped=false;let timer:ReturnType<typeof setTimeout>|undefined;let controller:AbortController|undefined;
    async function check(){
      controller=new AbortController();
      const timeout=setTimeout(()=>controller?.abort(),5000);
      try{const response=await fetch('/api/access',{signal:controller.signal});if(!response.ok)throw new Error();const data=await response.json();if(!stopped){setLocalAccess(data.connected===true);setCheckingAccess(false);setConnectionError('');}}
      catch{if(!stopped){setConnectionError('Dashboard is restarting or offline. Reconnecting automatically…');timer=setTimeout(check,2000);}}
      finally{clearTimeout(timeout);}
    }
    check();return()=>{stopped=true;clearTimeout(timer);controller?.abort();};
  },[]);
  useEffect(()=>{
    if(!token&&!localAccess)return;let stopped=false;let socket:WebSocket|undefined;let retry:ReturnType<typeof setTimeout>|undefined;let lastMessage=Date.now();
    async function connect(){
      if(stopped)return;
      if(localAccess&&!token){
        try{const response=await fetch('/api/access',{signal:AbortSignal.timeout(5000)});if(!response.ok)throw new Error();const data=await response.json();if(stopped)return;if(!data.connected){setLocalAccess(false);setConnectionError('Local automatic access is unavailable.');return;}}
        catch{if(!stopped)retry=setTimeout(connect,2000);return;}
      }
      if(stopped)return;
      socket=new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws`);
      const session=socket;
      socket.onopen=()=>{if(!stopped&&socket===session)session.send(JSON.stringify({token}));};
      socket.onmessage=e=>{if(!stopped&&socket===session){lastMessage=Date.now();let packet;try{packet=JSON.parse(e.data);}catch{setConnectionError('Invalid dashboard update. Reconnecting...');session.close();return;}if(packet.type==='quotes')setState(current=>{if(!current?.synthetics||current.synthetics.revision!==packet.revision)return current;const updates=new Map<string,Partial<import('./shared').SyntheticRow>>((packet.updates??[]).map((row:{name:string})=>[row.name,row]));return {...current,synthetics:{...current.synthetics,symbols:current.synthetics.symbols.map(row=>({...row,...updates.get(row.name)}))}};});else setState(current=>({...packet,trading:{...packet.trading,config:packet.trading?.config??current?.trading?.config}}));setConnected(true);setConnectionError('');}};
      socket.onclose=e=>{if(stopped||socket!==session)return;setConnected(false);if(e.code===1008&&!localAccess){setState(null);setConnectionError('Access key not accepted. Check it and connect again.');setToken('');}else{setConnectionError('Dashboard connection lost. Reconnecting automatically… Displayed data may be stale.');retry=setTimeout(connect,2000);}};
      socket.onerror=()=>{if(!stopped&&socket===session)setConnected(false);};
    }
    const watchdog=setInterval(()=>{if(socket?.readyState===WebSocket.OPEN&&Date.now()-lastMessage>15000){setConnected(false);socket.close();}},3000);
    connect();return()=>{stopped=true;clearTimeout(retry);clearInterval(watchdog);socket?.close();};
  },[token,localAccess]);
  const action=useCallback<Action>(async(path,body,message,onSuccess)=>{
    if(working.current)return false;working.current=true;setBusy(true);setError('');setNotice('');
    try{const response=await fetch('/api/'+path,{method:'POST',headers:{...(token?{Authorization:'Bearer '+token}:{}),'Content-Type':'application/json'},body:JSON.stringify(body),signal:AbortSignal.timeout(15000)});const data=await response.json();if(!response.ok)throw new Error(response.status===403?'An operator access key is required.':typeof data.detail==='string'?data.detail:Array.isArray(data.detail)?data.detail.map((d:{loc?:string[];msg?:string})=>`${d.loc?.slice(1).join('.')??'Settings'}: ${d.msg??'Invalid value'}`).join('; '):'Check the form values and try again.');onSuccess?.(data);setNotice(message);try{const fresh=await fetch('/api/state',{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.timeout(3000)});if(fresh.ok)setState(await fresh.json());}catch{/* Status WebSocket will refresh the header. */}return true;}
    catch(e){setError(e instanceof Error?e.message:'Connection failed. Please retry.');return false;}
    finally{working.current=false;setBusy(false);}
  },[token]);
  const ready=connected&&!busy&&state?.access_role==='operator';
  const mt5=state?.connections.mt5,bridge=state?.connections.bridge;
  return <div className="app"><header className="app-header"><div><h1>MT5 Bridge</h1></div><div className="header-actions"><ThemeSwitch/><ConnectionStatus service="mt5" status={connected?(mt5?.status??'connecting'):'disconnected'}/><ConnectionStatus service="bridge" status={connected?(bridge?.status??'not_configured'):'disconnected'}/>{state?.trading&&<ModeControl trading={state.trading} ready={!!ready} action={action} compact/>}<form method="post" action="/logout"><button type="submit">Lock</button></form></div></header>
    <nav className="main-tabs" aria-label="Main navigation">{(['Symbols','Dual Trade','Arbitrage','Connections','Safety','Logs'] as const).map(name=><button key={name} aria-current={page===name?'page':undefined} onClick={()=>openPage(name)}>{name}</button>)}</nav>
    <main>
      {!connected&&(checkingAccess||localAccess)&&<p role="status">Connecting to bridge...</p>}
      {!connected&&!state&&!checkingAccess&&!localAccess&&<section className="panel"><h2>Workspace access</h2><form onSubmit={e=>{e.preventDefault();setConnectionError('');setToken(input.trim());}}><label>Access key<input type="password" required autoComplete="off" value={input} onChange={e=>setInput(e.target.value)}/></label><button className="primary" disabled={!!token}>{token?'Connecting...':'Connect'}</button></form></section>}
      {connectionError&&<p role="alert" className="alert">{connectionError}</p>}
      {error&&<div role="alert" className="alert error">{error}<button type="button" aria-label="Dismiss error" onClick={()=>setError('')}>Dismiss</button></div>}
      {notice&&<div role="status" className="alert success">{notice}<button type="button" aria-label="Dismiss message" onClick={()=>setNotice('')}>Dismiss</button></div>}
      {page==='Logs'&&state&&<React.Suspense fallback={<p>Loading logs...</p>}><Logs token={token}/></React.Suspense>}
      {page==='Symbols'&&<Symbols data={state?.synthetics} publishing={state?.publishing} connected={connected} ready={!!ready} action={action} token={token}/>}
      <div hidden={page!=='Dual Trade'}>{visited.includes('Dual Trade')&&state&&<DualTrade token={token} authorized={state.access_role==='operator'} ready={!!ready} action={action} active={page==='Dual Trade'}/>}</div>
      <div hidden={page!=='Arbitrage'}><React.Suspense fallback={<p>Loading arbitrage...</p>}>{visited.includes('Arbitrage')&&state&&<Arbitrage token={token} manualRevision={state.trading?.manual_revision??0} ready={!!ready} action={action} active={page==='Arbitrage'}/>}</React.Suspense></div>
      <div hidden={page!=='Connections'}><React.Suspense fallback={<p>Loading connection settings...</p>}>{visited.includes('Connections')&&state&&<Connections state={state} ready={!!ready} action={action} connected={connected}/>}</React.Suspense></div>
      <div hidden={page!=='Safety'}><React.Suspense fallback={<p>Loading safety controls...</p>}>{visited.includes('Safety')&&state?.trading&&<OperatorSettings trading={state.trading} ready={!!ready} action={action} token={token} killed={state.killed} openSources={()=>openPage('Symbols')}/>}</React.Suspense></div>
    </main><footer><span>{connected?'Dashboard connected':'Dashboard disconnected'}</span><span>{page==='Dual Trade'?'Manual MT5 account trading':state?.trading?.effective_mode==='trade'?'Trade':'Read'}</span></footer>
  </div>;
}
createRoot(document.getElementById('root')!).render(<React.StrictMode><App/></React.StrictMode>);
