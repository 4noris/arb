import {useState} from 'react';
import type {State,Action} from './shared';
import {ConnectionStatus} from './connection-status';
import {ToggleSwitch} from './toggle-switch';

export function Connections({state,ready,action,connected}:{state:State;ready:boolean;action:Action;connected:boolean}){
  const [mt5,setMT5]=useState({server:state.settings.mt5.server,login:String(state.settings.mt5.login||''),password:''});
  const [bridge,setBridge]=useState({endpoint:state.settings.bridge.server&&state.settings.bridge.port?`${state.settings.bridge.server}:${state.settings.bridge.port}`:'',username:state.settings.bridge.username,password:''});
  const online=connected&&state.connections.bridge.status==='connected';
  return <section className="panel connections-compact">
    <form className="connection-row" onSubmit={async e=>{e.preventDefault();if(await action('connections/mt5',{...mt5,login:Number(mt5.login)},'MT5 saved'))setMT5(v=>({...v,password:''}));}}>
      <ConnectionStatus service="mt5" status={connected?state.connections.mt5.status:'disconnected'}/>
      <label><span className="sr-only">MT5 server</span><input aria-label="MT5 server" required value={mt5.server} placeholder="IP:port" onChange={e=>setMT5({...mt5,server:e.target.value})}/></label>
      <label className="login-field"><span className="sr-only">Manager login</span><input aria-label="Manager login" type="number" min="1" required value={mt5.login} placeholder="Login" onChange={e=>setMT5({...mt5,login:e.target.value})}/></label>
      <label><span className="sr-only">Manager password</span><input aria-label="Manager password" type="password" autoComplete="new-password" required={!state.settings.mt5.password_saved} placeholder={state.settings.mt5.password_saved?'Saved password':'Password'} value={mt5.password} onChange={e=>setMT5({...mt5,password:e.target.value})}/></label>
      <button className="primary" disabled={!ready}>Save</button><button type="button" disabled={!ready} onClick={()=>void action('connections/mt5/reconnect',{},'Reconnecting')}>Reconnect</button>
    </form>
    {state.connections.mt5.error&&<p role="alert" className="form-error">{state.connections.mt5.error}</p>}
    <form className="connection-row" onSubmit={async e=>{e.preventDefault();if(await action('connections/bridge',bridge,'Bridge saved'))setBridge(v=>({...v,password:''}));}}>
      <ConnectionStatus service="bridge" status={connected?state.connections.bridge.status:'disconnected'}/>
      <label><span className="sr-only">Bridge endpoint</span><input aria-label="Bridge endpoint" required value={bridge.endpoint} placeholder="IP:port" onChange={e=>setBridge({...bridge,endpoint:e.target.value})}/></label>
      <label className="login-field"><span className="sr-only">Bridge username</span><input aria-label="Bridge username" required value={bridge.username} placeholder="Username" onChange={e=>setBridge({...bridge,username:e.target.value})}/></label>
      <label><span className="sr-only">Bridge password</span><input aria-label="Bridge password" type="password" autoComplete="new-password" placeholder={state.settings.bridge.password_saved?'Saved password':'Password'} value={bridge.password} onChange={e=>setBridge({...bridge,password:e.target.value})}/></label>
      <button className="primary" disabled={!ready}>Save</button><ToggleSwitch label="Bridge connection" on={online} disabled={!ready||!state.settings.bridge.server||!state.settings.bridge.port} onChange={()=>void action(online?'connections/bridge/disconnect':'connections/bridge/connect',{},online?'Bridge paused':'Connecting')}/>
    </form>
    {state.connections.bridge.error&&<p role="alert" className="form-error">{state.connections.bridge.error}</p>}
  </section>;
}
