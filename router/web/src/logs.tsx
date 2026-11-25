import {useEffect,useState} from 'react';
import {ToggleSwitch} from './toggle-switch';
type LogEntry={id:string;time:number;level:string;event:string;message:string};
export function Logs({token}:{token:string}){
  const [entries,setEntries]=useState<LogEntry[]>([]),[live,setLive]=useState(true),[query,setQuery]=useState(''),[error,setError]=useState(''),[refresh,setRefresh]=useState(0);
  useEffect(()=>{
    let stopped=false;let timer:ReturnType<typeof setTimeout>|undefined;
    const controller=new AbortController();
    async function load(){
      try{const response=await fetch('/api/logs?limit=200',{headers:token?{Authorization:'Bearer '+token}:{},signal:AbortSignal.any([controller.signal,AbortSignal.timeout(5000)])});if(!response.ok)throw new Error('Logs unavailable');const data=await response.json();if(!stopped){setEntries(data.events);setError('');}}
      catch(e){if(!stopped)setError(e instanceof Error?e.message:'Logs unavailable');}
      finally{if(!stopped&&live)timer=setTimeout(load,2000);}
    }
    void load();return()=>{stopped=true;controller.abort();clearTimeout(timer);};
  },[token,live,refresh]);
  const search=query.trim().toLowerCase();
  const rows=entries.filter(row=>!search||(row.level+' '+row.event+' '+row.message).toLowerCase().includes(search));
  return <section className="panel logs-panel"><div className="panel-heading"><h2>Logs</h2><div className="log-controls"><input aria-label="Find logs" placeholder="Find logs" value={query} onChange={e=>setQuery(e.target.value)}/><ToggleSwitch label="Live logs" on={live} onChange={()=>setLive(value=>!value)}/><button onClick={()=>setRefresh(value=>value+1)}>Refresh</button></div></div>{error&&<p role="alert">{error}</p>}<div className="table-wrap"><table><thead><tr><th scope="col">Time</th><th scope="col">Level</th><th scope="col">Event</th><th scope="col">Message</th></tr></thead><tbody>{rows.map(row=><tr key={row.id}><td className="log-time"><time dateTime={new Date(row.time*1000).toISOString()}>{new Date(row.time*1000).toLocaleString()}</time></td><td><span className={row.level==='warning'?'pill log-warning':'pill muted'}>{row.level}</span></td><td>{row.event.replaceAll('_',' ')}</td><td>{row.message}</td></tr>)}{!rows.length&&<tr><td colSpan={4} className="empty">{search?'No matching logs':'No events'}</td></tr>}</tbody></table></div></section>;
}
