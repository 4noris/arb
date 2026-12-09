import {retainExecutionJobs,ambiguousHttpStatus} from './execution-history';
import {useCallback,useEffect,useRef,useState} from 'react';
export type ExecutionLeg={connection:string;account:string;symbol:string;side:'buy'|'sell';lots:string;position_id?:string;deviation_points?:number};
export type ExecutionJob={id:string;kind:string;operation:string;status:string;error?:string;positions:{account:string;ticket:string}[];payload:{legs:ExecutionLeg[]};result?:any;created_at:number;completed_at?:number;exposure_resolved?:boolean;close_observation?:{status:string;message?:string};recovery?:{status:string;message?:string}};
export const positionKey=(account:string,ticket:string)=>account+':'+ticket;
const running=(job:ExecutionJob)=>['pending','closing','opening'].includes(job.status);
export function useExecutionRequests(token:string,authorized:boolean){
  const observedIds=useRef(new Set<string>()),inFlight=useRef(new Set<string>());
  const latest=useRef<{instance:string;version:number}|null>(null),retired=useRef(new Set<string>());
  const [connected,setConnected]=useState(false);
  const [jobs,setJobs]=useState<ExecutionJob[]>([]);
  const [reserved,setReserved]=useState<{account:string;ticket:string;request_id:string}[]>([]);
  const local=useRef(new Map<string,ExecutionJob>());
  const refresh=useRef<()=>void>(()=>{});
  const merge=useCallback((items:ExecutionJob[],authoritative=false)=>{
    if(authoritative)for(const item of items){local.current.delete(item.id);observedIds.current.add(item.id);}
    const kept=new Set(retainExecutionJobs([...local.current.values()]).map(job=>job.id));
    for(const [id] of local.current)if(!kept.has(id))local.current.delete(id);
    if(observedIds.current.size>4096)for(const id of observedIds.current){if(!inFlight.current.has(id))observedIds.current.delete(id);if(observedIds.current.size<=4096)break;}
    const optimistic=[...local.current.values()];
    setJobs(current=>{const byId=new Map((authoritative?items:[...current,...items]).map(job=>[job.id,job]));for(const job of optimistic)byId.set(job.id,job);const next=retainExecutionJobs([...byId.values()]);return JSON.stringify(current)===JSON.stringify(next)?current:next;});
  },[]);
  const accept=useCallback((data:{instance:string;version:number;items:ExecutionJob[];positions:typeof reserved})=>{
    if(!Array.isArray(data.items)||!Array.isArray(data.positions)||retired.current.has(data.instance))return;
    if(latest.current?.instance===data.instance&&data.version<latest.current.version)return;
    if(latest.current&&latest.current.instance!==data.instance)retired.current.add(latest.current.instance);
    latest.current={instance:data.instance,version:data.version};merge(data.items,true);
    setReserved(current=>JSON.stringify(current)===JSON.stringify(data.positions)?current:data.positions);
  },[merge]);
  useEffect(()=>{
    if(!authorized)return;
    const abort=new AbortController();let timer:ReturnType<typeof setTimeout>|undefined;let fetching=false;
    async function poll(){
      if(fetching||abort.signal.aborted)return;fetching=true;clearTimeout(timer);
      try{const response=await fetch('/api/manual-trade/requests',{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])});
        if(response.ok){const data=await response.json();if(!abort.signal.aborted){for(const [identity,job] of local.current){if(job.status==='uncertain'&&!data.items.some((item:ExecutionJob)=>item.id===identity)){try{const recovered=await fetch('/api/manual-trade/requests/'+encodeURIComponent(identity)+'/recover',{method:'POST',headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])});if(recovered.ok)data.items.push(await recovered.json());}catch{/* Retry when this connection recovers. */}}}accept(data);setConnected(true);}}
      }catch{/* Preserve request identities and reservations until authoritative recovery. */}
      finally{fetching=false;if(!abort.signal.aborted)timer=setTimeout(poll,2000);}
    }
    refresh.current=()=>{void poll();};void poll();
    return()=>{abort.abort();clearTimeout(timer);refresh.current=()=>{};};
  },[token,authorized,accept]);
  useEffect(()=>{
    if(!authorized)return;
    let stopped=false,ws:WebSocket,timer:ReturnType<typeof setTimeout>|undefined;
    function connect(){
      if(stopped)return;
      ws=new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/execution-requests`);const session=ws;
      ws.onopen=()=>{if(!stopped&&ws===session)session.send(JSON.stringify({token}));};
      ws.onmessage=event=>{if(stopped||ws!==session)return;try{const data=JSON.parse(event.data);if(data.type==='execution_requests'){accept(data);setConnected(true);}}catch{session.close();}};
      ws.onclose=()=>{if(stopped||ws!==session)return;setConnected(false);timer=setTimeout(connect,1000);};
    }
    connect();return()=>{stopped=true;clearTimeout(timer);ws.close();};
  },[token,authorized,accept]);
  const submit=useCallback(async(kind:'pair'|'batch'|'close_all',payload:Record<string,unknown>,legs:ExecutionLeg[])=>{
    const id=String(payload.request_id??payload.batch_id);
    const locked=new Set(reserved.map(row=>positionKey(row.account,row.ticket)));
    for(const job of local.current.values())if(running(job)||['uncertain','partially_closed'].includes(job.status))for(const row of job.positions)locked.add(positionKey(row.account,row.ticket));
    const candidates=kind==='close_all'?legs.filter(leg=>!leg.position_id||!locked.has(positionKey(leg.account,leg.position_id))):legs;
    if(!candidates.length||kind!=='close_all'&&candidates.some(leg=>leg.position_id&&locked.has(positionKey(leg.account,leg.position_id))))return;
    const job:ExecutionJob={id,kind,operation:candidates.every(leg=>leg.position_id)?'close':'open',status:'pending',created_at:Date.now()/1000,payload:{legs:candidates},positions:candidates.flatMap(leg=>leg.position_id?[{account:leg.account,ticket:leg.position_id}]:[])};
    local.current.set(id,job);inFlight.current.add(id);merge(jobs);
    try{const response=await fetch('/api/manual-trade/requests',{method:'POST',headers:{...(token?{Authorization:'Bearer '+token}:{}),'Content-Type':'application/json'},body:JSON.stringify({kind,payload:kind==='close_all'?{...payload,legs:candidates}:payload}),signal:AbortSignal.timeout(10000)});
      if(response.ok){const accepted=await response.json();if(!observedIds.current.has(id)){local.current.set(id,accepted);merge([accepted]);}}
      else{if(ambiguousHttpStatus(response.status))throw new Error('Execution response is ambiguous');const data=await response.json();local.current.set(id,{...job,status:'failed',error:typeof data.detail==='string'?data.detail:'Request refused'});merge(jobs);}
    }catch{
      if(observedIds.current.has(id)){refresh.current();return;}
      local.current.set(id,{...job,status:'uncertain',error:'Connection interrupted. Checking the saved request; do not retry these tickets.'});merge(jobs);
      try{const response=await fetch('/api/manual-trade/requests/'+encodeURIComponent(id)+'/recover',{method:'POST',headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.timeout(5000)});if(response.ok){const recovered=await response.json();local.current.set(id,recovered);merge([recovered]);}}catch{/* Keep only these tickets reserved until the connection returns. */}
    }
    finally{inFlight.current.delete(id);}
    refresh.current();
  },[token,reserved,jobs,merge]);
  const locks:Record<string,string>={};
  for(const row of reserved)locks[positionKey(row.account,row.ticket)]=row.request_id;
  for(const job of jobs)if(running(job)||job.status==='uncertain'||job.status==='partially_closed')for(const row of job.positions)if(!job.result)locks[positionKey(row.account,row.ticket)]=job.id;
  return {jobs,locks,submit,connected,refresh:()=>refresh.current()};
}
