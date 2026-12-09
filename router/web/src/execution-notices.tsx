import {memo,useEffect,useRef,useState} from 'react';
import type {ExecutionJob} from './execution-requests';
import {executionFailureText} from './execution-warnings';

export const ExecutionNotices=memo(function ExecutionNotices({jobs}:{jobs:ExecutionJob[]}){
  const previous=useRef<Map<string,string>|null>(null);
  const [notices,setNotices]=useState<{id:string;text:string;error:boolean;expires:number}[]>([]);
  useEffect(()=>{
    if(!jobs.length)return;
    const before=previous.current;
    previous.current=new Map(jobs.map(job=>[job.id,job.status+':'+(job.recovery?.status??'')]));
    if(!before)return; // Historical results belong in the log, not new toasts.
    const updates=jobs.filter(job=>before.get(job.id)!==job.status+':'+(job.recovery?.status??'')&&(['filled','placed','closed','failed','cancelled'].includes(job.status)||job.recovery?.status==='recovered'));
    if(updates.length)setNotices(current=>[...current.filter(item=>!updates.some(job=>job.id===item.id)),...updates.map(job=>({
      id:job.id,text:job.recovery?.status==='recovered'?'Exposure resolved':job.status==='placed'?'Limit orders placed':job.status==='filled'?'Trades placed':job.status==='closed'?'Positions closed':job.status==='cancelled'?'Request cancelled':executionFailureText(job.error),
      error:job.status==='failed',expires:Date.now()+5000,
    }))].slice(-3));
  },[jobs]);
  useEffect(()=>{
    if(!notices.length)return;
    const timer=setTimeout(()=>setNotices(current=>current.filter(item=>item.expires>Date.now())),Math.max(0,Math.min(...notices.map(item=>item.expires))-Date.now()));
    return()=>clearTimeout(timer);
  },[notices]);
  return <>
    {notices.length>0&&<div className="execution-toasts" aria-label="Execution notifications" aria-live="polite">{notices.map(item=><div className={item.error?'execution-toast negative':'execution-toast'} key={item.id}>
      <span title={item.id}>{item.text}</span><button type="button" aria-label="Dismiss notification" onClick={()=>setNotices(current=>current.filter(row=>row.id!==item.id))}>&times;</button>
    </div>)}</div>}
    {jobs.length>0&&<details className="execution-log"><summary>Execution log ({jobs.length})</summary><div className="execution-log-rows">{jobs.map(job=><div key={job.id}>
      <span>{job.operation==='close'?'Close':'Open'} {job.id}: {job.exposure_resolved?'Exposure resolved':job.status.replaceAll('_',' ')}{!job.exposure_resolved&&job.recovery?' / Recovery: '+job.recovery.status:''}</span>
      {job.exposure_resolved?<details><summary>Original result: {job.status.replaceAll('_',' ')}</summary>{job.error&&<span>{job.error}</span>}</details>:job.error&&<span className="negative"> ? {job.error}</span>}
    </div>)}</div></details>}
  </>;
});
