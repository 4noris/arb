type Job={id:string;status:string;created_at:number};
export function retainExecutionJobs<T extends Job>(jobs:T[],limit=100):T[]{
  let terminal=0;
  return [...jobs].sort((a,b)=>b.created_at-a.created_at).filter(job=>['pending','opening','closing','uncertain','partially_closed'].includes(job.status)||terminal++<limit);
}
export function ambiguousHttpStatus(status:number){return status>=500||status===408;}
