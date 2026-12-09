type Job={id:string;kind:string;status:string;exposure_resolved?:boolean;close_observation?:{status:string};result?:{results?:({request_id?:string}|null)[]}};
export function executionWarnings<T extends Job>(jobs:T[]):T[]{
  const unresolved=jobs.filter(job=>!job.exposure_resolved&&(['pending','opening','closing','uncertain','partially_closed'].includes(job.status)||job.close_observation?.status==='attention'));
  const children=new Set(unresolved.filter(job=>job.kind!=='pair').flatMap(job=>(job.result?.results??[]).flatMap(row=>row?.request_id?[row.request_id]:[])));
  return unresolved.filter(job=>job.kind!=='pair'||!children.has(job.id));
}
export function executionFailureText(error?:string):string{
  if(!error)return 'Trade request failed';
  if(error.includes('neither order was sent')&&/quote.*(stale|unavailable|fresh)|fresh.*quote|quote clock/i.test(error))return 'Not sent: waiting for fresh MT5 prices';
  return error.length>140?error.slice(0,137)+'…':error;
}
