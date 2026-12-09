import {useCallback,useEffect,useRef,useState} from 'react';

// Presentation only: retain one newest message per frame, never queue ticks.
// Execution decisions remain on the server and are never frame-throttled.
export function useFrameState<T>(initial:T):[T,(next:T)=>void]{
  const [value,setValue]=useState(initial),latest=useRef(initial),frame=useRef<number|null>(null);
  const publish=useCallback((next:T)=>{
    latest.current=next;
    if(frame.current===null)frame.current=requestAnimationFrame(()=>{frame.current=null;setValue(latest.current);});
  },[]);
  useEffect(()=>()=>{if(frame.current!==null){cancelAnimationFrame(frame.current);frame.current=null;}},[]);
  return [value,publish];
}

// One expiry notification per received message, rather than a render timer.
export function useStreamFreshness(received:number,ttl:number,enabled:boolean){
  const [expired,setExpired]=useState(-1);
  useEffect(()=>{
    if(!enabled||!received)return;
    const timer=setTimeout(()=>setExpired(received),Math.max(0,received+ttl-performance.now())+1);
    return()=>clearTimeout(timer);
  },[received,ttl,enabled]);
  return enabled&&received>0&&expired!==received&&performance.now()-received<=ttl;
}
