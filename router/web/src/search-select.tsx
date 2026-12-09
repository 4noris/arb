import {useEffect,useId,useState} from 'react';
type Option={value:string;label:string;detail:string};
type Results={items:Option[];total:number;matched:number;has_more:boolean;updated_at:number|null;error:string|null;hint?:string|null;connection:string};

export function SearchSelect({label,kind,value,onChange,disabled=false,token='',allowAny=false,allowManual=true,compact=false,endpoint='mt5',provider='',account='',required=true}:{label:string;kind:'accounts'|'groups'|'symbols'|'providers';value:string;onChange:(value:string)=>void;disabled?:boolean;token?:string;allowAny?:boolean;allowManual?:boolean;compact?:boolean;endpoint?:'mt5'|'bridge'|'directory';provider?:string;account?:string;required?:boolean}){
  const id=useId(),[open,setOpen]=useState(false),[query,setQuery]=useState(''),[active,setActive]=useState(0);
  const [results,setResults]=useState<Results|null>(null),[loading,setLoading]=useState(false),[error,setError]=useState('');
  useEffect(()=>{
    if(!open||disabled)return;
    const controller=new AbortController();
    setLoading(true);setError('');setResults(null);setActive(0);
    const timer=setTimeout(()=>{
      fetch(`/api/${endpoint}/options?kind=${kind}&provider=${encodeURIComponent(provider)}&account=${encodeURIComponent(account)}&q=${encodeURIComponent(query)}&limit=${endpoint==='directory'?20:50}`,{headers:token?{Authorization:'Bearer '+token}:{},signal:controller.signal})
        .then(async response=>{const data=await response.json();if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Unable to load choices');return data as Results;})
        .then(data=>{if(!controller.signal.aborted){setResults(data);setLoading(false);}})
        .catch(failure=>{if(!controller.signal.aborted){setError(failure instanceof Error?failure.message:'Unable to load choices.');setLoading(false);}});
    },150);
    return()=>{clearTimeout(timer);controller.abort();};
  },[open,query,kind,disabled,token,endpoint,provider,account]);
  const items=results?.items??[];
  function select(option:Option){onChange(option.value);setQuery(option.value);setOpen(false);}
  return <div className="search-select" onBlur={e=>{if(!e.currentTarget.contains(e.relatedTarget))setOpen(false);}}>
    <label htmlFor={id}>{label}</label><div className="search-input"><input id={id} role="combobox" aria-autocomplete="list" aria-expanded={open} aria-controls={id+'-list'} aria-activedescendant={open&&items[active]?id+'-option-'+active:undefined}
      autoComplete="off" required={required} disabled={disabled} value={open?query:value} placeholder={endpoint==='directory'&&kind==='accounts'?'Exact login or prefix*':`Search ${kind}...`}
      onFocus={()=>{setQuery(value);setOpen(true);}} onChange={e=>{setQuery(e.target.value);onChange('');setOpen(true);setActive(0);}}
      onKeyDown={e=>{if(e.key==='Escape'){e.preventDefault();setOpen(false);}else if(e.key==='ArrowDown'||e.key==='ArrowUp'){e.preventDefault();if(!open){setQuery(value);setOpen(true);}else setActive(i=>items.length?(i+(e.key==='ArrowDown'?1:-1)+items.length)%items.length:0);}else if(e.key==='Enter'&&open){e.preventDefault();if(items[active])select(items[active]);}}}/>
      <button type="button" disabled={disabled} aria-label={'Browse '+label} aria-expanded={open} onClick={()=>{setQuery('');setOpen(o=>!o);}}>⌄</button></div>
    {open&&!disabled&&<div className="search-dropdown"><div className="search-meta" role="status" hidden={compact&&!loading&&!error&&!results?.error&&!results?.hint}>{loading?'Loading…':error||results?.error||results?.hint||(results?.updated_at?`${results.matched} matching ${kind}${results.has_more?' · Showing first 50; type to narrow':''}`:'Waiting for MT5 directory…')}</div>
      {results?.updated_at&&results.connection!=='connected'&&<div className="search-meta">Saved directory; MT5 is {results.connection}.</div>}
      <div id={id+'-list'} role="listbox" aria-label={label+' results'} className="search-options">{items.map((item,i)=><button id={id+'-option-'+i} key={item.value} type="button" role="option" aria-selected={i===active} className={i===active?'highlight':''} onMouseDown={e=>e.preventDefault()} onMouseEnter={()=>setActive(i)} onClick={()=>select(item)}><b>{item.label}</b><small>{item.detail}</small></button>)}</div>
      {!loading&&!error&&items.length===0&&results?.updated_at&&!results.error&&!results.hint&&<div className="search-meta">No matches. Try another search.</div>}
      {allowManual&&!loading&&query.trim()&&query.trim()!=='*'&&<button type="button" className="manual-choice" onMouseDown={e=>e.preventDefault()} onClick={()=>select({value:query.trim(),label:query.trim(),detail:''})}>Use exact value: {query.trim()}</button>}
      {allowAny&&<button type="button" className="manual-choice" onMouseDown={e=>e.preventDefault()} onClick={()=>select({value:'*',label:'Any group',detail:''})}>Any group (*)</button>}
    </div>}
    {!compact&&!open&&value&&<small className="selection-note">Selected: {value}</small>}
  </div>;
}
