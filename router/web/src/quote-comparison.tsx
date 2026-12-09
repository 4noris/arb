import type {ReactNode} from 'react';
import {memo,useEffect,useMemo,useRef,useState} from 'react';
import {compareQuotes,comparisonKey,tradingDate,updateRange} from './quote-comparison-math';
import type {ComparisonAccount,DailyRange,ObservedRange} from './quote-comparison-math';

function storedRange(key:string,date:string):DailyRange|null{
  try{
    const value=JSON.parse(localStorage.getItem(key)??'null');
    if(value?.date===date&&[value.minimum,value.maximum].every(item=>typeof item==='string'&&item.length<80&&/^-?\d+(?:\.\d+)?$/.test(item)))return value;
  }catch{/* A blocked storage area must not interrupt live prices. */}
  return null;
}
export const QuoteComparison=memo(function QuoteComparison({accounts,priceDigits,live,observed,actions}:{actions?:ReactNode;accounts:ComparisonAccount[];priceDigits?:(number|undefined)[];live:boolean;observed?:ObservedRange|null}){
  const [date,setDate]=useState(()=>tradingDate());
  const key=comparisonKey(accounts);
  const current=useMemo(()=>live?compareQuotes(accounts,priceDigits):null,[accounts,priceDigits,live]);
  const lastValid=useRef<{key:string;value:NonNullable<ReturnType<typeof compareQuotes>>}|null>(null);
  useEffect(()=>{if(current)lastValid.current={key,value:current};},[key,current]);
  const comparison=current??(lastValid.current?.key===key?lastValid.current.value:null);
  const [daily,setDaily]=useState<{key:string;range:DailyRange|null}>({key:'',range:null});
  const memory=useRef<{key:string;range:DailyRange|null}>({key:'',range:null});
  useEffect(()=>{const timer=setInterval(()=>setDate(tradingDate()),1000);return()=>clearInterval(timer);},[]);
  useEffect(()=>{
    if(accounts.length!==2){setDaily({key,range:null});return;}
    const cached=memory.current.key===key&&memory.current.range?.date===date?memory.current.range:null;
    const previous=updateRange(storedRange(key,date),date,cached?{hToL:cached.minimum,lToH:cached.maximum}:null);
    const observedRange=observed?.key===key&&observed.range?.date===date?observed.range:null;
    const merged=updateRange(previous,date,observedRange?{hToL:observedRange.minimum,lToH:observedRange.maximum}:null);
    const range=updateRange(merged,date,current);
    memory.current={key,range};
    setDaily({key,range});
    if(range){try{const serialized=JSON.stringify(range);if(serialized!==localStorage.getItem(key))localStorage.setItem(key,serialized);}catch{/* Live calculations remain available. */}}
  },[key,date,current,observed]);
  useEffect(()=>{
    const listener=(event:StorageEvent)=>{if(event.key===key)setDaily({key,range:storedRange(key,date)});};
    window.addEventListener('storage',listener);return()=>window.removeEventListener('storage',listener);
  },[key,date]);
  const range=daily.key===key&&daily.range?.date===date?daily.range:null;
  const metrics=[
    ['Bid gap',comparison?.bidGap,'H Bid − L Bid'],['Ask gap',comparison?.askGap,'H Ask − L Ask'],
    ['H → L',comparison?.hToL,'H Bid − L Ask'],['L → H',comparison?.lToH,'H Ask − L Bid'],
    ['Gap difference',comparison?.gapDifference,'ABS((L → H) − (H → L))'],
    ['Mid price gap',comparison?.midPriceGap,'H Mid − L Mid'],
    ['Daily min H → L',range?.minimum,'Minimum observed H → L today'],
    ['Daily max L → H',range?.maximum,'Maximum observed L → H today'],
  ];
  return <section className="quote-comparison" aria-label="Live price comparison">
    <div className="panel-heading"><h3>Price comparison</h3><span title="Observed quotes, saved in this browser. Resets at midnight in Asia/Kolkata.">{date} · IST</span></div>
    <div className="comparison-symbols">{[0,1].map(index=><div key={index}>
      <span>Account {index+1}{accounts[index]&&<> · {accounts[index].symbol}</>}</span>
      <dl><div><dt>Spread</dt><dd>{comparison?.symbols[index].spread??'—'}</dd></div><div><dt>Mid price</dt><dd>{comparison?.symbols[index].mid??'—'}</dd></div></dl>
    </div>)}</div>
    <div className="comparison-order" role="status">{comparison?<><span>H: {comparison.high.symbol} · {comparison.high.account}</span><span>L: {comparison.low.symbol} · {comparison.low.account}</span><span className={current?'pnl-live':'pnl-stale'} title={current?'Current valid comparison':'Last valid comparison; waiting for fresh valid quotes'}>{current?'Live':'Delayed'}</span></>:<span>Waiting for valid live quotes</span>}</div>
    <dl className="comparison-metrics">{metrics.map(([label,value,formula])=><div key={label} title={formula}><dt>{label}</dt><dd>{value??'—'}</dd></div>)}</dl>
    {actions}
  </section>;
},(previous,next)=>previous.actions===next.actions&&previous.live===next.live&&JSON.stringify(previous.observed)===JSON.stringify(next.observed)&&JSON.stringify(previous.priceDigits)===JSON.stringify(next.priceDigits)&&
  previous.accounts.length===next.accounts.length&&previous.accounts.every((account,index)=>{
    const other=next.accounts[index];return account.account===other.account&&account.symbol===other.symbol&&account.quote?.bid===other.quote?.bid&&account.quote?.ask===other.quote?.ask&&account.quote?.status===other.quote?.status;
  }));
