import {groupPositions} from './position-groups';
import {positionKey} from './execution-requests';
import type {ExecutionJob} from './execution-requests';
import {memo,useCallback,useMemo,useEffect,useRef,useState} from 'react';
import {ToggleSwitch} from './toggle-switch';
import {LiveQuoteChart} from './live-quote-chart';
import {QuoteComparison} from './quote-comparison';
import {useFrameState,useStreamFreshness} from './stream-state';
import {observeQuoteRange,tradingDate} from './quote-comparison-math';
import type {ObservedRange} from './quote-comparison-math';

export type PositionGroup={id:string;expanded?:boolean;legs:{account:string;symbol:string;comment:string;ticket?:string}[]};
export type ClosePosition={leg_id?:string;account?:string;symbol?:string;ticket:string;side:'buy'|'sell';lots:string;entry_price?:string|null;mark_price?:string|null;profit?:string;swap?:string;net?:string;comment?:string};
type AccountPnl={account:string;symbol:string;currency:string;currency_digits:number;positions:number;position_details?:ClosePosition[];buy_lots:string;sell_lots:string;profit:string;swap:string;net:string;quote?:{held?:boolean;status:string;bid?:string;ask?:string;source_age_ms?:number;clock_uncertainty_ms?:number;spread?:string}};
type PnlSnapshot={position_read_started_at?:number;quote_status?:string;quote_age_ms?:number|null;quote_sequence?:number;quote_read_ms?:number;quote_interval_ms?:number|null;status:string;revision:number|null;reason?:string;accounts:AccountPnl[];currency?:string|null;combined_net?:string|null;difference?:string|null;comparison_reason?:string|null;sequence:number;age_ms:number|null;target_interval_ms:number;fetch_ms?:number;sample_interval_ms?:number|null};
function amount(value:string|null|undefined,digits=2){return value===null||value===undefined?'\u2014':Number(value).toLocaleString(undefined,{minimumFractionDigits:digits,maximumFractionDigits:digits});}
function quotePrice(value:string|undefined){return value==null?'\u2014':Number(value).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:8});}
function sign(value:string|null|undefined){return value==null?'':Number(value)>0?'positive':Number(value)<0?'negative':'';}

export const HedgePnl=memo(function HedgePnl({token,active,revision,onClose,onCloseAll,closeDisabled=true,priceDigits,quotesOnly=false,closing=false,closeConfirmation,positionGroups=[],closingTickets,closeBlockedReason='',onPlace,placeDisabled=true,placeLabel='Place both trades',positionLocks={},executionJobs=[]}:{positionLocks?:Record<string,string>;executionJobs?:ExecutionJob[];onPlace?:()=>void;placeDisabled?:boolean;placeLabel?:string;closeBlockedReason?:string;closingTickets?:string[];positionGroups?:PositionGroup[];closing?:boolean;closeConfirmation?:{tickets:string[];completedAt:number}|null;token:string;active:boolean;revision:number;onClose?:(positions:ClosePosition[])=>void;onCloseAll?:(positions:ClosePosition[])=>void;closeDisabled?:boolean;priceDigits?:(number|undefined)[];quotesOnly?:boolean}){
  const [selectedPositions,setSelectedPositions]=useState<Record<string,boolean>>({});
  const selectPosition=useCallback((tradeId:string)=>setSelectedPositions(current=>({...current,[tradeId]:!current[tradeId]})),[]);
  const [shown,setShown]=useState(true),[connected,setConnected]=useState(false);
  const observed=useRef<ObservedRange|null>(null),digitsRef=useRef(priceDigits);digitsRef.current=priceDigits;
  const [packet,publish]=useFrameState<{snapshot:PnlSnapshot;receivedAt:number;observed:ObservedRange|null}|null>(null);
  const snapshot=packet?.snapshot??null,receivedAt=packet?.receivedAt??0;
  const lastGood=useRef<PnlSnapshot|null>(null);
  const latestSequence=useRef(-1);
  const lastQuotes=useRef(new Map<string,NonNullable<AccountPnl['quote']>>());
  const [error,setError]=useState('');
  const fresh=useStreamFreshness(receivedAt,Math.max(0,1000-(snapshot?.age_ms??1000)),connected&&shown&&active);
  const quoteFresh=useStreamFreshness(receivedAt,Math.max(0,1000-(snapshot?.quote_age_ms??snapshot?.age_ms??1000)),connected&&shown&&active);
  useEffect(()=>{
    if(!shown||!active)return;
    let stopped=false;
    let ws:WebSocket;
    let retry:ReturnType<typeof setTimeout>|undefined;
    function connect(){
      ws=new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/hedge-pnl`);
      const session=ws;latestSequence.current=-1;
      ws.onopen=()=>ws.send(JSON.stringify({token}));
      ws.onmessage=event=>{
        if(stopped||ws!==session)return;
        try{
          const data=JSON.parse(event.data) as PnlSnapshot&{type:string};
          if(data.type!=='hedge_pnl'||!Number.isInteger(data.sequence)||data.sequence<=latestSequence.current)return;
          if(!Array.isArray(data.accounts))throw new Error('Malformed monitor snapshot');
          const stamp=performance.now();
          if(data.accounts.length===2){
            if(data.status==='live')lastGood.current=data;
            const keys=new Set(data.accounts.map(account=>account.account+'\0'+account.symbol));
            for(const key of lastQuotes.current.keys())if(!keys.has(key))lastQuotes.current.delete(key);
            for(const account of data.accounts){
              const quote=account.quote;
              if(quote&&['fresh','stale'].includes(quote.status)&&Number.isFinite(Number(quote.bid))&&Number.isFinite(Number(quote.ask))&&Number(quote.bid)>0&&Number(quote.ask)>=Number(quote.bid))lastQuotes.current.set(account.account+'\0'+account.symbol,quote);
            }
          }
          if((data.quote_status??data.status)==='live'&&(data.quote_age_ms??data.age_ms??Infinity)<=1000&&data.accounts.length===2)observed.current=observeQuoteRange(data.accounts,digitsRef.current,tradingDate(),observed.current);
          latestSequence.current=data.sequence;
          publish({snapshot:data,receivedAt:stamp,observed:observed.current});
          setConnected(true);setError('');
        }
        catch{setError('Unable to read the hedge PnL update');}
      };
      ws.onclose=event=>{if(stopped||ws!==session)return;setConnected(false);setError(event.code===1008?'Monitoring access expired. Reconnect to the dashboard.':'PnL connection lost. Reconnecting...');if(event.code!==1008)retry=setTimeout(connect,1000);};
      ws.onerror=()=>{if(!stopped)setConnected(false);};
    }
    connect();
    return()=>{stopped=true;clearTimeout(retry);ws.close();setConnected(false);};
  },[shown,active,token,publish]);
  useEffect(()=>{
    if(!active||!shown||!closeConfirmation||(snapshot?.position_read_started_at??0)>=closeConfirmation.completedAt)return;
    const abort=new AbortController();let timer:ReturnType<typeof setTimeout>|undefined;
    async function refresh(){
      let complete=false;
      try{
        const response=await fetch('/api/hedge-pnl',{headers:token?{Authorization:'Bearer '+token}:undefined,signal:AbortSignal.any([abort.signal,AbortSignal.timeout(5000)])});
        if(response.ok){const data=await response.json() as PnlSnapshot;
          if(!abort.signal.aborted&&data.revision===revision&&Array.isArray(data.accounts)){
            complete=(data.position_read_started_at??0)>=closeConfirmation!.completedAt;
            if(!Number.isInteger(data.sequence)||data.sequence<latestSequence.current)return;
            latestSequence.current=data.sequence;
            if(data.status==='live')lastGood.current=data;
            publish({snapshot:data,receivedAt:performance.now(),observed:observed.current});
          }
        }
      }catch{/* The stream and this read-only fallback can recover independently. */}
      finally{if(!abort.signal.aborted&&!complete)timer=setTimeout(refresh,1000);}
    }
    timer=setTimeout(refresh,750);
    return()=>{abort.abort();clearTimeout(timer);};
  },[active,shown,closeConfirmation,snapshot?.position_read_started_at,token,revision,publish]);
  const samePreset=snapshot?.revision===revision;
  const silence=Math.max(0,performance.now()-receivedAt);
  const age=snapshot?.age_ms!=null?snapshot.age_ms+silence:null;
  const stale=!fresh||silence>1000||snapshot?.status!=='live'||age===null||age>1000||!samePreset;
  const cached=lastGood.current?.revision===revision?lastGood.current:null;
  const currentAccounts=samePreset&&snapshot?.accounts.length?snapshot.accounts:cached?.accounts??[];
  const accounts=currentAccounts.map(account=>{const held=lastQuotes.current.get(account.account+'\0'+account.symbol);return (!account.quote?.bid||!['fresh','stale'].includes(account.quote.status))&&held?{...account,quote:{...held,held:true,status:account.quote?.status??'unavailable'}}:account;});
  const quoteLive=quoteFresh&&samePreset&&(snapshot?.quote_status??snapshot?.status)==='live';
  const allQuotesFresh=quoteLive&&accounts.length===2&&accounts.every(account=>account.quote?.status==='fresh');
  const displayed=samePreset&&snapshot?.accounts.length?snapshot:cached;
  const displayReady=displayed?.revision===revision;
  const currency=displayed?.currency??'';
  const selectedBlocks=groupPositions<ClosePosition,AccountPnl>(accounts,positionGroups).paired.filter(block=>selectedPositions[block.id]&&block.rows.every(row=>!positionLocks[positionKey(row.account.account,row.position.ticket)]&&!(closeConfirmation&&(snapshot?.position_read_started_at??0)<closeConfirmation.completedAt&&closeConfirmation.tickets.includes(row.position.ticket))));
  const closePositions=selectedBlocks.flatMap(block=>block.rows.map(row=>({...row.position,account:row.account.account,symbol:row.account.symbol})));
  const selectedGroupCount=selectedBlocks.length;
  const singlePair=selectedBlocks.length===1&&selectedBlocks[0].rows.length===2;
  // Ticket/volume/quote checks are authoritative on the server. A display expiry
  // must not prevent an operator from requesting a bounded ticket-specific exit.
  const refreshing=!!closeConfirmation&&(snapshot?.position_read_started_at??0)<closeConfirmation.completedAt&&closePositions.some(position=>position&&closeConfirmation.tickets.includes(position.ticket));
  const selectedLocked=closePositions.some(position=>!!positionLocks[positionKey(position.account!,position.ticket)]);
  const canClose=!selectedLocked&&!refreshing&&closePositions.length>=1&&closePositions.length<=200&&!closeDisabled&&(singlePair||!!onCloseAll);
  const allPositions=accounts.flatMap(account=>(account.position_details??[]).map(position=>({...position,account:account.account,symbol:account.symbol}))).filter(position=>!positionLocks[positionKey(position.account,position.ticket)]&&!(closeConfirmation&&(snapshot?.position_read_started_at??0)<closeConfirmation.completedAt&&closeConfirmation.tickets.includes(position.ticket)));
  const refreshPending=!!closeConfirmation&&(snapshot?.position_read_started_at??0)<closeConfirmation.completedAt;
  const selectedClosePayload=JSON.stringify(closePositions.map(position=>position?{ticket:position.ticket,side:position.side,lots:position.lots,account:position.account,symbol:position.symbol}:null));
  const allClosePayload=JSON.stringify(allPositions.map(({ticket,side,lots,account,symbol})=>({ticket,side,lots,account,symbol})));
  const selectedCloseCount=closePositions.filter(Boolean).length,allPositionCount=allPositions.length;
  const closeActions=useMemo(()=>onClose&&<div className="dual-trade-actions comparison-trade-actions"><button type="button" className="primary" title="Positions and quotes are checked again before either close is sent" disabled={!canClose} onClick={()=>{if(canClose){const positions=JSON.parse(selectedClosePayload) as ClosePosition[];if(singlePair)onClose(positions);else onCloseAll?.(positions);}}}>{closing?'Closing...':refreshing?'Refreshing...':selectedGroupCount>1?'Close selected':selectedCloseCount===1?'Close remaining':'Close both'}</button>{onCloseAll&&<button type="button" disabled={closeDisabled||allPositionCount===0||allPositionCount>200} onClick={()=>onCloseAll(JSON.parse(allClosePayload) as ClosePosition[])}>Close all</button>}<span>{selectedGroupCount} {selectedGroupCount===1?'trade':'trades'} selected</span>{onPlace&&<button type="button" className="primary comparison-place-trades" disabled={placeDisabled} onClick={onPlace}>{placeLabel}</button>}</div>,[singlePair,selectedGroupCount,onPlace,placeDisabled,placeLabel,onClose,onCloseAll,canClose,closing,refreshing,closeDisabled,refreshPending,selectedClosePayload,allClosePayload,selectedCloseCount,allPositionCount]);
  const digits=Math.min(8,Math.max(0,accounts[0]?.currency_digits??2));
  return <section className={quotesOnly?'hedge-monitor quotes-only':'hedge-monitor'} aria-label={quotesOnly?'Account price monitor':'Hedge PnL monitor'}>
    <div className="panel-heading"><div><h3>{quotesOnly?'Account prices':'Prices & PnL'}</h3></div><ToggleSwitch label={quotesOnly?'Account price monitor':'Hedge PnL monitor'} on={shown} onChange={()=>setShown(value=>!value)}/></div>
    {shown&&<>
      <div className="pnl-status" role="status"><span className={(!allQuotesFresh||!quotesOnly&&stale)?'pnl-stale':'pnl-live'}>{!snapshot?'Connecting':!allQuotesFresh?'Prices delayed':!quotesOnly&&stale?'Prices live / PnL delayed':'Live'}</span>{error&&<span className="pnl-stream-detail" title={error}>{error}</span>}</div>
      {snapshot?.reason&&accounts.length===0&&<p role="status">{snapshot.reason}</p>}
      {!samePreset&&snapshot&&accounts.length===0&&<p>Waiting for the saved configuration...</p>}
      <div className="pnl-account-grid">{accounts.map((account,index)=><article className="pnl-account" key={`${account.account}-${account.symbol}`}>
        <div className="pnl-account-title"><span>Account {index+1}</span><strong>{account.account}</strong><span>{account.symbol}</span></div>

        <div className="arb-bidask"><div><span>Bid</span><strong>{quotePrice(account.quote?.bid)}</strong></div><div><span>Ask</span><strong>{quotePrice(account.quote?.ask)}</strong></div></div>
        <div className="quote-summary"><span>Spread {account.quote?.spread==null?'—':amount(account.quote.spread,2)}</span><span title={account.quote?.source_age_ms==null?'Waiting for a source quote':`Source age ${account.quote.source_age_ms.toFixed(0)} ms; clock uncertainty ${(account.quote.clock_uncertainty_ms??0).toFixed(0)} ms; freshness limit 2000 ms`} className={account.quote?.status==='fresh'&&quoteLive?'pnl-live':'pnl-stale'}>{account.quote?.status==='fresh'&&quoteLive?'Live':'Delayed'}</span></div>
        <LiveQuoteChart paused={!active||!shown} quote={account.quote} sample={snapshot?.quote_sequence??snapshot?.sequence??0} live={quoteLive} label={`${account.account} ${account.symbol}`}/>
        {!quotesOnly&&<><div className={`pnl-value ${sign(account.net)}`}>{amount(account.net,Math.min(8,Math.max(0,account.currency_digits)))} <small>{account.currency}</small></div><span className="pnl-caption">Net PnL</span>
        <dl className="pnl-breakdown"><div><dt>Floating PnL</dt><dd>{amount(account.profit,account.currency_digits)}</dd></div><div><dt>Swap</dt><dd>{amount(account.swap,account.currency_digits)}</dd></div><div><dt>Positions</dt><dd>{account.positions}</dd></div><div><dt>Buy / sell lots</dt><dd>{account.buy_lots} / {account.sell_lots}</dd></div></dl></>}
      </article>)}</div>
      <QuoteComparison actions={quotesOnly?undefined:closeActions} observed={packet?.observed} accounts={accounts} priceDigits={priceDigits} live={quoteLive}/>
      {!quotesOnly&&closeBlockedReason&&<p role="note" className="close-block-reason">{closeBlockedReason}</p>}
      {!quotesOnly&&<RunningPositions positionLocks={positionLocks} executionJobs={executionJobs} onCloseAll={onCloseAll} selected={selectedPositions} onSelect={selectPosition} closingTickets={closingTickets} accounts={accounts} stale={stale} groups={positionGroups} onClose={onClose} disabled={closeDisabled} refreshingTickets={closeConfirmation&&(snapshot?.position_read_started_at??0)<closeConfirmation.completedAt?closeConfirmation.tickets:undefined}/>}

      {!quotesOnly&&<><div className={`pnl-totals${stale?' is-stale':''}`}><article><span>Combined PnL</span><strong className={sign(displayed?.combined_net)}>{displayReady?amount(displayed?.combined_net,digits):'Unavailable'} <small>{displayReady?currency:''}</small></strong><small>Account 1 + Account 2</small></article><article><span title="Account 1 net PnL minus Account 2 net PnL. Combined PnL is their sum.">PnL difference</span><strong className={sign(displayed?.difference)}>{displayReady?amount(displayed?.difference,digits):'Unavailable'} <small>{displayReady?currency:''}</small></strong><small>Account 1 - Account 2</small></article></div>
      {snapshot?.comparison_reason&&<p>{snapshot.comparison_reason}</p>}
      </>}
    </>}
  </section>;
});

function pnlMath(values:(string|undefined)[],subtract=false):string|undefined{
  if(values.some(value=>value==null||!/^[-+]?\d+(?:\.\d+)?$/.test(value)))return undefined;
  const digits=Math.max(0,...values.map(value=>value!.split('.')[1]?.length??0));
  const scaled=values.map(value=>{const negative=value!.startsWith('-');const [whole,fraction='']=value!.replace(/^[-+]/,'').split('.');return BigInt(whole+fraction.padEnd(digits,'0'))*(negative?-1n:1n);});
  const total=scaled.reduce((sum,value,index)=>sum+(subtract&&index>0?-value:value),0n);
  const raw=(total<0n?-total:total).toString().padStart(digits+1,'0');return (total<0n?'-':'')+(digits?raw.slice(0,-digits)+'.'+raw.slice(-digits):raw);
}
const RunningPositions=memo(function RunningPositions({accounts,stale,groups,onClose,disabled,refreshingTickets,closingTickets,selected,onSelect,positionLocks,executionJobs,onCloseAll}:{positionLocks:Record<string,string>;executionJobs:ExecutionJob[];onCloseAll?:(positions:ClosePosition[])=>void;selected:Record<string,boolean>;onSelect:(tradeId:string)=>void;closingTickets?:string[];accounts:AccountPnl[];stale:boolean;groups:PositionGroup[];onClose?:(positions:ClosePosition[])=>void;disabled:boolean;refreshingTickets?:string[]}){
  const {rows,paired,blocks}=groupPositions<ClosePosition,AccountPnl>(accounts,groups);
  const [tradeNumbers,setTradeNumbers]=useState<Record<string,number>>(()=>{try{const value=JSON.parse(localStorage.getItem('running-trade-numbers-v1')??'{}');return value&&typeof value==='object'&&!Array.isArray(value)?Object.fromEntries(Object.entries(value).filter(([,number])=>Number.isSafeInteger(number)&&Number(number)>0).slice(-4096)) as Record<string,number>:{};}catch{return {};}});
  const highestTradeNumber=useRef<number|null>(null);
  if(highestTradeNumber.current===null){let saved=0;try{saved=Number(localStorage.getItem('running-trade-sequence-v1')??0);}catch{}highestTradeNumber.current=Math.max(Number.isSafeInteger(saved)?saved:0,0,...Object.values(tradeNumbers));}
  const pairIds=paired.map(pair=>pair.id).join('\n');
  useEffect(()=>{
    const ids=pairIds?pairIds.split('\n'):[];
    setTradeNumbers(current=>{let next=Math.max(highestTradeNumber.current??0,...Object.values(current),0)+1;const additions=ids.filter(id=>!Number.isInteger(current[id])).map(id=>[id,next++] as const);highestTradeNumber.current=next-1;if(!additions.length&&Object.keys(current).length<=4096)return current;const merged={...current,...Object.fromEntries(additions)};const active=new Set(ids);const closed=Object.entries(merged).filter(([id])=>!active.has(id)).slice(-Math.max(0,4096-active.size));return {...Object.fromEntries(closed),...Object.fromEntries(Object.entries(merged).filter(([id])=>active.has(id)))};});
  },[pairIds]);
  useEffect(()=>{try{localStorage.setItem('running-trade-numbers-v1',JSON.stringify(tradeNumbers));localStorage.setItem('running-trade-sequence-v1',String(highestTradeNumber.current??0));}catch{/* Labels remain stable for this session. */}},[tradeNumbers]);
  const commonCurrency=accounts.length===2&&accounts[0].currency===accounts[1].currency;
  const total=pnlMath(rows.map(row=>row.position.net));
  const difference=accounts.length===2?pnlMath(accounts.map(account=>pnlMath((account.position_details??[]).map(position=>position.net))),true):undefined;
  return <section aria-label="Running positions"><div className="panel-heading"><h3>Running positions</h3>{stale&&<span className="pnl-stale">Delayed</span>}</div><div className="table-wrap"><table><thead><tr>{['Trade','Leg ID','Account','Symbol','Ticket','Side','Lots','Entry','Price','Floating PnL','Swap','Net PnL','Pair PnL','Difference',''].map((label,index)=><th key={index}>{label}</th>)}</tr></thead><tbody>{blocks.flatMap(block=>{
    const pair=new Set(block.rows.map(row=>row.account.account)).size===2,compatible=pair&&block.rows.every(row=>row.account.currency===block.rows[0].account.currency);
    const currency=block.rows[0].account.currency,digits=block.rows[0].account.currency_digits;
    const combined=compatible?pnlMath(block.rows.map(row=>row.position.net)):undefined;
    const difference=compatible?pnlMath(accounts.map(account=>pnlMath(block.rows.filter(row=>row.account.account===account.account).map(row=>row.position.net))),true):undefined;
    const refreshing=block.rows.some(row=>refreshingTickets?.includes(row.position.ticket));
    const locked=block.rows.some(row=>!!positionLocks[positionKey(row.account.account,row.position.ticket)]);
    const original=groups.find(group=>group.id===block.id);
    const matchesJob=(job:ExecutionJob)=>job.positions.some(position=>original?.legs.some(leg=>leg.account===position.account&&leg.ticket===position.ticket)||block.rows.some(row=>row.account.account===position.account&&row.position.ticket===position.ticket));
    const owner=block.rows.map(row=>positionLocks[positionKey(row.account.account,row.position.ticket)]).find(Boolean);
    const job=executionJobs.find(job=>job.id===owner)??executionJobs.find(job=>job.result&&matchesJob(job))??executionJobs.find(matchesJob);
    const children=job?.kind==='pair'?[job.result]:(job?.result?.results??[]);
    const child=children.filter(Boolean).find((child:{settings?:{legs:{account:string;position_id?:string}[]}})=>child.settings?.legs.some(leg=>original?.legs.some(source=>source.account===leg.account&&source.ticket===leg.position_id)));
    const outcomes: string[]=child?.legs?.map((leg:{status:string})=>leg.status)??[];
    const active=job&&['pending','closing'].includes(job.status);
    const phase=outcomes.length&&outcomes.every(status=>status==='filled')?'Closed':outcomes.some(status=>status==='partial')||outcomes.some(status=>status==='filled')&&outcomes.some(status=>status!=='filled')?'Partially Closed':active?(job?.kind==='pair'||child?'Closing...':'Pending'):outcomes.some(status=>status==='unknown'||status==='accepted')?'Reconcile required':job?.status==='failed'||outcomes.length&&outcomes.every(status=>status==='rejected')?'Failed':job?.status==='partially_closed'?'Partially Closed':job?.status==='uncertain'?'Reconcile required':job?.status==='closed'?'Closed':!pair&&block.matched?'Partially Closed':'';


    return block.rows.map(({account,position},index)=><tr key={account.account+'-'+position.ticket} title={position.comment}>{index===0&&<td rowSpan={block.rows.length}>{block.matched?<label className="position-leg-select"><input type="checkbox" aria-label={'Select trade '+(tradeNumbers[block.id]??paired.findIndex(pair=>pair.id===block.id)+1)} checked={!!selected[block.id]} onChange={()=>onSelect(block.id)}/><span>Trade {tradeNumbers[block.id]??paired.findIndex(pair=>pair.id===block.id)+1}</span></label>:<span>Unpaired</span>}</td>}<td title={position.comment}>{position.leg_id??account.account+'-'+position.ticket}</td><td>{account.account}</td><td>{account.symbol}</td><td>{position.ticket}</td><td>{position.side}</td><td>{position.lots}</td><td>{quotePrice(position.entry_price??undefined)}</td><td>{quotePrice(position.mark_price??undefined)}</td><td className={sign(position.profit)}>{amount(position.profit,account.currency_digits)}</td><td>{amount(position.swap,account.currency_digits)}</td><td className={sign(position.net)}>{amount(position.net,account.currency_digits)} {account.currency}</td>{index===0&&<><td rowSpan={block.rows.length} className={sign(combined)}>{amount(combined,digits)} {compatible?currency:''}</td><td rowSpan={block.rows.length} className={sign(difference)} title="Account 1 net PnL minus Account 2 net PnL">{amount(difference,digits)} {compatible?currency:''}</td><td rowSpan={block.rows.length}>{pair&&onClose?<button type="button" disabled={disabled||locked||refreshing} aria-label={'Close pair '+block.id} title={block.id} onClick={()=>onClose(block.rows.map(row=>({...row.position,account:row.account.account,symbol:row.account.symbol})))}>{locked?phase||'Pending':refreshing?'Refreshing...':'Close pair'}</button>:block.matched&&onCloseAll?<button type="button" disabled={disabled||locked||refreshing} onClick={()=>onCloseAll(block.rows.map(row=>({...row.position,account:row.account.account,symbol:row.account.symbol})))}>{locked?phase||'Pending':'Close remaining'}</button>:<button type="button" disabled={disabled||locked||refreshing||!onCloseAll} title="Close this exact account and ticket; no trade pairing is inferred" onClick={()=>onCloseAll?.(block.rows.map(row=>({...row.position,account:row.account.account,symbol:row.account.symbol})))}>Close position</button>}{phase&&!locked&&<span className={phase==='Partially Closed'||phase==='Reconcile required'?'negative':'pnl-caption'} role="status">{phase}</span>}</td></>}</tr>);
  })}{!rows.length&&<tr><td colSpan={15}>No open positions</td></tr>}</tbody>{rows.length>0&&<tfoot><tr><th colSpan={12}>Total</th><td className={sign(commonCurrency?total:undefined)}>{commonCurrency?amount(total,accounts[0].currency_digits):'\u2014'} {commonCurrency?accounts[0].currency:''}</td><td className={sign(commonCurrency?difference:undefined)} title="Total Account 1 net PnL minus total Account 2 net PnL">{commonCurrency?amount(difference,accounts[0].currency_digits):'\u2014'} {commonCurrency?accounts[0].currency:''}</td><td/></tr></tfoot>}</table></div></section>;
},(previous,next)=>previous.executionJobs===next.executionJobs&&previous.onCloseAll===next.onCloseAll&&JSON.stringify(previous.positionLocks)===JSON.stringify(next.positionLocks)&&previous.onSelect===next.onSelect&&JSON.stringify(previous.selected)===JSON.stringify(next.selected)&&JSON.stringify(previous.closingTickets)===JSON.stringify(next.closingTickets)&&previous.stale===next.stale&&previous.disabled===next.disabled&&previous.onClose===next.onClose&&previous.groups===next.groups&&JSON.stringify(previous.refreshingTickets)===JSON.stringify(next.refreshingTickets)&&JSON.stringify(previous.accounts.map(({account,symbol,currency,currency_digits,position_details})=>({account,symbol,currency,currency_digits,position_details})))===JSON.stringify(next.accounts.map(({account,symbol,currency,currency_digits,position_details})=>({account,symbol,currency,currency_digits,position_details}))));
