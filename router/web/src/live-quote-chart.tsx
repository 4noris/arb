import {memo,useEffect,useMemo,useRef,useState} from 'react';

type Quote={status:string;bid?:string;ask?:string;held?:boolean};
type Point={time:number;bid:number|null;ask:number|null;continuous:boolean};
const windowMs=60000,width=640,height=180,left=10,right=630,top=24,bottom=148;
const price=(value:number)=>value.toLocaleString(undefined,{maximumFractionDigits:8});
function visiblePoints(points:Point[],end:number){
  const first=points.findIndex(point=>end-point.time<=windowMs);
  if(first<0)return [];
  return points.slice(first>0&&points[first].continuous?first-1:first);
}

export const LiveQuoteChart=memo(function LiveQuoteChart({quote,sample,live,label,paused=false}:{quote?:Quote;sample:number;live:boolean;label:string;paused?:boolean}){
  const [points,setPoints]=useState<Point[]>([]),[hover,setHover]=useState<number|null>(null);
  const bounds=useRef<{minimum:number;maximum:number;updated:number}|null>(null);
  useEffect(()=>{
    if(!sample||paused)return;
    const stamp=performance.now();
    const bid=Number(quote?.bid),ask=Number(quote?.ask);
    // A short freshness expiry does not erase a known quote from history.
    // The card stays Delayed; this is a held price, never a fresh tick.
    const valid=(quote?.held===true||['fresh','stale','unavailable'].includes(quote?.status??''))&&Number.isFinite(bid)&&Number.isFinite(ask)&&bid>0&&bid<=ask;
    setPoints(previous=>{
      const lastObserved=previous.at(-1);
      const visible=visiblePoints(previous,stamp),point={time:stamp,bid:valid?bid:null,ask:valid?ask:null,
        continuous:!!lastObserved&&lastObserved.bid!==null&&valid&&stamp-lastObserved.time<=3000};
      const last=visible.at(-1),before=visible.at(-2);
      if(last&&before&&last.bid===point.bid&&last.ask===point.ask&&before.bid===point.bid&&before.ask===point.ask)visible.pop();
      return [...visible,point].slice(-3600);
    });
  },[sample,quote?.bid,quote?.ask,quote?.status,live,paused]);
  const chart=useMemo(()=>{
    const end=points.at(-1)?.time??0;
    const visible=visiblePoints(points,end);
    const valid=visible.filter((point):point is Point&{bid:number;ask:number}=>point.bid!==null&&point.ask!==null);
    if(!valid.length)return null;
    const low=Math.min(...valid.map(point=>point.bid)),high=Math.max(...valid.map(point=>point.ask));
    const visibleWindow=windowMs;
    const padding=Math.max((high-low)*.15,Math.abs(high)*.000002,Number.EPSILON);
    const rawStep=(high-low+padding*2)/4;
    const magnitude=10**Math.floor(Math.log10(rawStep));
    const step=[1,2,5,10].map(value=>value*magnitude).find(value=>value>=rawStep)??magnitude*10;
    let minimum=Math.floor((low-padding)/step)*step,maximum=Math.ceil((high+padding)/step)*step,updated=end;
    const previous=bounds.current;
    if(previous){
      const canShrink=end-previous.updated>10000&&(maximum-minimum)<(previous.maximum-previous.minimum)*.5;
      if(!canShrink){minimum=Math.min(minimum,previous.minimum);maximum=Math.max(maximum,previous.maximum);}
      if(minimum===previous.minimum&&maximum===previous.maximum)updated=previous.updated;
    }
    const x=(time:number)=>left+Math.max(0,Math.min(1,(time-(end-visibleWindow))/visibleWindow))*(right-left);
    const y=(value:number)=>bottom-(value-minimum)/(maximum-minimum)*(bottom-top);
    function path(side:'bid'|'ask'){
      let started=false,result='';
      for(const point of visible){const value=point[side];if(value===null){started=false;continue;}result+=`${started&&point.continuous?'L':'M'}${x(point.time).toFixed(2)},${y(value).toFixed(2)} `;started=true;}
      return result;
    }
    return {valid,x,y,minimum,maximum,updated,visibleWindow,bidPath:path('bid'),askPath:path('ask'),last:valid[valid.length-1]};
  },[points]);
  useEffect(()=>{if(chart)bounds.current={minimum:chart.minimum,maximum:chart.maximum,updated:chart.updated};},[chart]);
  const selected=chart&&hover!==null?chart.valid.reduce((closest,point)=>Math.abs(chart.x(point.time)-hover)<Math.abs(chart.x(closest.time)-hover)?point:closest,chart.last):null;
  return <div className={`live-quote-chart${live&&quote?.status==='fresh'?'':' chart-stale'}`}>
    <div className="quote-chart-heading"><span>Price</span><span className="quote-chart-legend"><i className="bid-key"/>Bid <i className="ask-key"/>Ask <span>1m</span></span></div>
    <svg viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${label}: rolling 60-second Bid and Ask chart`} onPointerMove={event=>{const rect=event.currentTarget.getBoundingClientRect();setHover((event.clientX-rect.left)/rect.width*width);}} onPointerLeave={()=>setHover(null)}>
      <desc>Actual received account-group quotes. Each symbol has its own price scale. Lines include last-known stale quotes; the status indicates freshness. Gaps mark missing data or interruptions longer than three seconds. No market updates are simulated.</desc>
      {[top,(top+bottom)/2,bottom].map(y=><line key={y} x1={left} x2={right} y1={y} y2={y} className="chart-grid"/>)}
      {chart?<>
        <text x={right} y={top-5} textAnchor="end" className="chart-axis">{price(chart.maximum)}</text><text x={right} y={bottom-5} textAnchor="end" className="chart-axis">{price(chart.minimum)}</text>
        <path d={chart.bidPath} className="chart-line chart-bid"/><path d={chart.askPath} className="chart-line chart-ask"/>
        <circle cx={chart.x(chart.last.time)} cy={chart.y(chart.last.bid)} r="3" className="chart-bid-dot"/><circle cx={chart.x(chart.last.time)} cy={chart.y(chart.last.ask)} r="3" className="chart-ask-dot"/>
        {selected&&<line x1={chart.x(selected.time)} x2={chart.x(selected.time)} y1={top} y2={bottom} className="chart-crosshair"/>}
      </>:<text x={width/2} y={height/2} textAnchor="middle" className="chart-axis">Waiting for prices</text>}
      <text x={left} y={height-3} className="chart-axis">{Math.round((chart?.visibleWindow??windowMs)/1000)} s ago</text><text x={right} y={height-3} textAnchor="end" className="chart-axis">{live&&quote?.status==='fresh'?'Now':'Last quote'}</text>
    </svg>
    <div className="chart-readout">{selected?<>Bid {price(selected.bid)} / Ask {price(selected.ask)}</>:<span aria-hidden="true">&nbsp;</span>}</div>
  </div>;
});
