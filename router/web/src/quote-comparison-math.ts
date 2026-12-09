// Exact fixed-point price math. Midpoints retain the additional half-tick digit.
export type ComparisonAccount={account:string;symbol:string;quote?:{status:string;bid?:string;ask?:string}};
type DecimalPrice={coefficient:bigint;scale:number};
function decimal(value:string|undefined):DecimalPrice|null{
  if(value==null||value.length>80)return null;
  const match=/^([+]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d{1,2}))?$/.exec(value);
  if(!match)return null;
  const fraction=match[3]??'',exponent=Number(match[4]??0);
  let coefficient=BigInt(match[2]+fraction),scale=fraction.length-exponent;
  if(scale<0){coefficient*=10n**BigInt(-scale);scale=0;}
  if(scale>16||coefficient<=0n||coefficient.toString().length>40)return null;
  return {coefficient,scale};
}
function fixed(value:bigint,digits:number){
  const negative=value<0n,raw=(negative?-value:value).toString().padStart(digits+1,'0');
  return (negative?'-':'')+(digits?raw.slice(0,-digits)+'.'+raw.slice(-digits):raw);
}
export function compareQuotes(accounts:ComparisonAccount[],priceDigits:(number|undefined)[]=[]){
  if(accounts.length!==2||accounts.some(account=>account.quote?.status!=='fresh'))return null;
  const values=accounts.flatMap(account=>[decimal(account.quote?.bid),decimal(account.quote?.ask)]);
  if(values.some(value=>value===null))return null;
  const parsed=values as DecimalPrice[];
  const digits=accounts.map((_,index)=>Math.max(parsed[index*2].scale,parsed[index*2+1].scale,
    Number.isInteger(priceDigits[index])&&priceDigits[index]!>=0&&priceDigits[index]!<=16?priceDigits[index]!:0));
  const scale=Math.max(...digits),scaled=parsed.map(value=>value.coefficient*10n**BigInt(scale-value.scale));
  const [bid1,ask1,bid2,ask2]=scaled;
  if(bid1>ask1||bid2>ask2)return null;
  const highIndex=bid1+ask1>=bid2+ask2?0:1,lowIndex=1-highIndex;
  const bids=[bid1,bid2],asks=[ask1,ask2];
  const hToL=bids[highIndex]-asks[lowIndex],lToH=asks[highIndex]-bids[lowIndex];
  const gapDifference=lToH-hToL;
  return {
    high:accounts[highIndex],low:accounts[lowIndex],highIndex,lowIndex,
    symbols:accounts.map((account,index)=>({account:account.account,symbol:account.symbol,
      spread:fixed((asks[index]-bids[index])/10n**BigInt(scale-digits[index]),digits[index]),
      mid:fixed((asks[index]+bids[index])*5n/10n**BigInt(scale-digits[index]),digits[index]+1)})),
    bidGap:fixed(bids[highIndex]-bids[lowIndex],scale),askGap:fixed(asks[highIndex]-asks[lowIndex],scale),
    hToL:fixed(hToL,scale),lToH:fixed(lToH,scale),
    gapDifference:fixed(gapDifference<0n?-gapDifference:gapDifference,scale),
    midPriceGap:fixed((bids[highIndex]+asks[highIndex]-bids[lowIndex]-asks[lowIndex])*5n,scale+1),
  };
}

const dateFormat=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Kolkata',year:'numeric',month:'2-digit',day:'2-digit'});
export function tradingDate(now=new Date()){return dateFormat.format(now);}
export type DailyRange={date:string;minimum:string;maximum:string};
export type ObservedRange={key:string;range:DailyRange|null};
export const comparisonKey=(accounts:ComparisonAccount[])=>'quote-comparison-v1:'+JSON.stringify(accounts.map(account=>[account.account,account.symbol]));
export function observeQuoteRange(accounts:ComparisonAccount[],digits:(number|undefined)[]|undefined,date:string,previous:ObservedRange|null):ObservedRange{
  const key=comparisonKey(accounts);
  return {key,range:updateRange(previous?.key===key?previous.range:null,date,compareQuotes(accounts,digits))};
}
function signedDecimal(value:string){
  const negative=value.startsWith('-'),parsed=decimal(negative?value.slice(1):value);
  if(parsed)return {...parsed,coefficient:negative?-parsed.coefficient:parsed.coefficient};
  return /^-?0(?:\.0+)?$/.test(value)?{coefficient:0n,scale:(value.split('.')[1]??'').length}:null;
}
function less(a:string,b:string){
  const first=signedDecimal(a),second=signedDecimal(b);
  if(!first||!second)throw new Error('Invalid daily price range');
  const scale=Math.max(first.scale,second.scale);
  return first.coefficient*10n**BigInt(scale-first.scale)<second.coefficient*10n**BigInt(scale-second.scale);
}
export function updateRange(previous:DailyRange|null,date:string,values:{hToL:string;lToH:string}|null):DailyRange|null{
  const current=previous?.date===date?previous:null;
  if(!values)return current;
  try{
    return {date,minimum:current&&less(current.minimum,values.hToL)?current.minimum:values.hToL,
      maximum:current&&less(values.lToH,current.maximum)?current.maximum:values.lToH};
  }catch{return {date,minimum:values.hToL,maximum:values.lToH};}
}
