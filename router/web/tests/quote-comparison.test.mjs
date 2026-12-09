import test from 'node:test';
import assert from 'node:assert/strict';
import {compareQuotes,updateRange,tradingDate} from '../src/quote-comparison-math.ts';

const account=(id,bid,ask)=>({account:id,symbol:'symbol'+id,quote:{status:'fresh',bid,ask}});
test('all formulas and dynamic H/L classification',()=>{
  const result=compareQuotes([account('1','100.00','102.00'),account('2','103.00','105.00')]);
  assert.equal(result.high.account,'2');assert.equal(result.low.account,'1');
  assert.deepEqual(result.symbols.map(symbol=>[symbol.spread,symbol.mid]),[['2.00','101.000'],['2.00','104.000']]);
  assert.deepEqual([result.bidGap,result.askGap,result.hToL,result.lToH,result.gapDifference,result.midPriceGap],['3.00','3.00','1.00','5.00','4.00','3.000']);
  const switched=compareQuotes([account('1','100.00','102.00'),account('2','99.00','101.00')]);
  assert.equal(switched.high.account,'1');assert.equal(switched.hToL,'-1.00');
});
test('mid ordering can produce negative bid/ask gaps; no values are clamped',()=>{
  const result=compareQuotes([account('1','99.00','105.00'),account('2','101.00','102.00')]);
  assert.equal(result.high.account,'1');assert.equal(result.bidGap,'-2.00');assert.equal(result.hToL,'-3.00');
  assert.equal(result.askGap,'3.00');assert.equal(result.lToH,'4.00');assert.equal(result.gapDifference,'7.00');
});
test('half-tick and metadata precision are exact',()=>{
  const result=compareQuotes([account('1','0.10','0.11'),account('2','0.12','0.13')],[3,3]);
  assert.equal(result.symbols[0].spread,'0.010');assert.equal(result.symbols[0].mid,'0.1050');
  assert.equal(result.midPriceGap,'0.0200');assert.equal(result.gapDifference,'0.020');
  const tiny=compareQuotes([account('1','1e-8','2e-8'),account('2','3e-8','4e-8')]);
  assert.equal(tiny.hToL,'0.00000001');assert.equal(tiny.symbols[0].mid,'0.000000015');
});
test('invalid and missing quotes are skipped, including stale/crossed/nonfinite values',()=>{
  for(const bid of [undefined,'','0','-1','NaN','Infinity','1e99','bad']){
    assert.equal(compareQuotes([account('1',bid,'2'),account('2','2','3')]),null);
  }
  assert.equal(compareQuotes([account('1','3','2'),account('2','2','3')]),null);
  assert.equal(compareQuotes([]),null);
  assert.equal(compareQuotes([{...account('1','1','2'),quote:{status:'stale',bid:'1',ask:'2'}},account('2','2','3')]),null);
});
test('equal mids use stable account ordering',()=>{
  const result=compareQuotes([account('1','100','102'),account('2','100','102')]);
  assert.equal(result.high.account,'1');assert.equal(result.midPriceGap,'0.0');
});
test('daily extremes preserve negative minima and reset even without valid quotes',()=>{
  let range=updateRange(null,'2026-12-01',{hToL:'-0.20',lToH:'0.20'});
  range=updateRange(range,'2026-12-01',{hToL:'-2.50',lToH:'5.10'});
  range=updateRange(range,'2026-12-01',{hToL:'1.00',lToH:'4.00'});
  assert.deepEqual(range,{date:'2026-12-01',minimum:'-2.50',maximum:'5.10'});
  assert.deepEqual(updateRange(range,'2026-12-01',null),range);
  assert.equal(updateRange(range,'2026-12-02',null),null);
  assert.deepEqual(updateRange(range,'2026-12-02',{hToL:'-0.1',lToH:'0.1'}),{date:'2026-12-02',minimum:'-0.1',maximum:'0.1'});
  assert.equal(tradingDate(new Date('2026-12-01T18:29:59.999Z')),'2026-12-01');
  assert.equal(tradingDate(new Date('2026-12-01T18:30:00Z')),'2026-12-02');
});
test('gap difference always equals the sum of spreads across changing H/L',()=>{
  for(let i=1;i<=300;i++){
    const result=compareQuotes([account('1',String(100+i%19),String(100+i%19+i%7)),account('2',String(105+i%13),String(105+i%13+i%11))]);
    assert.equal(BigInt(result.gapDifference),BigInt(result.symbols[0].spread)+BigInt(result.symbols[1].spread));
  }
});
