import test from 'node:test';
import assert from 'node:assert/strict';
import {groupPositions} from '../src/position-groups.ts';
import {retainExecutionJobs,ambiguousHttpStatus} from '../src/execution-history.ts';
const account=(id,ticket,comment)=>({account:id,symbol:'GOLD',position_details:ticket?[{ticket,comment,net:'1.00',lots:'.01'}]:[]});
const group={id:'trade-original',legs:[{account:'100',symbol:'GOLD',ticket:'11',comment:'one'},{account:'200',symbol:'GOLD',ticket:'22',comment:'two'}]};

test('split recovery fills remain one selectable parent with every close ticket',()=>{
 const left=account('100','11','one');left.position_details.push({ticket:'33',comment:'repair',net:'2.00',lots:'.01'});
 const expanded={...group,expanded:true,legs:[...group.legs,{account:'100',symbol:'GOLD',ticket:'33',comment:'repair'}]};
 const result=groupPositions([left,account('200','22','two')],[expanded]);
 assert.equal(result.paired.length,1);assert.equal(result.paired[0].id,'trade-original');
 assert.deepEqual(result.paired[0].rows.map(row=>row.position.ticket),['11','33','22']);
});

test('split surviving recovery leg keeps all exact tickets under parent',()=>{
 const left=account('100','11','one');left.position_details.push({ticket:'33',comment:'repair'});
 const expanded={id:'parent',expanded:true,legs:[{account:'100',symbol:'GOLD',ticket:'11',comment:'one'},{account:'100',symbol:'GOLD',ticket:'33',comment:'repair'}]};
 const result=groupPositions([left,account('200')],[expanded]);
 assert.equal(result.paired[0].rows.length,2);assert.equal(result.paired[0].id,'parent');
});
test('remaining second leg keeps original trade identity and exact account',()=>{
 const result=groupPositions([account('100'),account('200','22','two')],[group]);
 assert.equal(result.paired.length,1);assert.equal(result.paired[0].rows.length,1);
 assert.equal(result.paired[0].id,'trade-original');assert.equal(result.paired[0].rows[0].account.account,'200');
});
test('row order cannot switch accounts or pair unrelated comments',()=>{
 const result=groupPositions([account('200','22','two'),account('100','11','one')],[group]);
 assert.deepEqual(result.paired[0].rows.map(row=>row.position.ticket),['22','11']);
 const wrong=groupPositions([account('100','11','wrong'),account('200','22','two')],[group]);
 assert.equal(wrong.paired[0].rows.length,1);assert.equal(wrong.blocks.filter(block=>!block.matched).length,1);
});
test('ticket can never belong to two groups or match ambiguous duplicate rows',()=>{
 const accounts=[account('100','11','one'),account('200','22','two')];
 assert.equal(groupPositions(accounts,[group,{...group,id:'other'}]).paired.length,1);
 accounts[0].position_details.push({...accounts[0].position_details[0]});
 const duplicate=groupPositions(accounts,[group]);assert.equal(duplicate.ambiguous.length,1);
 assert.equal(duplicate.paired[0].rows.length,1);
});
test('long history is bounded without dropping unresolved identities',()=>{
 const jobs=Array.from({length:10000},(_,i)=>({id:String(i),status:i%1000===0?'uncertain':'failed',created_at:i}));
 const kept=retainExecutionJobs(jobs);
 assert.equal(kept.filter(job=>job.status==='failed').length,100);
 assert.equal(kept.filter(job=>job.status==='uncertain').length,10);
 assert.equal(kept[0].id,'9999');
});
test('gateway and request timeouts are ambiguous, validation refusals are definite',()=>{
 for(const code of [500,502,503,504,408])assert.equal(ambiguousHttpStatus(code),true);
 for(const code of [400,401,403,409,422])assert.equal(ambiguousHttpStatus(code),false);
});
