import test from 'node:test';
import assert from 'node:assert/strict';
import {executionWarnings,executionFailureText} from '../src/execution-warnings.ts';
const child={id:'child',kind:'pair',status:'partially_closed'};
test('batch and child produce one warning while batch retains reconciliation target',()=>{
 const batch={id:'batch',kind:'close_all',status:'partially_closed',result:{results:[null,{request_id:'child'}]}};
 assert.deepEqual(executionWarnings([child,batch]),[batch]);
});
test('child warning remains when batch is absent, resolved or terminal',()=>{
 for(const batch of [null,{id:'batch',kind:'close_all',status:'closed',result:{results:[{request_id:'child'}]}},{id:'batch',kind:'close_all',status:'partially_closed',exposure_resolved:true,result:{results:[{request_id:'child'}]}}]){
  assert.deepEqual(executionWarnings(batch?[batch,child]:[child]),[child]);
 }
});
test('resolved historical incidents are omitted without changing audit records',()=>{
 const resolved={...child,exposure_resolved:true};assert.deepEqual(executionWarnings([resolved]),[]);assert.equal(resolved.status,'partially_closed');
});
test('preflight stale prices explain that neither order was sent',()=>{
 assert.equal(executionFailureText('Account preflight failed; neither order was sent. Leg 2: quote is stale'), 'Not sent: waiting for fresh MT5 prices');
});
test('mixed or uncertain executions are never disguised as unsent requests',()=>{
 const error='Pair incomplete. One leg filled; the other quote was stale';
 assert.equal(executionFailureText(error),error);
});
