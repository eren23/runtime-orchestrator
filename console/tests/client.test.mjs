import test from 'node:test';
import assert from 'node:assert/strict';
import {API, APIError, ViewState, parseJSON, makeCommand, artifactDownload} from '../dist/client.js';

test('loss of reply preserves exact command and credentials stay in header',async()=>{
 const requests=[];
 const api=new API(async(path,options)=>{requests.push({path,...options}); if(requests.length===1) throw Error('secret'); return new Response('{"operation_id":"op","state":"accepted","revision":2,"policy_effect":"policy/v1"}',{status:202});});
 api.login('private-token'); const command=makeCommand('update',1,{schema_version:1,type:'policy.patch',pause_new_admission:true},'op');
 await assert.rejects(api.command('run',command),e=>e.code==='outcome_unknown'&&!e.message.includes('secret'));
 await api.command('run',command);
 assert.equal(requests[0].body,requests[1].body);assert.equal(requests[0].headers.Authorization,'Bearer private-token');assert.equal(requests[0].redirect,'error');assert.equal(requests[0].path,'/v1/experiments/run/commands');
 api.logout(); await assert.rejects(api.get('/v1/me'),e=>e.code==='unauthenticated');
});
test('bounded decoding preserves integer display and rejects unsafe mutations',async()=>{
 const parsed=parseJSON('{"reserved":{"micros":9223372036854775807},"state":"9007199254740993"}');
 assert.equal(parsed.reserved.micros,'9223372036854775807');assert.equal(parsed.state,'9007199254740993');
 assert.throws(()=>makeCommand('cancel',9007199254740992,{},'op'));
 const api=new API(async()=>new Response('x'.repeat(1048577)));api.login('token');await assert.rejects(api.get('/v1/me'),e=>e.code==='response_too_large');
 const bad=new API(async()=>new Response('{"error":{"code":"denied","message":"private-token"}}',{status:403}));bad.login('token');await assert.rejects(bad.get('/v1/me'),e=>e.code==='denied'&&!e.message.includes('private-token'));
});
test('selection epochs and logout discard stale private results',()=>{
 const state=new ViewState();const old=state.select('old');const next=state.select('new');
 assert.equal(state.success(old,{id:'old'}),false);assert.equal(state.success(next,{id:'new'}),true);
 assert.equal(state.data.id,'new');assert.ok(state.lastSuccess);
 state.fail(next,'unavailable');assert.equal(state.stale,true);assert.equal(state.data.id,'new');
 state.clear();assert.equal(state.data,null);assert.equal(state.selected,'');assert.equal(state.success(next,{id:'leak'}),false);
});
test('artifact export verifies digest and always uses inert binary attachment',async()=>{
 const bytes=new TextEncoder().encode('<svg onload="alert(1)">');const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');
 const artifact={artifact_id:'a',content:btoa(String.fromCharCode(...bytes)),size:bytes.length,sha256:digest,media_type:'image/svg+xml'};
 const result=await artifactDownload(artifact);assert.equal(result.blob.type,'application/octet-stream');assert.equal(result.filename,'artifact-a.bin');
 await assert.rejects(artifactDownload({...artifact,sha256:'0'.repeat(64)}),/integrity/);
});
test('aborted request is distinguishable and no retry occurs',async()=>{
 let calls=0;const api=new API(async()=>{calls++;throw new DOMException('superseded','AbortError');});api.login('token');
 await assert.rejects(api.get('/v1/me'),e=>e.name==='AbortError');assert.equal(calls,1);
});
test('malformed successful mutation response retains unknown outcome',async()=>{
 const api=new API(async()=>new Response('not json',{status:202}));api.login('token');
 await assert.rejects(api.command('r',makeCommand('cancel',1,{},'op')),e=>e.code==='outcome_unknown');
});
test('valid public unicode identities remain addressable',async()=>{
 const seen=[];const api=new API(async(path)=>{seen.push(path);return new Response('{"operation_id":"op","state":"accepted","revision":2,"policy_effect":"fence"}');});api.login('token');
 await api.command('run café',makeCommand('cancel',1,{},'op'));
 assert.equal(seen[0],'/v1/experiments/run%20caf%C3%A9/commands');
});
test('default browser fetch retains the global receiver',async()=>{
 const original=globalThis.fetch;let receiver;
 globalThis.fetch=async function(path,options) {receiver=this;if(this!==globalThis)throw new TypeError('Illegal invocation');return new Response('{"organization_id":"o","subject":"s","role":"reader"}');};
 try {const api=new API();api.login('token');assert.equal((await api.get('/v1/me')).role,'reader');assert.equal(receiver,globalThis);}
 finally {globalThis.fetch=original;}
});
test('valid JSON without a matching complete command receipt remains unknown',async()=>{
 const invalid=[{}, {operation_id:'other',revision:2,state:'accepted',policy_effect:'fence'}, {operation_id:'op',revision:0,state:'accepted',policy_effect:'fence'}, {operation_id:'op',revision:3,state:'accepted',policy_effect:'fence'}, {operation_id:'op',revision:2,state:'invented',policy_effect:'fence'}, {operation_id:'op',revision:2,state:'accepted'}, {operation_id:'op',revision:2,state:'accepted',policy_effect:'made-up'}];
 for(const value of invalid) {const api=new API(async()=>new Response(JSON.stringify(value),{status:202}));api.login('token');await assert.rejects(api.command('r',makeCommand('cancel',1,{},'op')),e=>e.code==='outcome_unknown');}
});
test('receipt reconciliation rejects invalid shape and foreign operation identity',async()=>{
 for(const value of [{},{operation_id:'different',revision:2,state:'completed',policy_effect:'fence'},{operation_id:'op',revision:-1,state:'completed',policy_effect:'fence'}]) {
  const api=new API(async()=>new Response(JSON.stringify(value)));api.login('token');await assert.rejects(api.receipt('r','op'),e=>e.code==='invalid_receipt');
 }
 const api=new API(async()=>new Response('{"operation_id":"op","revision":9223372036854775807,"state":"completed","policy_effect":"fence"}'));api.login('token');assert.equal((await api.receipt('r','op')).revision,'9223372036854775807');
});
test('retention pending and final receipts remain distinct validated outcomes',async()=>{
 for(const effect of ['retention/closing','retention/closed','retention/pin_pending','retention/pinned','retention/pin_denied']){
  const state=effect.endsWith('pending')||effect.endsWith('closing')?'accepted':'completed';
  const api=new API(async()=>new Response(JSON.stringify({operation_id:'op',revision:3,state,policy_effect:effect})));
  api.login('token');const got=await api.receipt('r','op');assert.equal(got.policy_effect,effect);assert.equal(got.state,state);
 }
});
