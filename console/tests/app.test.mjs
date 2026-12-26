import test from 'node:test';
import assert from 'node:assert/strict';

class Element {
 constructor(id='') {this.id=id;this.children=[];this.listeners={};this.value='';this.textContent='';this.disabled=false;this.hidden=false;this.elements=[];}
 addEventListener(kind,handler) {this.listeners[kind]=handler;}
 append(child) {this.children.push(child);}
 replaceChildren(...children) {this.children=children;}
 reset() {this.value='';}
 fire(kind) {if(kind==='click'&&this.disabled)return;return (this.listeners[kind]??this['on'+kind])?.({preventDefault(){}});}
}
const tick=()=>new Promise(resolve=>setImmediate(resolve));
const json=(value,status=200)=>new Response(JSON.stringify(value),{status});
function deferred() {let resolve;const promise=new Promise(r=>resolve=r);return {promise,resolve};}

test('agent selection clears old rows and paging through failure and out-of-order completion',async()=>{
 const elements=new Map();const get=id=>{if(!elements.has(id))elements.set(id,new Element(id));return elements.get(id);};
 const oldDocument=globalThis.document,oldFetch=globalThis.fetch;
 globalThis.document={getElementById:get,createElement:()=>new Element(),querySelectorAll:()=>[]};
 let held=null,failB=false,commandBody=null,receiptValue={},attemptPageHeld=null;const attemptRequests=[];
 const agentPage=agent=>({decisions:[{decision_id:agent+'-d',cursor:0,action_count:1}],actions:[{action_id:agent+'-x',kind:'finish',status:'delivered'}],next_cursor:agent+'-next'});
 globalThis.fetch=async function(path,options) {
  assert.equal(this,globalThis);
  if(path==='/v1/me')return json({subject:'s',organization_id:'o',role:'admin'});
  if(path==='/v1/experiments?limit=20')return json({experiments:[{id:'r',revision:1}],next_cursor:''});
  if(path==='/v1/experiments/r')return json({id:'r',revision:1});
  if(path==='/v1/experiments/r/policy')return json({revision:1});
  if(path==='/v1/experiments/r/events?limit=20')return json({events:[],next_cursor:''});
  if(path==='/v1/experiments/r/agents?limit=20')return json({agents:[{agent_id:'a',status:'idle',observed_policy_revision:0},{agent_id:'b',status:'idle',observed_policy_revision:0}],next_cursor:''});
  if(path==='/v1/experiments/r/commands') {commandBody=JSON.parse(options.body);return json({},202);}
  if(path.startsWith('/v1/experiments/r/operations/'))return json(receiptValue);
  if(path.includes('/runtime-attempts?limit=20&cursor=')){attemptRequests.push(path);return attemptPageHeld?attemptPageHeld.promise:json({attempts:[{id:'late',attempt_id:'later-unknown',state:'unknown',cleanup:'pending'}],next_cursor:''});}
  if(path.includes('/gateway-attempts?limit=20&cursor=')){attemptRequests.push(path);return json({attempts:[{id:'late-g',attempt_id:'later-gateway',state:'unknown',cleanup:'pending'}],next_cursor:''});}
  if(path.endsWith('/runtime-attempts?limit=20'))return json({attempts:[{id:'decision',attempt_id:'runtime-1',state:'executing',cleanup:'unknown',settlement_kind:'unknown',next_action:'operator_rearm_original_cleanup',physical_state:'held',freshness:'stale',desired_revision:3,applied_revision:null}],next_cursor:'runtime-next'});
  if(path.endsWith('/gateway-attempts?limit=20'))return json({attempts:[],next_cursor:'gateway-next'});
  const match=/\/agents\/([ab])(?:\/(decisions|actions)\?limit=20&view=metadata)?$/.exec(path);
  if(match) {
   const [,agent,kind]=match;
   if(agent==='b'&&!kind&&held)return held.promise;
   if(agent==='b'&&!kind&&failB)return json({error:{code:'unavailable'}},503);
   return json(kind?{[kind]:agentPage(agent)[kind],next_cursor:agent+'-next'}:{agent_id:agent,state:{private:agent}});
  }
  throw Error('Unexpected path '+path);
 };
 try {
  await import('../dist/app.js?selection-and-receipt-regression');
  get('token').value='token';await get('login').fire('submit');
  get('runs').children[0].children[0].fire('click');await tick();
  get('agents').children[0].children[0].fire('click');await tick();
  assert.match(get('runtime-attempts').children[0].children[0].textContent,/cleanup unknown/);assert.match(get('runtime-attempts').children[0].children[0].textContent,/operator_rearm_original_cleanup/);assert.match(get('agent').textContent,/"agent_id": "a"/);assert.equal(get('decisions').children.length,1);assert.equal(get('next-decisions').disabled,false);
  assert.equal(get('next-runtime-attempts').disabled,false);assert.equal(get('next-gateway-attempts').disabled,false);
  get('next-runtime-attempts').fire('click');get('next-gateway-attempts').fire('click');await tick();
  assert.match(get('runtime-attempts').children[0].children[0].textContent,/later-unknown/);assert.match(get('gateway-attempts').children[0].children[0].textContent,/later-gateway/);assert.equal(get('next-runtime-attempts').disabled,true);assert.equal(attemptRequests.length,2);
  get('agents').children[0].children[0].fire('click');await tick();attemptPageHeld=deferred();get('next-runtime-attempts').fire('click');
  held=deferred();get('agents').children[1].children[0].fire('click');
  assert.equal(get('next-runtime-attempts').disabled,true);assert.equal(get('next-gateway-attempts').disabled,true);
  assert.equal(get('agent').textContent,'');assert.equal(get('decisions').children.length,0);assert.equal(get('actions').children.length,0);assert.equal(get('next-decisions').disabled,true);assert.equal(get('next-actions').disabled,true);
  get('agents').children[0].children[0].fire('click');await tick();
  attemptPageHeld.resolve(json({attempts:[{id:'stale',attempt_id:'stale-runtime',state:'unknown'}],next_cursor:'stale'}));attemptPageHeld=null;
  held.resolve(json({agent_id:'b',state:{private:'b'}}));held=null;await tick();
  assert.doesNotMatch(get('runtime-attempts').children[0].children[0].textContent,/stale-runtime/);
  assert.match(get('agent').textContent,/"agent_id": "a"/);assert.match(get('decisions').children[0].children[0].textContent,/a-d/);
  failB=true;get('agents').children[1].children[0].fire('click');await tick();
  assert.equal(get('agent').textContent,'');assert.equal(get('decisions').children.length,0);assert.equal(get('actions').children.length,0);assert.equal(get('next-decisions').disabled,true);assert.equal(get('next-actions').disabled,true);assert.match(get('agent-freshness').textContent,/STALE/);
  // Malformed success and foreign operation receipts must not release identity.
  await get('cancel').fire('click');await tick();
  assert.ok(commandBody.operation_id);assert.match(get('command-status').textContent,/Outcome unknown/);assert.equal(get('new-command').disabled,true);
  receiptValue={operation_id:'foreign',revision:2,state:'completed',policy_effect:'fence'};await get('reconcile').fire('click');await tick();assert.equal(get('new-command').disabled,true);
  receiptValue={operation_id:commandBody.operation_id,revision:3,state:'completed',policy_effect:'fence'};await get('reconcile').fire('click');await tick();assert.equal(get('new-command').disabled,true);
  receiptValue={operation_id:commandBody.operation_id,revision:2,state:'completed',policy_effect:'fence'};await get('reconcile').fire('click');await tick();assert.equal(get('new-command').disabled,false);
 } finally {globalThis.document=oldDocument;globalThis.fetch=oldFetch;}
});

test('actual mutation handler retains exact identity on committed 503 and distinguishes 4xx/read errors',async()=>{
 const elements=new Map();const get=id=>{if(!elements.has(id))elements.set(id,new Element(id));return elements.get(id);};
 const oldDocument=globalThis.document,oldFetch=globalThis.fetch;
 globalThis.document={getElementById:get,createElement:()=>new Element(),querySelectorAll:()=>[]};
 const bodies=[];const committed=new Map();let status=503,readFailure=false;
 globalThis.fetch=async (path,options)=>{
  if(path==='/v1/me')return json({subject:'s',organization_id:'o',role:'admin'});
  if(path==='/v1/experiments?limit=20')return json({experiments:[{id:'r',revision:1}],next_cursor:''});
  if(path==='/v1/experiments/r')return json(readFailure?{error:{code:'unavailable'}}:{id:'r',revision:1},readFailure?503:200);
  if(path.endsWith('/policy'))return json({revision:1});
  if(path.includes('/events?'))return json({events:[],next_cursor:''});
  if(path.includes('/agents?'))return json({agents:[],next_cursor:''});
  if(path.endsWith('/commands')){
   bodies.push(options.body);const c=JSON.parse(options.body);
   if(status===403)return json({error:{code:'denied'}},403);
   if(committed.has(c.operation_id))assert.equal(committed.get(c.operation_id),options.body);
   committed.set(c.operation_id,options.body);
   return status===503?json({error:{code:'unavailable'}},503):json({operation_id:c.operation_id,revision:2,state:'accepted',policy_effect:'fence'},202);
  }
  if(path.includes('/operations/'))return json({operation_id:[...committed.keys()][0],revision:2,state:'accepted',policy_effect:'fence'});
  throw Error('Unexpected path '+path);
 };
 try {
  await import('../dist/app.js?server-uncertainty');get('token').value='synthetic';await get('login').fire('submit');get('runs').children[0].children[0].fire('click');await tick();
  await get('cancel').fire('click');await tick();
  assert.match(get('command-status').textContent,/Outcome unknown/);assert.equal(get('new-command').disabled,true);
  status=202;await get('replay').fire('click');await tick();assert.equal(bodies.length,2);assert.equal(bodies[0],bodies[1]);assert.equal(committed.size,1);
  await get('reconcile').fire('click');await tick();assert.match(get('receipt').textContent,/accepted/);assert.equal(get('new-command').disabled,false);
  get('new-command').fire('click');await tick();status=403;await get('cancel').fire('click');await tick();assert.match(get('command-status').textContent,/Rejected/);assert.equal(get('new-command').disabled,false);
  readFailure=true;await get('refresh').fire('click');await tick();assert.match(get('error').textContent,/unavailable/);assert.doesNotMatch(get('error').textContent,/outcome_unknown/);
 }finally{globalThis.document=oldDocument;globalThis.fetch=oldFetch;}
});

test('ordinary next pages keep limit/cursor while journal next pages request metadata',async()=>{
 const elements=new Map();const get=id=>{if(!elements.has(id))elements.set(id,new Element(id));return elements.get(id);};
 const oldDocument=globalThis.document,oldFetch=globalThis.fetch;const requests=[];
 globalThis.document={getElementById:get,createElement:()=>new Element(),querySelectorAll:()=>[]};
 globalThis.fetch=async path=>{
  requests.push(path);const u=new URL(path,'http://fixture');
  if(path==='/v1/me')return json({subject:'s',organization_id:'o',role:'admin'});
  if(path==='/v1/experiments?limit=20')return json({experiments:[{id:'r',revision:1}],next_cursor:''});
  if(path==='/v1/experiments/r')return json({id:'r',revision:1});
  if(path.endsWith('/policy'))return json({revision:1});
  for(const kind of ['events','agents'])if(u.pathname===`/v1/experiments/r/${kind}`){
   // The existing HTTP/v1 page allowlist; no journal-only parameter accepted.
   if([...u.searchParams.keys()].some(key=>!['limit','cursor'].includes(key)))return json({error:{code:'invalid',message:'invalid request'}},400);
   assert.equal(u.searchParams.get('limit'),'20');const next=u.searchParams.has('cursor');
   if(kind==='events')return json({events:[{sequence:next?7:1}],next_cursor:next?'':'7'});
   return json({agents:[{agent_id:next?'b':'a',status:'idle',observed_policy_revision:1}],next_cursor:next?'':'next agents'});
  }
  if(u.pathname==='/v1/experiments/r/agents/b')return json({agent_id:'b'});
  for(const kind of ['decisions','actions'])if(u.pathname===`/v1/experiments/r/agents/b/${kind}`){
   assert.deepEqual([...u.searchParams.keys()].sort(),u.searchParams.has('cursor')?['cursor','limit','view']:['limit','view']);
   assert.equal(u.searchParams.get('view'),'metadata');const next=u.searchParams.has('cursor');
   return json({[kind]:kind==='decisions'?[{decision_id:next?'d-next':'d-first',cursor:0,action_count:1}]:[{action_id:next?'x-next':'x-first',kind:'finish',status:'delivered'}],next_cursor:next?'':'9'});
  }
  if(u.pathname.endsWith('-attempts'))return json({attempts:[],next_cursor:''});
  throw Error('Unexpected path '+path);
 };
 try{
  await import('../dist/app.js?ordinary-and-journal-cursor-contract');get('token').value='fixture';await get('login').fire('submit');get('runs').children[0].children[0].fire('click');await tick();
  assert.equal(get('next-events').disabled,false);assert.equal(get('next-agents').disabled,false);
  get('next-events').fire('click');get('next-agents').fire('click');await tick();
  assert.equal(get('next-events').disabled,true);assert.equal(get('next-agents').disabled,true);assert.match(get('events').textContent,/"sequence": 7/);assert.match(get('agents').children[0].children[0].textContent,/b — idle/);
  assert.ok(requests.includes('/v1/experiments/r/events?limit=20&cursor=7'));assert.ok(requests.includes('/v1/experiments/r/agents?limit=20&cursor=next%20agents'));
  get('agents').children[0].children[0].fire('click');await tick();get('next-decisions').fire('click');get('next-actions').fire('click');await tick();
  assert.match(get('decisions').children[0].children[0].textContent,/d-next/);assert.match(get('actions').children[0].children[0].textContent,/x-next/);
  assert.ok(requests.includes('/v1/experiments/r/agents/b/decisions?limit=20&view=metadata&cursor=9'));assert.ok(requests.includes('/v1/experiments/r/agents/b/actions?limit=20&view=metadata&cursor=9'));
 }finally{globalThis.document=oldDocument;globalThis.fetch=oldFetch;}
});
