import {API,APIError,ViewState,makeCommand,identity,artifactDownload,type Command,type JSONValue} from './client.js';
const api=new API(),view=new ViewState();
const el=<T extends HTMLElement=HTMLElement>(id:string)=>document.getElementById(id) as T;
const input=(id:string)=>el<HTMLInputElement>(id).value;
const text=(id:string,value:unknown)=>{el(id).textContent=typeof value==='string'?value:JSON.stringify(value,null,2);};
const button=(id:string,disabled:boolean)=>{el<HTMLButtonElement>(id).disabled=disabled;};
let session=0,role='',runCursor='',eventCursor='',agentCursor='',decisionCursor='',actionCursor='',selectedAgent='',agentEpoch=0;
const attemptCursors:Record<string,string>={'runtime-attempts':'','gateway-attempts':''};
let pending=false,retained:{run:string;command:Command;uncertain:boolean}|null=null,downloadURL='';
let controller=new AbortController();
const runPath=()=>`/v1/experiments/${identity(view.selected)}`;
function safeError(error:unknown) {return error instanceof APIError?error.message:error instanceof DOMException&&error.name==='AbortError'?'Request superseded':'Request failed';}
function clearDownload() {if(downloadURL) URL.revokeObjectURL(downloadURL);downloadURL='';el('download').hidden=true;text('artifact-preview','');}
function controls() {
 const can=!!view.data&&!view.stale&&(role==='operator'||role==='admin')&&!pending&&!retained;
 for(const id of ['pause','resume','cancel']) button(id,!can);
 for(const form of ['agent-policy','limit-policy']) for(const item of el<HTMLFormElement>(form).elements) (item as HTMLInputElement).disabled=!can;
 button('reconcile',!retained||pending);button('replay',!retained||pending);button('new-command',!retained||retained.uncertain||pending);
 button('refresh',!view.selected);
}
function freshness() {text('freshness',`${view.stale?'STALE':'Current at last fetch'} — last successful fetch: ${view.lastSuccess??'never'}${view.error?' — '+view.error:''}`);controls();}
function fail(error:unknown) {text('error',safeError(error));}
function listButtons(id:string,rows:JSONValue[],label:(v:JSONValue)=>string,onClick:(v:JSONValue)=>void) {
 const list=el(id);list.replaceChildren();
 for(const row of rows) {const li=document.createElement('li'),b=document.createElement('button');b.textContent=label(row);b.type='button';b.addEventListener('click',()=>onClick(row));li.append(b);list.append(li);}
}
async function listRuns(next=false) {
 const generation=session;
 try {const data=await api.get('/v1/experiments?limit=20'+(next&&runCursor?'&cursor='+encodeURIComponent(runCursor):''));if(generation!==session)return;
 runCursor=data.next_cursor;listButtons('runs',data.experiments,v=>`${v.id} — revision ${v.revision}`,v=>void selectRun(v.id));button('next-runs',!runCursor);text('error','');}
 catch(error) {if(generation===session)fail(error);}
}
async function selectRun(run:string) {
 controller.abort();controller=new AbortController();view.select(run);agentEpoch++;selectedAgent='';eventCursor=agentCursor=decisionCursor=actionCursor='';
 for(const id of ['experiment','policy','events','agent','agent-freshness','detail']) text(id,'');for(const id of ['agents','decisions','actions','runtime-attempts','gateway-attempts'])el(id).replaceChildren();
 for(const id of ['next-events','next-agents','next-decisions','next-actions','next-runtime-attempts','next-gateway-attempts'])button(id,true);clearDownload();freshness();await refresh();
}
async function refresh() {
 if(!view.selected)return;
 const epoch=++view.epoch,base=runPath();view.stale=true;freshness();
 try {
 const [experiment,policy,events,agents]=await Promise.all([api.get(base,controller.signal),api.get(base+'/policy',controller.signal),api.get(base+'/events?limit=20',controller.signal),api.get(base+'/agents?limit=20',controller.signal)]);
 if(!view.success(epoch,{experiment,policy}))return;
 text('experiment',experiment);text('policy',policy);showEvents(events);showAgents(agents);text('error','');freshness();
 }catch(error) {view.fail(epoch,safeError(error));if(epoch===view.epoch){freshness();fail(error);}}
}
function showEvents(data:JSONValue) {text('events',data.events);eventCursor=data.next_cursor;button('next-events',!eventCursor);}
function showAgents(data:JSONValue) {agentCursor=data.next_cursor;listButtons('agents',data.agents,v=>`${v.agent_id} — ${v.status}; observed policy ${v.observed_policy_revision}`,v=>void selectAgent(v.agent_id));button('next-agents',!agentCursor);}
async function page(kind:'events'|'agents') {
 const epoch=view.epoch,cursor=kind==='events'?eventCursor:agentCursor;
 try {const data=await api.get(runPath()+`/${kind}?limit=20&cursor=${encodeURIComponent(cursor)}`,controller.signal);if(epoch!==view.epoch)return;if(kind==='events')showEvents(data);else showAgents(data);}
 catch(error) {if(epoch===view.epoch) {view.fail(epoch,safeError(error));freshness();fail(error);}}
}
async function selectAgent(agent:string) {
 selectedAgent=agent;const selection=++agentEpoch,epoch=view.epoch;
 decisionCursor=actionCursor='';for(const kind of ['runtime-attempts','gateway-attempts']){attemptCursors[kind]='';button('next-'+kind,true);}text('agent','');text('detail','');el('runtime-attempts').replaceChildren();el('gateway-attempts').replaceChildren();
 for(const kind of ['decisions','actions']){el(kind).replaceChildren();button('next-'+kind,true);}
 text('agent-freshness','Loading agent…');
 try {const base=runPath()+'/agents/'+identity(agent);const [state,decisions,actions,runtimeAttempts,gatewayAttempts]=await Promise.all([api.get(base,controller.signal),api.get(base+'/decisions?limit=20&view=metadata',controller.signal),api.get(base+'/actions?limit=20&view=metadata',controller.signal),api.get(base+'/runtime-attempts?limit=20',controller.signal),api.get(base+'/gateway-attempts?limit=20',controller.signal)]);
 if(epoch!==view.epoch||selection!==agentEpoch)return;text('agent',state);text('agent-freshness','Last successful agent fetch: '+new Date().toISOString());showResults('decisions',decisions);showResults('actions',actions);for(const [kind,data] of [['runtime-attempts',runtimeAttempts],['gateway-attempts',gatewayAttempts]] as [string,JSONValue][]){showAttempts(kind,data);}}
 catch(error) {if(epoch===view.epoch&&selection===agentEpoch){text('agent-freshness','STALE — '+safeError(error));fail(error);}}
}
function showAttempts(kind:string,data:JSONValue) {
 attemptCursors[kind]=data.next_cursor;listButtons(kind,data.attempts,v=>`${v.attempt_id}: ${v.state}; cleanup ${v.cleanup}; settlement ${v.settlement_kind||'unknown'}; physical ${v.physical_state||'unknown'}; desired ${v.desired_revision??'unknown'} / applied ${v.applied_revision??'unknown'} (${v.freshness||'unknown'}); wait ${v.wait_reason||'none'}; retries ${v.cleanup_attempts??v.accounting_attempts??0}${v.cleanup_attempts_exhausted||v.accounting_attempts_exhausted?' exhausted':''}; next ${v.next_action||'inspect'}`,v=>void detail(kind,v.id));button('next-'+kind,!data.next_cursor);
}
async function attemptsPage(kind:string) {
 const epoch=view.epoch,selection=agentEpoch,cursor=attemptCursors[kind];if(!selectedAgent||!cursor)return;button('next-'+kind,true);
 try {const data=await api.get(runPath()+'/agents/'+identity(selectedAgent)+`/${kind}?limit=20&cursor=${encodeURIComponent(cursor)}`,controller.signal);if(epoch===view.epoch&&selection===agentEpoch)showAttempts(kind,data);}
 catch(error){if(epoch===view.epoch&&selection===agentEpoch){button('next-'+kind,false);fail(error);}}
}
function showResults(kind:'decisions'|'actions',data:JSONValue) {
 if(kind==='decisions')decisionCursor=data.next_cursor;else actionCursor=data.next_cursor;
 listButtons(kind,data[kind],v=>kind==='decisions'?`${v.decision_id} — cursor ${v.cursor}, ${v.action_count} actions`:`${v.action_id} — ${v.kind}, ${v.status}${v.reason?' ('+v.reason+')':''}`,v=>void detail(kind,v[kind==='decisions'?'decision_id':'action_id']));button('next-'+kind,!data.next_cursor);
}
async function resultsPage(kind:'decisions'|'actions') {
 const epoch=view.epoch,selection=agentEpoch;
 try {const cursor=kind==='decisions'?decisionCursor:actionCursor;const data=await api.get(runPath()+'/agents/'+identity(selectedAgent)+`/${kind}?limit=20&view=metadata&cursor=${encodeURIComponent(cursor)}`,controller.signal);if(epoch===view.epoch&&selection===agentEpoch)showResults(kind,data);}
 catch(error){if(epoch===view.epoch&&selection===agentEpoch)fail(error);}
}
async function detail(kind:string,id:string) {
 const epoch=view.epoch,selection=agentEpoch;
 try {const data=await api.get(runPath()+'/agents/'+identity(selectedAgent)+`/${kind}/`+identity(id),controller.signal);if(epoch===view.epoch&&selection===agentEpoch)text('detail',data);}
 catch(error){if(epoch===view.epoch&&selection===agentEpoch)fail(error);}
}
async function submit(kind:'update'|'cancel',payload:JSONValue) {
 if(pending||retained||!view.data||view.stale)return;
 try {retained={run:view.selected,command:makeCommand(kind,view.data.policy.revision,payload),uncertain:true};await sendRetained();}catch(error){fail(error);controls();}
}
async function sendRetained() {
 if(!retained||pending)return;const held=retained,generation=session;pending=true;controls();text('command-status',`Submitting ${held.command.operation_id} for ${held.run}`);
 try {const receipt=await api.command(held.run,held.command);if(generation!==session)return;held.uncertain=false;text('receipt',receipt);text('command-status','Accepted authority change. Processing / observed revision / physical runtime state remain separate.');if(held.run===view.selected)await refresh();}
 catch(error) {if(generation!==session)return;
 // All transport/response failures retain identity. A known rejection permits a
 // deliberately new command only after refresh; exact replay stays available.
 held.uncertain=!(error instanceof APIError&&error.status>=400&&error.status<500&&error.code!=='outcome_unknown');text('command-status',held.uncertain?'Outcome unknown. Look up receipt or replay this exact command.':'Rejected. Refresh authoritative policy before creating a new command.');fail(error);if(error instanceof APIError&&error.code==='conflict'&&held.run===view.selected)await refresh();
 }finally {if(generation===session){pending=false;controls();}}
}
async function lookup(run:string,operation:string,held=retained) {
 const generation=session,epoch=view.epoch;
 try {const receipt=await api.receipt(run,operation,held?.command.expected_revision);if(generation!==session||epoch!==view.epoch)return;text('receipt',receipt);text('command-status',`Receipt for ${run}: ${receipt.state}; this is control processing only.`);if(held&&held===retained)held.uncertain=false;controls();}
 catch(error){if(generation===session&&epoch===view.epoch)fail(error);}
}
el<HTMLFormElement>('login').addEventListener('submit',async event=>{
 event.preventDefault();const generation=++session;
 try {api.login(input('token'));el<HTMLInputElement>('token').value='';const principal=await api.get('/v1/me');if(generation!==session)return;role=principal.role;text('principal',`${principal.subject} · ${principal.organization_id} · ${role} (server authoritative)`);el('private').hidden=false;el('login').hidden=true;el('logout').hidden=false;await listRuns();}
 catch(error){if(generation===session){api.logout();fail(error);}}
});
el('logout').addEventListener('click',()=>{
 session++;for(const kind of ['runtime-attempts','gateway-attempts']){attemptCursors[kind]='';button('next-'+kind,true);}controller.abort();controller=new AbortController();api.logout();view.clear();agentEpoch++;retained=null;pending=false;role='';selectedAgent='';clearDownload();
 for(const id of ['runs','agents','decisions','actions','runtime-attempts','gateway-attempts'])el(id).replaceChildren();for(const id of ['experiment','policy','events','agent','detail','receipt','command-status','error','agent-freshness'])text(id,'');
 for(const form of document.querySelectorAll('form'))form.reset();el('private').hidden=true;el('login').hidden=false;el('logout').hidden=true;text('principal','Disconnected. Credentials stay in memory.');freshness();
});
el('refresh-runs').onclick=()=>void listRuns();el('next-runs').onclick=()=>void listRuns(true);el('refresh').onclick=()=>void refresh();
for(const kind of ['runtime-attempts','gateway-attempts'])el('next-'+kind).onclick=()=>void attemptsPage(kind);
el('next-events').onclick=()=>void page('events');el('next-agents').onclick=()=>void page('agents');el('next-decisions').onclick=()=>void resultsPage('decisions');el('next-actions').onclick=()=>void resultsPage('actions');
el('pause').onclick=()=>void submit('update',{schema_version:1,type:'policy.patch',pause_new_admission:true});el('resume').onclick=()=>void submit('update',{schema_version:1,type:'policy.patch',pause_new_admission:false});el('cancel').onclick=()=>void submit('cancel',{});
el('replay').onclick=()=>void sendRetained();el('reconcile').onclick=()=>{if(retained)void lookup(retained.run,retained.command.operation_id);};el('new-command').onclick=()=>{if(retained&&!retained.uncertain&&!pending){retained=null;text('command-status','Ready for a new command identity.');text('receipt','');controls();}};
el<HTMLFormElement>('receipt-lookup').onsubmit=event=>{event.preventDefault();if(view.selected)void lookup(view.selected,input('operation-id'),null);};
el<HTMLFormElement>('agent-policy').onsubmit=event=>{
 event.preventDefault();try {const agent:JSONValue={id:input('target-agent')};identity(agent.id);if(input('agent-role'))agent.role=input('agent-role');if(input('disabled'))agent.disabled=input('disabled')==='true';if(el<HTMLInputElement>('change-recipients').checked){agent.recipients=input('recipients').trim()?input('recipients').split(',').map(x=>x.trim()):[];for(const recipient of agent.recipients)identity(recipient);if(agent.recipients.length>1000||new Set(agent.recipients).size!==agent.recipients.length)throw new APIError('invalid_recipients');}if(Object.keys(agent).length===1)throw new APIError('empty_patch');void submit('update',{schema_version:1,type:'policy.patch',agent});}catch(error){fail(error);}
};
const dimensions=['max_agents','per_agent_steps','per_agent_pending_events','per_agent_artifact_bytes','max_actions_per_step','max_program_bytes','max_event_bytes','max_state_bytes','max_action_bytes','duration_seconds'];for(const dimension of dimensions){const option=document.createElement('option');option.value=dimension;option.textContent=dimension;el('limit-name').append(option);}
el<HTMLFormElement>('limit-policy').onsubmit=event=>{event.preventDefault();const value=Number(input('limit-value'));if(!Number.isSafeInteger(value)||value<1){fail(new APIError('unsafe_limit'));return;}void submit('update',{schema_version:1,type:'policy.patch',limits:{[input('limit-name')]:value}});};
el<HTMLFormElement>('artifact-form').onsubmit=async event=>{
 event.preventDefault();const epoch=view.epoch;
 try {const artifact=await api.get(runPath()+'/artifacts/'+identity(input('artifact-id')),controller.signal),download=await artifactDownload(artifact);if(epoch!==view.epoch)return;clearDownload();downloadURL=URL.createObjectURL(download.blob);const link=el<HTMLAnchorElement>('download');link.href=downloadURL;link.download=download.filename;link.hidden=false;text('artifact-preview',download.preview);}
 catch(error){if(epoch===view.epoch){clearDownload();fail(error);}}
};
controls();
