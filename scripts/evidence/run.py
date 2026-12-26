#!/usr/bin/env python3
"""Bounded public scripted development evidence. No sandbox or scale qualification."""
import argparse, hashlib, json, math, os, pathlib, re, time, sys, subprocess
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[2]/"sdk/python"))
from runtime_orchestrator import Client, Command, APIError, OutcomeUnknown
MAX_JSON=2*1024*1024

def load_json(path,cap=MAX_JSON):
 with open(path,'rb') as f:data=f.read(cap+1)
 if len(data)>cap:raise ValueError('input bound exceeded')
 return json.loads(data,parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite JSON')))

def write_json(path,value):
 data=json.dumps(value,allow_nan=False,sort_keys=True,indent=2).encode()
 if len(data)>MAX_JSON:raise ValueError('output bound exceeded')
 tmp=path.with_suffix('.tmp')
 fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
 with os.fdopen(fd,'wb') as f:f.write(data)
 os.replace(tmp,path)

def distribution(seconds):
 if any(type(x) not in (int,float) or not math.isfinite(x) or x<0 for x in seconds):raise ValueError('invalid sample')
 x=sorted(seconds);n=len(x)
 return {'count':n,'definition':'nearest rank ceil(p*n); client dispatch through response/error, seconds converted to milliseconds','p50_ms':x[math.ceil(.50*n)-1]*1000 if n else None,'p95_ms':x[math.ceil(.95*n)-1]*1000 if n else None,'p99_ms':x[math.ceil(.99*n)-1]*1000 if n else None}

def local_config(run_id,revision):
 return {'version':1,'scenario':'development-scripted-01','run_id':run_id,'source_revision':revision,'profile':'development-logical-program','artifact_profile':'db-development','logical_agents':2,'concurrency':1,'duration_seconds':30,'request_timeout_seconds':1,'max_operations':128,'status_probe_interval_seconds':.25,'cleanup_deadline_seconds':5,'dependencies':{}}

def validate_config(c):
 base=local_config('x','a'*40)
 if not isinstance(c,dict) or set(c)!=set(base) or c['version']!=1 or type(c['version']) is not int:raise ValueError('invalid config shape')
 if c['scenario']!='development-scripted-01' or c['profile']!='development-logical-program' or c['artifact_profile']!='db-development':raise ValueError('unsupported local profile')
 if not isinstance(c['run_id'],str) or not re.fullmatch('[a-zA-Z0-9_-]{1,64}',c['run_id']) or not re.fullmatch('[0-9a-f]{40}',c['source_revision']):raise ValueError('invalid provenance/identity')
 for k,lo,hi in [('logical_agents',2,20),('concurrency',1,2),('max_operations',16,1024)]:
  if type(c[k]) is not int or not lo<=c[k]<=hi:raise ValueError('invalid bounded integer')
 for k,lo,hi in [('duration_seconds',1,30),('request_timeout_seconds',.1,2),('status_probe_interval_seconds',.1,2),('cleanup_deadline_seconds',1,10)]:
  if type(c[k]) not in (float,int) or not math.isfinite(c[k]) or not lo<=c[k]<=hi:raise ValueError('invalid deadline')
 if not isinstance(c['dependencies'],dict) or len(c['dependencies'])>16 or any(not isinstance(k,str) or not isinstance(v,str) or len(k)>64 or len(v)>256 for k,v in c['dependencies'].items()):raise ValueError('invalid dependency pins')
 return c

def capacity_verdict(record):
 # Required numeric gates are checked independently; supplied provenance is never self-authenticating.
 minima={'logical_agents':10000,'actual_sandboxes':1000,'delivered_recipient_messages_per_second':1000,'duration_seconds':1800}
 maxima={'status_p95_ms':300,'durable_acceptance_p95_ms':500,'connected_pool_application_ms':2000}
 missing=[];breaches=[]
 if not isinstance(record,dict):return {'verdict':'inconclusive','reason':'missing capacity record'}
 for key,limit in {**minima,**maxima}.items():
  value=record.get(key)
  if type(value) not in (int,float) or not math.isfinite(value) or value<0:missing.append(key)
  elif (key in minima and value<limit) or (key in maxima and value>limit):breaches.append(key)
 for key in ('offered_accepted_rejected_errors','payload_sizes','latency_samples','reservations_utilization','continuous_window_inventory','overload_burst','independent_cleanup','authenticated_provenance'):
  if not record.get(key):missing.append(key)
 return {'verdict':'fail' if breaches else 'inconclusive','missing':missing,'breached':breaches,'reason':'supplied file consistency does not authenticate physical observations; external review required even if declared gates appear complete'}

def validate_witness(w,now=None):
 now=time.time() if now is None else now
 if not isinstance(w,dict) or set(w)!={'version','source','source_revision','campaign','observed_at','observations'} or w['version']!=1 or type(w['version']) is not int:raise ValueError('invalid witness envelope')
 if any(not isinstance(w[k],str) or not 1<=len(w[k])<=256 for k in ('source','source_revision','campaign')):raise ValueError('invalid witness provenance')
 if type(w['observed_at']) not in (int,float) or not math.isfinite(w['observed_at']) or not 0<=now-w['observed_at']<=60:raise ValueError('stale/future witness')
 if not isinstance(w['observations'],list) or len(w['observations'])>10000:raise ValueError('witness inventory bound')
 seen=set()
 for o in w['observations']:
  if not isinstance(o,dict) or set(o)!={'scope','uid','generation','state','kind','owner','version','digest'} or any(not isinstance(v,str) or len(v)>1024 for v in o.values()):raise ValueError('invalid exact observation')
  if not o['uid'] or not o['owner'] or not o['scope'] or not o['generation'] or o['kind'] not in ('runtime','object-version','retention','runner','temporal','backup'):raise ValueError('missing ownership identity')
  # Opaque provider versions/generations are identities, not numeric counters.
  # Content-bearing witnesses need an actual exact version plus SHA-256.
  required={'runtime':('state',),'object-version':('state','version','digest'),'retention':('state',),'runner':('state',),'temporal':('state',),'backup':('state','version','digest')}
  for field in ('scope','uid','generation','owner',*required[o['kind']]):
   if not o[field] or o[field].strip()!=o[field] or any(ord(ch)<32 or ord(ch)==127 for ch in o[field]):raise ValueError('missing/invalid kind-required identity')
  if o['digest'] and not re.fullmatch('[0-9a-f]{64}',o['digest']):raise ValueError('invalid content SHA-256')
  key=(o['scope'],o['uid'],o['generation'],o['version'])
  if key in seen:raise ValueError('duplicate observation')
  seen.add(key)
 return {'consistency':'valid','authenticity':'unverified','qualification':'inconclusive','observations':len(seen)}

def execute(client,c,output):
 validate_config(c);output.mkdir(parents=True,exist_ok=True)
 if any(output.iterdir()):raise ValueError('fresh output directory required')
 start=time.monotonic();deadline=start+c['duration_seconds'];cleanup_deadline=None
 samples=[];counts={k:0 for k in ('accepted','rejected','errors','unknown')};run=c['run_id'];revision=1
 owned={'version':1,'run_id':run,'source_revision':c['source_revision'],'agents':[], 'operations':[], 'event_ids':[], 'resources':[], 'creation_disposition':'not_attempted','reconciliation':'not_requested','scope':{'service':client.base_url,'tenant':None},'identity_status':'planned; not an ownership assertion','creation_request_sha256':hashlib.sha256(json.dumps({'id':run,'budget':{'tokens':0,'micros':0}},ensure_ascii=False,allow_nan=False,separators=(',',':')).encode()).hexdigest(), 'cleanup_scopes':{'logical_fence':'pending','application_sql_s3':'retained/unknown','provider':'unknown','runner':'unknown','temporal_histories':'unknown','backups':'unknown'}}
 # Entire finite identity plan exists before mutations, including possibly ambiguous creates.
 owned['agents']=['a'+str(i) for i in range(c['logical_agents'])];owned['operations']=['register-'+a for a in owned['agents']]+['safe-cancel'];owned['event_ids']=['start-a0']
 write_json(output/'ownership.json',owned)
 def call(kind,fn,cleanup=False,check=None):
  bound=cleanup_deadline if cleanup else deadline
  if time.monotonic()+c["request_timeout_seconds"]>bound or len(samples)>=c['max_operations']-(0 if cleanup else 4):raise TimeoutError('operation/deadline bound')
  before=time.monotonic();outcome='errors';status=None;code='';value=None
  try:
   value=fn()
   if check is not None and not check(value):raise OutcomeUnknown()
   outcome='accepted';return value
  except OutcomeUnknown as e:outcome='unknown';status=e.status;code='outcome_unknown';raise
  except APIError as e:status=e.status;code=e.code;outcome='rejected' if 400<=e.status<500 else 'errors';raise
  finally:
   elapsed=time.monotonic()-before;counts[outcome]+=1;samples.append({'kind':kind,'offset_seconds':before-start,'latency_seconds':elapsed,'outcome':outcome,'status':status,'code':code})
 creation_in_progress=False
 complete=False;interrupted=False;reason='bounded development progression not witnessed';witnesses=[];artifact=None;activated=0;load_end=start;fenced=False
 try:
  principal=call('principal',client.me)
  tenant=principal.get('organization_id')
  if not isinstance(tenant,str) or not 1<=len(tenant)<=128:raise ValueError('invalid tenant witness')
  owned['scope']['tenant']=tenant;owned['creation_disposition']='uncertain';creation_in_progress=True
  write_json(output/'ownership.json',owned)
  created=call('create',lambda:client.create(run,{'tokens':0,'micros':0}),check=lambda r:isinstance(r,dict) and type(r.get('revision')) is int and r['revision']>0);revision=created['revision'];creation_in_progress=False;owned['creation_disposition']='created';owned['identity_status']='created in witnessed service/tenant scope';write_json(output/'ownership.json',owned)
  for i,agent in enumerate(owned['agents']):
   actions=[{'kind':'message','recipient':owned['agents'][i+1],'from_event':True}] if i+1<len(owned['agents']) else [{'kind':'artifact','from_event':True,'media_type':'application/json'}]
   actions.append({'kind':'finish'})
   call('register',lambda agent=agent,actions=actions:client.register_agent(run,{'version':1,'operation_id':'register-'+agent,'idempotency_key':'register-'+agent,'expected_revision':revision,'agent_id':agent,'program':{'version':'scripted/v1','copy_event':True,'actions':actions},'initial_state':{}}),check=lambda r,agent=agent:isinstance(r,dict) and r.get('id')=='register-'+agent and r.get('agent_id')==agent and isinstance(r.get('program_digest'),str) and bool(re.fullmatch('[0-9a-f]{64}',r['program_digest'])))
   call('status',lambda:client.inspect(run))
  call('event',lambda:client.submit_event(run,'a0',{'version':1,'event_id':'start-a0','expected_revision':revision,'kind':'start','data':{'answer':42}}),check=lambda r:isinstance(r,dict) and r.get('namespace')=='events' and r.get('id')=='start-a0' and r.get('agent_id')=='a0' and r.get('state')=='accepted')
  while time.monotonic()<deadline:
   states=[call('agent-status',lambda agent=agent:client.agent(run,agent)) for agent in owned['agents']]
   activated=sum(s.get('cursor',0)>0 for s in states)
   call('status',lambda:client.inspect(run))
   if any(s.get('status')=='blocked' for s in states):raise RuntimeError('blocked')
   page=call('actions',lambda:client.actions(run,owned['agents'][-1],limit=20))
   published=[x for x in page['actions'] if x['kind']=='artifact' and x['status']=='delivered']
   if published and activated==c['logical_agents']:
    decision_ids=[]
    for agent in owned['agents']:
     decisions=call('decisions',lambda agent=agent:client.decisions(run,agent,limit=1))
     if len(decisions['decisions'])!=1:raise RuntimeError('ambiguous decision witness')
     if decisions.get('next_cursor'):
      after=call('decisions-tail',lambda agent=agent:client.decisions(run,agent,limit=1,cursor=decisions['next_cursor']))
      if after['decisions'] or after.get('next_cursor'):raise RuntimeError('unexpected additional decisions')
     did=decisions['decisions'][0]['decision_id'];decision=call('decision',lambda agent=agent,did=did:client.decision(run,agent,did))
     if decision['input']['event']['data']!={'answer':42}:raise RuntimeError('recipient input mismatch')
     decision_ids.append(did)
    witnesses.append({'kind':'public-decision-inputs','observation':{'decision_ids':decision_ids,'synthetic_payload_sha256':hashlib.sha256(b'{"answer":42}').hexdigest()}})
    aid=published[0]['artifact']['artifact_id'];body=call('artifact-verify',lambda:client.artifact_bytes(run,aid))
    if body!=b'{"answer":42}':raise RuntimeError('artifact mismatch')
    artifact={'id':aid,'sha256':hashlib.sha256(body).hexdigest(),'bytes':len(body)};complete=True;reason='public scripted progression and artifact hash witnessed; runtime/capacity unsupported';break
   time.sleep(min(c['status_probe_interval_seconds'],max(0,deadline-time.monotonic())))
 except KeyboardInterrupt:interrupted=True;reason='interrupted; in-flight/server work may remain'
 except APIError as error:
  if creation_in_progress and not isinstance(error,OutcomeUnknown) and 400<=error.status<500:owned['creation_disposition']='unowned'
  reason='partial/uncertain development run; inspect exact owned identities'
 except (TimeoutError,RuntimeError,KeyError,ValueError):reason='partial/uncertain development run; inspect exact owned identities'
 finally:
  load_end=time.monotonic();cleanup_deadline=load_end+c['cleanup_deadline_seconds']
  if owned['creation_disposition']=='created':
   try:
    if client.base_url!=owned['scope']['service']:raise ValueError('service scope changed')
    current=call('cleanup-principal',client.me,True)
    if current.get('organization_id')!=owned['scope']['tenant']:raise ValueError('tenant scope changed')
    policy=call('cleanup-policy',lambda:client.policy(run),True)
    command=Command('safe-cancel','safe-cancel',policy['revision'],'cancel')
    receipt=call('fence-acceptance',lambda:client.command(run,command),True,check=lambda r:isinstance(r,dict) and r.get('operation_id')==command.operation_id and r.get('revision')==policy['revision']+1 and r.get('state') in ('accepted','applied','completed'))
    witnesses.append({'kind':'public-control-receipt','observation':{'operation_id':command.operation_id,'state':receipt.get('state'),'acceptance_only':True}})
    observed=call('fence-observation',lambda:client.inspect(run),True);fenced=observed.get('fenced') is True
   except (APIError,TimeoutError,KeyboardInterrupt,KeyError,ValueError):pass
  elif owned['creation_disposition']=='uncertain' and owned['scope']['tenant']:
   # An ambiguous response is not permission to cancel preexisting work.
   # Only read-only reconciliation under the previously persisted service/tenant.
   try:
    if client.base_url!=owned['scope']['service']:raise ValueError('service scope changed')
    current=call('reconcile-principal',client.me,True)
    if current.get('organization_id')!=owned['scope']['tenant']:raise ValueError('tenant scope changed')
    call('reconcile-existing',lambda:client.inspect(run),True)
    owned['reconciliation']='exists_not_ownership_proof'
   except (APIError,TimeoutError,KeyboardInterrupt,KeyError,ValueError):owned['reconciliation']='unresolved'
  owned['cleanup_scopes']['logical_fence']='observed' if fenced else ('not_authorized_unowned' if owned['creation_disposition']=='unowned' else 'unknown');write_json(output/'ownership.json',owned)
 if artifact:witnesses.append({'kind':'public-http-artifact','observation':artifact})
 per_kind={}
 for sample in samples:
  summary=per_kind.setdefault(sample['kind'],{'offered':0,**{k:0 for k in counts}});summary['offered']+=1;summary[sample['outcome']]+=1
 status_latency=distribution([x['latency_seconds'] for x in samples if x['kind']=='status' and x['outcome']=='accepted'])
 acceptance_latency=distribution([x['latency_seconds'] for x in samples if x['kind'] in ('create','register','event','fence-acceptance') and x['outcome']=='accepted'])
 success_samples=[x['latency_seconds'] for x in samples if x['outcome']=='accepted'];other_samples=[x['latency_seconds'] for x in samples if x['outcome']!='accepted']
 result={'scenario':c['scenario'],'scenario_version':1,'source_revision':c['source_revision'],'profile':c['profile'],'dependencies':c['dependencies'],'preconditions':['explicit existing API and token; declared dependency versions are not independently attested'],'action':'bounded scripted registration/event progression through public SDK','witnesses':witnesses,'invariant':'stable identities; bounded calls; no sandbox/scale inference','deadline_seconds':c['duration_seconds'],'duration_seconds':load_end-start,'verdict':'pass' if complete and not interrupted else 'inconclusive','reason':reason,'cleanup':{'status':'pending','creation_disposition':owned['creation_disposition'],'resources':[] if owned['creation_disposition'] in ('unowned','not_attempted') else [{'run_id':run,'scope':owned['scope'],'ownership':owned['creation_disposition'],'disposition':'retained application/Temporal evidence; logical fence '+('observed' if fenced else 'unknown')} ]},'metrics':{'counts':counts,'per_kind':per_kind,'status_latency':status_latency,'validated_acceptance_latency':acceptance_latency,'control_application_latency_seconds':None,'total_duration_seconds':time.monotonic()-start,'offered_requests':len(samples),'wire_attempts':len(samples),'samples':samples,'success_latency':distribution(success_samples),'other_latency':distribution(other_samples),'logical_registered_requested':c['logical_agents'],'logical_registered_accepted':per_kind.get('register',{}).get('accepted',0),'activation_definition':'ever observed cursor>=1; not simultaneous active resources','logical_activation_witnessed':activated,'actual_runtime_sandboxes':None,'delivered_recipient_messages_witnessed':c['logical_agents']-1 if complete else None,'payload_bytes':13,'concurrency_observed_max':1,'interrupted':interrupted,'capacity':{'verdict':'unsupported','reason':'development scripted driver; no independent provider inventory or sustained campaign'},'termination':{'observed':False,'latency_seconds':None}},'configuration':c,'configuration_sha256':hashlib.sha256(json.dumps(c,sort_keys=True,separators=(',',':')).encode()).hexdigest()}
 write_json(output/'evidence.json',result);return result

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--output',type=pathlib.Path,required=True);a=p.parse_args()
 try:
  c=validate_config(load_json(a.config))
  if os.environ.get('ORCHESTRATOR_TOKEN') and os.environ['ORCHESTRATOR_TOKEN'] in json.dumps(c):raise ValueError('credential in configuration')
  root=pathlib.Path(__file__).resolve().parents[2]
  revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,timeout=5).decode().strip()
  dirty=subprocess.run(['git','diff','--quiet','HEAD','--','cmd','internal','sdk','scripts','console'],cwd=root,timeout=5).returncode
  if c['source_revision']!=revision or dirty:raise ValueError('exact committed source required')
  client=Client(os.environ['ORCHESTRATOR_API_URL'],token=os.environ['ORCHESTRATOR_TOKEN'],timeout=c['request_timeout_seconds'])
  try:result=execute(client,c,a.output)
  finally:client.logout()
  print(json.dumps({'verdict':result['verdict'],'capacity':result['metrics']['capacity']['verdict'],'cleanup':result['cleanup']['status']}))
 except (OSError,ValueError,KeyError):p.exit(1,'invalid explicit evidence configuration/environment\n')
if __name__=='__main__':main()
