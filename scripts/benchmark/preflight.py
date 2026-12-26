#!/usr/bin/env python3
"""Offline bounded campaign preflight; never applies, uploads, builds or spends."""
import argparse, hashlib, json, pathlib, re, shlex, sys, time, math
ROOT=pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from scripts import source_manifest
from scripts.evidence.run import load_json,write_json

def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def template():
 return {'version':1,'phase':'workload','provider':'digitalocean','region':'ams3','shape':'s-4vcpu-8gb','image_id':'247516813','max_hosts':1,'max_workloads':4,'hours':6,'hourly_usd':.07143,'price_observed_at':'2026-10-26','budget_usd':100,'logical_agents':2,'server_max_agents':1000,'artifact_profile':'db-development','source_sha256':'','authorization':{},'images':{},'acquisitions':[],'runtime_render_config':{},'external_preconditions_verified':False}

def committed_inputs(manifest):
 """Derive the exact review inventory from the selected committed blobs only."""
 if not isinstance(manifest,dict) or not re.fullmatch('[0-9a-f]{40}',manifest.get('commit','')):raise ValueError('exact committed revision required')
 if source_manifest.manifest(ROOT,manifest['commit'],version=manifest.get('version',1))!=manifest:raise ValueError('committed source manifest mismatch')
 files={f['path']:f for f in manifest['files']}
 def read(path):
  f=files[path];data=source_manifest.git(ROOT,'cat-file','blob',f['blob'])
  if len(data)!=f['bytes'] or hashlib.sha256(data).hexdigest()!=f['sha256']:raise ValueError('committed build input mismatch')
  return data
 dockerfile=read('deploy/source.Dockerfile').decode();pins=json.loads(read('deploy/pins.json'));approval=json.loads(read('deploy/approval-inputs.json'))
 if re.search(r'^\s*#\s*syntax\s*=',dockerfile,re.M|re.I):raise ValueError('unlisted external Dockerfile frontend')
 bases={}
 for line in dockerfile.splitlines():
  if not re.match(r'^FROM\s',line,re.I):continue
  match=re.fullmatch(r'FROM ([A-Za-z0-9./:_-]+@sha256:[0-9a-f]{64}) AS ([a-zA-Z0-9_-]+)',line,re.I)
  if not match or match[2] in bases:raise ValueError('unsupported/unresolved committed FROM input')
  bases[match[2]]=match[1]
 if not bases:raise ValueError('missing committed base images')
 commands=approval['build_commands']
 if not isinstance(commands,list) or len(commands)!=len(manifest['targets']):raise ValueError('unbound committed build commands')
 for argv,target in zip(commands,manifest['targets']):
  if not isinstance(argv,list) or not 1<=len(argv)<=64 or any(not isinstance(v,str) or not 1<=len(v)<=4096 for v in argv):raise ValueError('build command bound exceeded')
  for flag,value in [('--local','context=/approved/source'),('--local','dockerfile=/approved/source/deploy'),('--opt','filename=source.Dockerfile'),('--opt','platform='+manifest['architecture']),('--opt','target='+target),('--frontend','dockerfile.v0')]:
   if not any(argv[i:i+2]==[flag,value] for i in range(len(argv)-1)):raise ValueError('command does not bind selected recipe/platform/target')
  if target not in bases:raise ValueError('command target absent from committed Dockerfile')
 def acquisition(name,p,field,algorithm,bytes_field='bytes'):
  record={'name':name,'algorithm':algorithm,'digest':p[field]}
  if bytes_field in p:record['bytes']=p[bytes_field]
  return record
 build=[acquisition('buildkit',pins['buildkit'],'sha256','sha256')]
 workload=[acquisition('agent_sandbox',pins['agent_sandbox'],'manifest_sha256','sha256'),acquisition('k3s',pins['k3s'],'binary_sha256','sha256'),acquisition('k3s-airgap',pins['k3s'],'airgap_sha256','sha256','airgap_bytes'),acquisition('gvisor',pins['gvisor'],'sha512','sha512'),acquisition('zstd',pins['zstd'],'sha256','sha256')]
 public={'controller':pins['agent_sandbox']['controller_image'],'postgres':pins['services']['postgres'],'temporal':pins['services']['temporal_server'],'temporal-admin':pins['services']['temporal_admin']}
 public.update({'system:'+name:name+'@'+pin for name,pin in pins['k3s_system_amd64'].items()})
 private={path:hashlib.sha256(read(path)).hexdigest() for path in ('deploy/source.Dockerfile','deploy/approval-inputs.json','deploy/pins.json','deploy/buildkitd.toml','go.mod','go.sum','console/package.json','console/package-lock.json','deploy/smoke_program.py')}
 return {'source_revision':manifest['commit'],'base_images':bases,'workload_public_images':public,'acquisitions':{'build-only':build,'workload':workload},'private_input_sha256':private,'approval_inputs':approval}

def prepare(c,manifest):
 if not isinstance(c,dict) or set(c)!=set(template()) or c['version']!=1 or type(c['version']) is not int:raise ValueError('invalid campaign fields')
 blockers=[];inventory=None;inputs={'build_inputs':[],'build_bounds':{},'independent_cleanup_inventory':[],'build_commands':[]}
 try:inventory=committed_inputs(manifest);inputs=inventory['approval_inputs']
 except (ValueError,KeyError,TypeError,OSError):blockers.append('exact committed build input inventory unavailable/mismatched')
 if (c['provider'],c['region'],c['shape'],c['image_id'])!=('digitalocean','ams3','s-4vcpu-8gb','247516813'):blockers.append('outside quoted tiny DO envelope; new packet required')
 for k,lo,hi in [('max_hosts',1,1),('max_workloads',1,4),('logical_agents',1,1000000),('server_max_agents',1,10000)]:
  if type(c[k]) is not int or not lo<=c[k]<=hi:raise ValueError('invalid resource bound')
 for k,lo,hi in [('hours',.1,6),('hourly_usd',0,1),('budget_usd',0,100)]:
  if type(c[k]) not in (int,float) or not lo<=c[k]<=hi:raise ValueError('invalid cost/time bound')
 if c['phase'] not in ('build-only','workload'):raise ValueError('invalid phase')
 if c['logical_agents']>c['server_max_agents']:blockers.append('software/configuration logical admission ceiling blocker; not measured capacity')
 if c['artifact_profile']!='db-development':raise ValueError('invalid storage profile')
 if c['source_sha256']!=digest(manifest):blockers.append('exact source manifest checksum unresolved')
 a=c['authorization'];expected={'reference','source_revision','source_sha256','destination','resource_scope','expires_at','private_upload','resource_spend'}
 if not isinstance(a,dict) or set(a)!=expected or not all(isinstance(a.get(k),str) and 1<=len(a[k])<=256 for k in ('reference','source_revision','source_sha256','destination','resource_scope')) or a.get('private_upload') is not True or a.get('resource_spend') is not True or type(a.get('expires_at')) not in (int,float) or not math.isfinite(a.get('expires_at',0)) or not time.time()<a.get('expires_at',0) or a.get('source_revision')!=manifest['commit'] or a.get('source_sha256')!=digest(manifest):blockers.append('separate exact private-upload and resource authorization metadata missing/mismatched/expired')
 pin=re.compile(r'^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$')
 if not isinstance(c['images'],dict) or len(c['images'])>32:raise ValueError('image map bound')
 if inventory:
  expected_images=inventory['base_images'] if c['phase']=='build-only' else inventory['workload_public_images']
  expected_keys=set(expected_images) | (set() if c['phase']=='build-only' else {'control','runner'})
  if set(c['images'])!=expected_keys or any(not isinstance(v,str) or len(v)>256 or not pin.fullmatch(v) for v in c['images'].values()) or any(c['images'].get(name)!=value for name,value in expected_images.items()):blockers.append('phase image identities/digests mismatch committed inputs')
 else:blockers.append('phase image digests unresolved without committed input inventory')
 if not isinstance(c['acquisitions'],list) or not 1<=len(c['acquisitions'])<=64:blockers.append('acquisition checksums/inventory unresolved')
 elif inventory:
  expected={x['name']:x for x in inventory['acquisitions'][c['phase']]};seen=set()
  for x in c['acquisitions']:
   if not isinstance(x,dict) or set(x)!={'name','algorithm','digest','bytes','verified_local'} or not isinstance(x['name'],str) or x['name'] in seen or x['name'] not in expected or type(x['bytes']) is not int or not 1<=x['bytes']<=4*1024**3 or x['verified_local'] is not True or any(x.get(key)!=value for key,value in expected.get(x.get('name'),{}).items()):blockers.append('acquisition identity/checksum/size mismatch committed pins');break
   seen.add(x['name'])
  if seen!=set(expected):blockers.append('required committed acquisition inventory missing')
 if c['external_preconditions_verified'] is not True:blockers.append('host/network/identity/resource/cgroup inputs remain externally unverified')
 commands=[];render=None
 if c['phase']=='workload':
  try:
   from scripts.render_runtime import render as renderer
   render=renderer(c['runtime_render_config'],authorized_smoke=True)
   if c['runtime_render_config']['mode']!='disposable-smoke' or c['runtime_render_config']['max_workloads']!=c['max_workloads'] or c['runtime_render_config']['api_image']!=c['images'].get('control') or c['runtime_render_config']['runner_image']!=c['images'].get('runner'):raise ValueError('render mismatch')
   authoritative={item['metadata']['name']:item['spec']['template']['spec']['containers'][0]['args'] for item in render['items'] if item['kind']=='Deployment' and item['metadata']['name'] in ('api','execution')}
   effective=[]
   for role in ('api','execution'):
    args=authoritative[role]
    if args.count('--max-logical-agents')!=1:raise ValueError('missing rendered ceiling')
    effective.append(int(args[args.index('--max-logical-agents')+1]))
   if effective!=[c['server_max_agents']]*2 or c['logical_agents']>min(effective):blockers.append('rendered authoritative admission ceiling mismatch/insufficient')
  except (ValueError,KeyError,TypeError):blockers.append('existing runtime renderer inputs/ceiling unresolved/inconsistent')
 if not blockers:
  # The commit time of the source is the fixed time of creation of each image.
  commands=[shlex.join(v.replace('<source-commit-time>',source_manifest.commit_time(ROOT,manifest['commit'])) for v in argv) for argv in inputs['build_commands']] if c['phase']=='build-only' else ['kubectl apply --dry-run=server -f runtime-plan.json']
 return {'version':1,'plan_only':True,'apply_supported':False,'authorization_authenticity':'unverified','source_commit':manifest['commit'],'exact_input_inventory':{k:v for k,v in inventory.items() if k!='approval_inputs'} if inventory else None,'source_manifest_sha256':digest(manifest),'blockers':blockers,'commands':commands,'quote':{'source':'caller-declared dated quote; reverify before external authorization','compute_usd':c['hours']*c['hourly_usd']*c['max_hosts'],'planning_budget_usd':c['budget_usd'],'price_observed_at':c['price_observed_at'],'exclusions':['tax','transfer overage','model inference','registry','Spaces/objectstore','managed databases','backups','retained resources'],'deadline_is_invoice_ceiling':False},'build_inputs':inputs['build_inputs'],'build_bounds':inputs['build_bounds'],'expected_build_outputs':['control OCI digest','runner OCI digest'],'independent_cleanup_inventory':inputs['independent_cleanup_inventory'],'artifact_profile':c['artifact_profile'],'runtime_plan':render,'qualification':{'verdict':'unsupported','reason':'offline validation is not provider/HA/storage/capacity evidence'}}

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--output',type=pathlib.Path,required=True);p.add_argument('--revision',default='HEAD');p.add_argument('--archive',action='store_true');a=p.parse_args()
 try:
  m=source_manifest.manifest(ROOT,a.revision);c=load_json(a.config);result=prepare(c,m)
  a.output.mkdir(parents=True,exist_ok=False);write_json(a.output/'source-manifest.json',m)
  if a.archive:result['local_archive_sha256']=source_manifest.export(ROOT,m,a.output/'source.tar')
  if result['runtime_plan'] is not None:write_json(a.output/'runtime-plan.json',result['runtime_plan'])
  result['command_working_directory']=str(a.output.resolve())
  write_json(a.output/'plan.json',result);print(json.dumps({'plan_only':True,'blockers':result['blockers'],'commands_emitted':len(result['commands'])}))
 except (ValueError,OSError,KeyError,TypeError):p.exit(1,'campaign preflight refused invalid/unbounded inputs\n')
if __name__=='__main__':main()
