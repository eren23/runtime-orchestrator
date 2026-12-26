"""Accepted nonsecret native CLI options, generated from emitted arguments.

Go compares its actual parsed config with this complete object before clients.
Changes to Go defaults are caught by the generated-options startup test.
"""
import pathlib,re
BUDGET={'product_connections':24,'api_max_replicas':2,'control_max_replicas':2,'execution_max_replicas':2,'maintenance_max_replicas':2,'legacy_max_replicas':0,'combined_max_replicas':0,'temporal_connections':16,'visibility_connections':4,'admin_connections':2}
BUDGET_FLAGS={name.replace('_','-'):name for name in BUDGET}
for field,flag in {'product_connections':'product-db-budget','temporal_connections':'temporal-db-budget','visibility_connections':'visibility-db-budget','admin_connections':'admin-db-budget'}.items():
 del BUDGET_FLAGS[field.replace('_','-')];BUDGET_FLAGS[flag]=field
STRINGS={'temporal-address':'temporal_address','namespace':'temporal_namespace','cell-id':'cell','oidc-issuer':'oidc_issuer','oidc-audience':'oidc_audience','listen':'listen','api':'api'}
FILES={'deployment-config':'deployment','temporal-config':'temporal','recovery-config':'recovery','runtime-config':'runtime','artifact-config':'artifacts','tls-cert':'tls_cert','tls-key':'tls_key','subject-map':'subjects'}

def from_argv(argv):
 if not argv or argv[0] not in ('serve','workflow-worker','control-worker','execution-worker','maintenance-worker','migrate','recovery-install'):raise ValueError('unsupported protected native role')
 result={'version':1,'role':argv[0],'temporal_address':'127.0.0.1:7233','temporal_namespace':'default','cell':'local','routing_generation':1,'oidc_issuer':'','oidc_audience':'','development_auth':False,'listen':'127.0.0.1:8080','api':'http://127.0.0.1:8080','timeout_ns':10000000000,'max_logical_agents':1000,'capacity_budget':dict(BUDGET),'files':{name:'' for name in (*FILES.values(),'database')}}
 i=1;seen=set()
 while i<len(argv):
  flag=argv[i]
  if not flag.startswith('--') or flag in seen:raise ValueError('ambiguous native options')
  seen.add(flag);flag=flag[2:];i+=1
  if flag=='development-auth':result['development_auth']=True;continue
  if i>=len(argv):raise ValueError('missing native option value')
  value=argv[i];i+=1
  if flag in STRINGS:result[STRINGS[flag]]=value
  elif flag in FILES:result['files'][FILES[flag]]=value
  elif flag in BUDGET_FLAGS:result['capacity_budget'][BUDGET_FLAGS[flag]]=int(value)
  elif flag in ('max-logical-agents','routing-generation'):result[flag.replace('-','_')]=int(value)
  elif flag=='timeout':
   if not re.fullmatch('[1-9][0-9]*s',value):raise ValueError('canonical timeout format')
   result['timeout_ns']=int(value[:-1])*1000000000
  else:raise ValueError('unbound native option: '+flag)
 if not result['files']['deployment']:raise ValueError('protected native deployment required')
 if result['role']!='workflow-worker':result['files']['database']=str(pathlib.PurePosixPath(result['files']['deployment']).parent/'database-url')
 return result
