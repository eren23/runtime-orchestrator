#!/usr/bin/env python3
"""Offline reference renderer. Does not contact Kubernetes or establish admission/isolation."""
import argparse, ipaddress, json, os, re
PIN=re.compile(r'^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$')
def render(c, authorized_smoke=False):
 required={'mode','namespace','workload_namespace','api_image','runner_image','oidc_issuer','oidc_audience','temporal_address','temporal_namespace','cell','gateway_url','runtime_class','architecture','recovery','admission','max_workloads','operator_secret_names','retention_configured'}
 if not required<=c.keys():raise ValueError('missing explicit deployment inputs')
 if c['mode']!='disposable-smoke' or c['runtime_class']!='gvisor' or c['architecture']!='amd64' or c['recovery']!='none':raise ValueError('unsupported capability')
 if c['admission']!='disabled' and not (authorized_smoke and c['admission']=='disposable-smoke'):raise ValueError('reference candidate remains admission-disabled; disposable smoke requires explicit operator opt-in after authorization')
 if not PIN.fullmatch(c['api_image']) or not PIN.fullmatch(c['runner_image']):raise ValueError('final private image digests required')
 if not c['oidc_issuer'].startswith('https://') or (c.get('gateways')!=[] and not c['gateway_url'].startswith('https://')) or not c['oidc_audience'] or not c['retention_configured'] or c.get('development_auth'):raise ValueError('secure auth/gateway/retention required')
 if c.get('object_store_configured'):raise ValueError('object storage is not supported')
 if type(c['max_workloads']) is not int or not 1<=c['max_workloads']<=4:raise ValueError('tiny smoke bound exceeded')
 ceiling=c.get('max_logical_agents',1000)
 if type(ceiling) is not int or not 1<=ceiling<=10000:raise ValueError('invalid finite logical-agent ceiling')
 if type(c.get('ready_notify',False)) is not bool:raise ValueError('ready_notify must be true or false')
 budget={'product_connections':24,'api_max_replicas':2,'control_max_replicas':2,'execution_max_replicas':2,'maintenance_max_replicas':2,'legacy_max_replicas':0,'combined_max_replicas':0,'temporal_connections':16,'visibility_connections':4,'admin_connections':2}
 supplied=c.get('capacity_budget',{})
 if not isinstance(supplied,dict) or set(supplied)-set(budget):raise ValueError('unknown capacity budget')
 budget.update(supplied)
 if any(type(v) is not int or v<0 for v in budget.values()) or any(v>24 for k,v in budget.items() if k.endswith('_max_replicas')):raise ValueError('invalid capacity budget')
 total=4*budget['api_max_replicas']+2*budget['control_max_replicas']+4*budget['execution_max_replicas']+budget['maintenance_max_replicas']+4*budget['legacy_max_replicas']+7*budget['combined_max_replicas']
 if not 1<=budget['product_connections']<=24 or total>budget['product_connections'] or any(budget[x]<1 for x in ('api_max_replicas','control_max_replicas','execution_max_replicas','maintenance_max_replicas','temporal_connections','visibility_connections','admin_connections')):raise ValueError('maximum replicas exceed separately reserved SQL budgets')
 if budget['legacy_max_replicas'] or budget['combined_max_replicas']:raise ValueError('split deployment embeds legacy pollers; additional legacy/combined deployment unsupported')
 for role in ('api','control','execution','maintenance'):
  if role not in c['operator_secret_names']:raise ValueError('each SQL role requires an explicit operator secret')
 ns,work=c['namespace'],c['workload_namespace']
 for name in (ns,work,*c['operator_secret_names'].values()):
  if not re.fullmatch('[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?',name):raise ValueError('invalid namespace/secret identity')
 if ns==work:raise ValueError('control and execution namespaces must differ')
 def obj(kind,name,spec=None,namespace=ns,api='v1',**extra):
  o={'apiVersion':api,'kind':kind,'metadata':{'name':name}}
  if namespace:o['metadata']['namespace']=namespace
  if spec is not None:o['spec']=spec
  o.update(extra);return o
 items=[obj('Namespace',ns,namespace=None),obj('Namespace',work,namespace=None),obj('RuntimeClass','gvisor',namespace=None,api='node.k8s.io/v1',handler='runsc')]
 for item in items[:2]:item['metadata']['labels']={'pod-security.kubernetes.io/enforce':'baseline','pod-security.kubernetes.io/enforce-version':'v1.37'}
 items[1]['metadata']['labels']['runtime.local/execution']='true'
 policy_name=work+'-runtime-boundary'
 expression="has(object.spec.runtimeClassName) && object.spec.runtimeClassName == 'gvisor' && has(object.spec.automountServiceAccountToken) && object.spec.automountServiceAccountToken == false && (!has(object.spec.securityContext) || !has(object.spec.securityContext.fsGroup)) && object.spec.containers.all(c, c.image.matches('^.+@sha256:[0-9a-f]{64}$') && has(c.securityContext) && c.securityContext.allowPrivilegeEscalation == false && c.securityContext.readOnlyRootFilesystem == true)"
 items.append(obj('ValidatingAdmissionPolicy',policy_name,{'failurePolicy':'Fail','matchConstraints':{'namespaceSelector':{'matchLabels':{'runtime.local/execution':'true'}},'resourceRules':[{'apiGroups':[''],'apiVersions':['v1'],'operations':['CREATE','UPDATE'],'resources':['pods']}]},'validations':[{'expression':expression,'message':'execution Pods require digest images, gVisor, protected control mounts and no service-account token'}]},namespace=None,api='admissionregistration.k8s.io/v1'))
 items.append(obj('ValidatingAdmissionPolicyBinding',policy_name,{'policyName':policy_name,'validationActions':['Deny']},namespace=None,api='admissionregistration.k8s.io/v1'))
 secure={'runAsUser':65532,'runAsGroup':65532,'runAsNonRoot':True,'allowPrivilegeEscalation':False,'readOnlyRootFilesystem':True,'capabilities':{'drop':['ALL']},'seccompProfile':{'type':'RuntimeDefault'}}
 for role,command in [('api','serve'),('workflow','workflow-worker'),('control','control-worker'),('execution','execution-worker'),('maintenance','maintenance-worker')]:
  items.append(obj('ServiceAccount',role))
  args=[command,'--cell-id',c['cell'],'--temporal-address',c['temporal_address'],'--namespace',c['temporal_namespace']]
  flags={'product_connections':'product-db-budget','temporal_connections':'temporal-db-budget','visibility_connections':'visibility-db-budget','admin_connections':'admin-db-budget'}
  for key,value in budget.items():args+=['--'+flags.get(key,key.replace('_','-')),str(value)]
  mounts=[];volumes=[];init=[];env=[]
  if role!='workflow' or c.get('protected_bootstrap'):
   secret=c['operator_secret_names'][role]
   volumes=[{'name':'bootstrap','secret':{'secretName':secret,'defaultMode':384}},{'name':'operator','emptyDir':{'sizeLimit':'4Mi'}}]
   mounts=[{'name':'operator','mountPath':'/operator','readOnly':True}]
   init=[{'name':'prepare-config','image':c['api_image'],'args':['prepare-config'],'securityContext':dict(secure,runAsUser=0,runAsGroup=0,runAsNonRoot=False,capabilities={'drop':['ALL'],'add':['CHOWN']}),'resources':{'requests':{'cpu':'25m','memory':'32Mi'},'limits':{'cpu':'100m','memory':'64Mi'}},'volumeMounts':[{'name':'bootstrap','mountPath':'/bootstrap','readOnly':True},{'name':'operator','mountPath':'/operator'}]}]
   if role!='workflow':args+=['--max-logical-agents',str(ceiling)]
   if role not in ('control','workflow'):args+=['--runtime-config','/operator/runtime.json']
   env=[] if role=='workflow' else [{'name':'ORCHESTRATOR_DATABASE_URL','valueFrom':{'secretKeyRef':{'name':secret,'key':'database-url'}}}]
  if c.get('protected_bootstrap'):
   args+=['--recovery-config','/operator/recovery.json','--deployment-config','/operator/deployment.json']
   if role!='api':args+=['--temporal-config','/operator/temporal.json']
  container={'name':role,'image':c['api_image'],'imagePullPolicy':'IfNotPresent','args':args,'env':env,'securityContext':secure,'volumeMounts':mounts,'resources':{'requests':{'cpu':'100m','memory':'128Mi'},'limits':{'cpu':'2000m' if role=='execution' else '500m','memory':'512Mi'}}}
  if role=='api':
   args+=['--listen',':8443','--tls-cert','/operator/tls.crt','--tls-key','/operator/tls.key','--oidc-issuer',c['oidc_issuer'],'--oidc-audience',c['oidc_audience'],'--subject-map','/operator/subjects.json']
   container.update(ports=[{'containerPort':8443}],readinessProbe={'httpGet':{'path':'/readyz','port':8443,'scheme':'HTTPS'},'periodSeconds':5},livenessProbe={'httpGet':{'path':'/healthz','port':8443,'scheme':'HTTPS'},'periodSeconds':10})
  pod={'serviceAccountName':role,'automountServiceAccountToken':role in ('execution','maintenance'),'containers':[container],'initContainers':init,'volumes':volumes,'nodeSelector':{'kubernetes.io/arch':'amd64'}}
  items.append(obj('Deployment',role,{'replicas':1,'strategy':{'type':'RollingUpdate','rollingUpdate':{'maxSurge':0,'maxUnavailable':1}},'selector':{'matchLabels':{'app':role}},'template':{'metadata':{'labels':{'app':role}},'spec':pod}},api='apps/v1'))
 items.append(obj('Service','api',{'selector':{'app':'api'},'ports':[{'port':443,'targetPort':8443}]}))
 items.append(obj('ResourceQuota','tiny-workloads',{'hard':{'pods':str(c['max_workloads']),'requests.cpu':'1','limits.cpu':'2','requests.memory':'512Mi','limits.memory':'1Gi'}},namespace=work))
 rules=[{'apiGroups':['agents.x-k8s.io'],'resources':['sandboxes'],'verbs':['get','create','delete']},{'apiGroups':[''],'resources':['pods'],'verbs':['get','list','patch']},{'apiGroups':[''],'resources':['secrets'],'verbs':['get','create']},{'apiGroups':[''],'resources':['services'],'verbs':['get']}]
 items.append(obj('Role','connector',namespace=work,api='rbac.authorization.k8s.io/v1',rules=rules))
 items.append(obj('RoleBinding','connector',namespace=work,api='rbac.authorization.k8s.io/v1',roleRef={'apiGroup':'rbac.authorization.k8s.io','kind':'Role','name':'connector'},subjects=[{'kind':'ServiceAccount','name':role,'namespace':ns} for role in ('execution','maintenance')]))
 for namespace in (ns,work):items.append(obj('NetworkPolicy','default-deny',{'podSelector':{},'policyTypes':['Ingress','Egress']},namespace=namespace,api='networking.k8s.io/v1'))
 peer={'namespaceSelector':{'matchLabels':{'kubernetes.io/metadata.name':ns}},'podSelector':{'matchExpressions':[{'key':'app','operator':'In','values':['execution','maintenance']}]}}
 items.append(obj('NetworkPolicy','runner-control',{'podSelector':{},'policyTypes':['Ingress'],'ingress':[{'from':[peer],'ports':[{'protocol':'TCP','port':8080}]}]},namespace=work,api='networking.k8s.io/v1'))
 items.append(obj('NetworkPolicy','execution-to-runners',{'podSelector':{'matchExpressions':[{'key':'app','operator':'In','values':['execution','maintenance']}]},'policyTypes':['Egress'],'egress':[{'to':[{'namespaceSelector':{'matchLabels':{'kubernetes.io/metadata.name':work}}}],'ports':[{'protocol':'TCP','port':8080}]}]},api='networking.k8s.io/v1'))
 # Exact operator allowlists are required for DNS, DB, Temporal, OIDC, API server,
 # object storage and gateway. Omitting them deliberately leaves services blocked.
 for role,flows in c.get('network_allowlist',{}).items():
  if role not in ('api','workflow','control','execution','maintenance'):raise ValueError('unknown role')
  rules=[]
  for flow in flows:
   ipaddress.ip_network(flow['cidr'],strict=True)
   if type(flow['port']) is not int or not 1<=flow['port']<=65535 or flow.get('protocol','TCP') not in ('TCP','UDP'):raise ValueError('invalid network bound')
   rules.append({'to':[{'ipBlock':{'cidr':flow['cidr']}}],'ports':[{'port':flow['port'],'protocol':flow.get('protocol','TCP')}]})
  items.append(obj('NetworkPolicy',role+'-dependencies',{'podSelector':{'matchLabels':{'app':role}},'policyTypes':['Egress'],'egress':rules},api='networking.k8s.io/v1'))
 for cidr in c.get('api_client_cidrs',[]):ipaddress.ip_network(cidr,strict=True)
 items.append(obj('NetworkPolicy','api-clients',{'podSelector':{'matchLabels':{'app':'api'}},'policyTypes':['Ingress'],'ingress':[{'from':[{'ipBlock':{'cidr':x}} for x in c.get('api_client_cidrs',[])],'ports':[{'port':8443}]}] if c.get('api_client_cidrs') else []},api='networking.k8s.io/v1'))
 return {'apiVersion':'v1','kind':'List','items':items}
def main():
 p=argparse.ArgumentParser();p.add_argument('input');p.add_argument('--output',required=True);p.add_argument('--authorized-disposable-smoke',action='store_true');a=p.parse_args()
 try:
  with open(a.input) as f:c=json.load(f)
  result=render(c,a.authorized_disposable_smoke)
  fd=os.open(a.output,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
  with os.fdopen(fd,'w') as f:json.dump(result,f,indent=2);f.write('\n')
 except (ValueError,KeyError,OSError) as e:p.exit(2,'deployment input rejected: '+str(e)+'\n')
if __name__=='__main__':main()
