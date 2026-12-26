#!/usr/bin/env python3
"""Offline disposable DB/Temporal/migration preparation. No provisioning."""
import json,pathlib,sys
sys.path.insert(0,str(__import__('pathlib').Path(__file__).resolve().parent.parent))
def render(namespace,app_image,pins=None,revision='HEAD',root=None):
 if pins is None:
  from scripts import source_manifest
  root=pathlib.Path(root) if root is not None else pathlib.Path(__file__).resolve().parent.parent
  inventory=source_manifest.manifest(root,revision)
  record=next(x for x in inventory['files'] if x['path']=='deploy/pins.json')
  pins=json.loads(source_manifest.git(root,'cat-file','blob',record['blob']))
 from scripts.render_runtime import PIN
 if not PIN.fullmatch(app_image):raise ValueError('private application digest required')
 def o(kind,name,spec=None,api='v1',**kw):
  x={'apiVersion':api,'kind':kind,'metadata':{'name':name,'namespace':namespace}}
  if spec is not None:x['spec']=spec
  x.update(kw);return x
 items=[]
 items.append(o('Service','postgres',{'selector':{'app':'postgres'},'ports':[{'port':5432}]}))
 # After a loss of the network path, the session of a lost client stays open in its transaction and keeps its locks.
 # The keepalive values end the session of a client that got each byte: a probe after 10 s of silence, then two more, 5 s apart.
 # Linux sends no keepalive probe while a reply has no acknowledgement. It repeats that reply for about 15 minutes.
 # tcp_user_timeout ends that session after 20 s. The product sets the same value for its own connections.
 KEEPALIVE=['-c','tcp_keepalives_idle=10','-c','tcp_keepalives_interval=5','-c','tcp_keepalives_count=3','-c','tcp_user_timeout=20000']
 items.append(o('StatefulSet','postgres',{'serviceName':'postgres','replicas':1,'selector':{'matchLabels':{'app':'postgres'}},'template':{'metadata':{'labels':{'app':'postgres'}},'spec':{'automountServiceAccountToken':False,'securityContext':{'fsGroup':999},'containers':[{'name':'postgres','image':pins['services']['postgres'],'args':KEEPALIVE,'env':[{'name':'POSTGRES_PASSWORD_FILE','value':'/bootstrap/postgres-password'}],'ports':[{'containerPort':5432}],'resources':{'requests':{'cpu':'100m','memory':'256Mi'},'limits':{'cpu':'2000m','memory':'1Gi'}},'readinessProbe':{'exec':{'command':['pg_isready','-U','postgres']},'periodSeconds':5},'volumeMounts':[{'name':'data','mountPath':'/var/lib/postgresql'},{'name':'bootstrap','mountPath':'/bootstrap','readOnly':True},{'name':'bootstrap','mountPath':'/docker-entrypoint-initdb.d/roles.sql','subPath':'roles.sql','readOnly':True}]}],'volumes':[{'name':'data','emptyDir':{'sizeLimit':'4Gi'}},{'name':'bootstrap','secret':{'secretName':'database-bootstrap','defaultMode':256}}]}}},api='apps/v1'))
 # roles.sql is an explicit operator bootstrap input: product, temporal and
 # visibility DBs/roles must differ; no application process keeps bootstrap role.
 for db,secret,schema in [('temporal','temporal-migration','temporal'),('temporal_visibility','visibility-migration','visibility')]:
  # On K3s the first connection of a new pod can be refused, and the Job has one pod. The script thus repeats the
  # first call of the tool after each failure, 5 calls at most, 1 s apart. A call that fails at the connection changes
  # nothing in the database. Another failure, for example a wrong password, stops the Job after its fifth call with the exit code 1.
  script='n=0; until temporal-sql-tool --plugin postgres12 --db "$SQL_DATABASE" setup-schema -v 0.0; do n=$((n+1)); [ "$n" -lt 5 ] || exit 1; sleep 1; done; temporal-sql-tool --plugin postgres12 --db "$SQL_DATABASE" update-schema -d /etc/temporal/schema/postgresql/v12/'+schema+'/versioned'
  items.append(o('Job','schema-'+schema,{'backoffLimit':0,'activeDeadlineSeconds':120,'template':{'metadata':{'labels':{'app':'schema'}},'spec':{'restartPolicy':'Never','automountServiceAccountToken':False,'containers':[{'name':'schema','image':pins['services']['temporal_admin'],'command':['/bin/sh','-ec',script],'envFrom':[{'secretRef':{'name':secret}}],'env':[{'name':'SQL_DATABASE','value':db}],'resources':{'limits':{'cpu':'500m','memory':'256Mi'}}}]}}},api='batch/v1'))
 items.append(o('Service','temporal',{'selector':{'app':'temporal'},'ports':[{'port':7233}]}))
 items.append(o('Deployment','temporal',{'replicas':1,'selector':{'matchLabels':{'app':'temporal'}},'template':{'metadata':{'labels':{'app':'temporal'}},'spec':{'automountServiceAccountToken':False,'containers':[{'name':'temporal','image':pins['services']['temporal_server'],'envFrom':[{'secretRef':{'name':'temporal-server'}}],'env':[{'name':'DB','value':'postgres12'},{'name':'DBNAME','value':'temporal'},{'name':'VISIBILITY_DBNAME','value':'temporal_visibility'},{'name':'NUM_HISTORY_SHARDS','value':'4'}],'ports':[{'containerPort':7233}],'readinessProbe':{'tcpSocket':{'port':7233},'periodSeconds':5},'resources':{'requests':{'cpu':'200m','memory':'512Mi'},'limits':{'cpu':'2000m','memory':'1Gi'}}}]}}},api='apps/v1'))
 items.append(o('Job','product-migrate',{'backoffLimit':0,'activeDeadlineSeconds':120,'template':{'metadata':{'labels':{'app':'schema'}},'spec':{'restartPolicy':'Never','automountServiceAccountToken':False,'containers':[{'name':'migrate','image':app_image,'args':['migrate'],'env':[{'name':'ORCHESTRATOR_DATABASE_URL','valueFrom':{'secretKeyRef':{'name':'product-migration','key':'database-url'}}}],'securityContext':{'runAsUser':65532,'runAsNonRoot':True,'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL']}},'resources':{'limits':{'cpu':'500m','memory':'256Mi'}}}]}}},api='batch/v1'))
 items.append(o('Job','temporal-namespace',{'backoffLimit':0,'activeDeadlineSeconds':120,'template':{'metadata':{'labels':{'app':'schema'}},'spec':{'restartPolicy':'Never','automountServiceAccountToken':False,'containers':[{'name':'namespace','image':pins['services']['temporal_admin'],'command':['temporal','operator','namespace','create','--address','temporal.'+namespace+'.svc:7233','--namespace','default','--retention','168h'],'resources':{'limits':{'cpu':'250m','memory':'128Mi'}}}]}}},api='batch/v1'))
 # Namespace is initialized explicitly after schema readiness with operator CLI.
 # Default deny requires these deliberate intra-control network paths.
 items.append(o('NetworkPolicy','database-clients',{'podSelector':{'matchLabels':{'app':'postgres'}},'policyTypes':['Ingress'],'ingress':[{'from':[{'podSelector':{'matchExpressions':[{'key':'app','operator':'In','values':['api','execution','temporal','schema']}]}}],'ports':[{'port':5432}]}]},api='networking.k8s.io/v1'))
 items.append(o('NetworkPolicy','temporal-clients',{'podSelector':{'matchLabels':{'app':'temporal'}},'policyTypes':['Ingress'],'ingress':[{'from':[{'podSelector':{'matchExpressions':[{'key':'app','operator':'In','values':['execution','workflow','schema']}]}}],'ports':[{'port':7233}]}]},api='networking.k8s.io/v1'))
 items.append(o('NetworkPolicy','service-dependencies',{'podSelector':{'matchExpressions':[{'key':'app','operator':'In','values':['temporal','schema']}]},'policyTypes':['Egress'],'egress':[{'to':[{'podSelector':{'matchLabels':{'app':'postgres'}}}],'ports':[{'port':5432}]},{'to':[{'podSelector':{'matchLabels':{'app':'temporal'}}}],'ports':[{'port':7233}]},{'to':[{'namespaceSelector':{'matchLabels':{'kubernetes.io/metadata.name':'kube-system'}},'podSelector':{'matchLabels':{'k8s-app':'kube-dns'}}}],'ports':[{'port':53,'protocol':'UDP'},{'port':53,'protocol':'TCP'}]}]},api='networking.k8s.io/v1'))
 return {'apiVersion':'v1','kind':'List','items':items}
if __name__=='__main__':
 if len(sys.argv)!=3:raise SystemExit('usage: render_smoke_services.py NAMESPACE PRIVATE_APP_DIGEST')
 json.dump(render(sys.argv[1],sys.argv[2]),sys.stdout,indent=2);print()
