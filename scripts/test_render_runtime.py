import importlib.util, pathlib, unittest
spec=importlib.util.spec_from_file_location('render',pathlib.Path(__file__).with_name('render_runtime.py'));mod=importlib.util.module_from_spec(spec)
class RenderTests(unittest.TestCase):
 def test_missing_inputs_rejected(self):
  spec.loader.exec_module(mod)
  with self.assertRaises(ValueError): mod.render({})
 def test_pins_and_protected_mounts(self):
  spec.loader.exec_module(mod)
  c={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':'local/api@sha256:'+'a'*64,'runner_image':'local/runner@sha256:'+'b'*64,'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  out=mod.render(c);self.assertEqual(out['kind'],'List')
  # There is no object storage. The binary refuses --artifact-config (cmd/orchestrator/main.go:98-99), so the renderer refuses its inputs.
  for change in ({'mode':'production','object_store_configured':True},{'object_store_configured':True}):
   with self.subTest(change=change),self.assertRaises(ValueError):mod.render({**c,**change})
  # Only a true object_store_configured is refused. An input without the key gives the same render.
  self.assertEqual(mod.render({k:v for k,v in c.items() if k!='object_store_configured'}),out)
  for item in out['items']:
   if item['kind']=='Deployment' and item['metadata']['name'] in ('api','execution'):
    pod=item['spec']['template']['spec'];self.assertNotIn('fsGroup',pod.get('securityContext',{}));self.assertEqual(pod['initContainers'][0]['args'],['prepare-config']);self.assertEqual(pod['containers'][0]['securityContext']['runAsUser'],65532)
  c['api_image']='local/api:latest'
  with self.assertRaises(ValueError):mod.render(c)
 def test_service_schema_jobs_use_pins(self):
  from scripts import render_smoke_services
  out=render_smoke_services.render('control','local/api@sha256:'+'c'*64)
  images=[c['image'] for x in out['items'] if x['kind'] in ('Job','Deployment','StatefulSet') for c in x['spec']['template']['spec']['containers']]
  self.assertTrue(all('@sha256:' in image for image in images))
  self.assertFalse(any('auto-setup' in image for image in images))

 def test_schema_jobs_repeat_a_refused_first_connection(self):
  """On K3s the first connection of a new pod can be refused. The schema tool then stops, and the Job has one pod.
  The script thus repeats the first call of the tool, 5 times at most."""
  from scripts import render_smoke_services
  out=render_smoke_services.render('control','local/api@sha256:'+'c'*64)
  scripts=[i['spec']['template']['spec']['containers'][0]['command'][2] for i in out['items'] if i['kind']=='Job' and i['metadata']['name'].startswith('schema-')]
  self.assertEqual(len(scripts),2)
  for script in scripts:
   self.assertTrue(script.startswith('n=0; until temporal-sql-tool '),script)
   self.assertIn('[ "$n" -lt 5 ] || exit 1; sleep 1; done',script)

 def test_schema_job_script_repeats_only_its_first_call(self):
  """The script of each schema Job runs here with /bin/sh and a stub tool. The first call fails 0, 4 or 5 times.
  In one more case the second call fails, and the script ends with the exit code of that call."""
  import os,subprocess,tempfile
  from scripts import render_smoke_services
  out=render_smoke_services.render('control','local/api@sha256:'+'c'*64)
  commands=[i['spec']['template']['spec']['containers'][0]['command'] for i in out['items'] if i['kind']=='Job' and i['metadata']['name'].startswith('schema-')]
  self.assertEqual(len(commands),2)
  stub='#!/bin/sh\necho "$*" >> "$CALLS"\ncase "$*" in *setup-schema*) [ "$(grep -c setup-schema "$CALLS")" -gt "$FAIL_N" ] || exit 7;; *update-schema*) exit "$UPDATE_CODE";; esac\n'
  with tempfile.TemporaryDirectory() as d:
   tool=os.path.join(d,'temporal-sql-tool');pathlib.Path(tool).write_text(stub);os.chmod(tool,0o755)
   for number,command in enumerate(commands):
    self.assertEqual((command[:2],command[2].count('sleep 1')),(['/bin/sh','-ec'],1))
    for fail,update,code,setups,updates in ((0,0,0,1,1),(4,0,0,5,1),(5,0,1,5,0),(0,9,9,1,1)):
     case=(number,fail,update);calls=os.path.join(d,'calls-%d-%d-%d'%case);pathlib.Path(calls).write_text('')
     r=subprocess.run(command[:2]+[command[2].replace('sleep 1','sleep 0')],env={'PATH':d+os.pathsep+os.environ['PATH'],'CALLS':calls,'FAIL_N':str(fail),'UPDATE_CODE':str(update),'SQL_DATABASE':'temporal'},capture_output=True,timeout=30)
     text=pathlib.Path(calls).read_text()
     self.assertEqual((r.returncode,text.count('setup-schema'),text.count('update-schema')),(code,setups,updates),case)

 def test_postgres_ends_the_session_of_a_lost_client(self):
  """After a loss of the network path, the session of a lost client stays open in its transaction and keeps its locks.
  Case 1: the client got each byte. Linux examines such an idle connection only after 2 hours. The keepalive values examine it after 10 s.
  Case 2: the last reply of the server has no acknowledgement. Linux then sends no keepalive probe. It repeats the reply for about 15 minutes.
  Only tcp_user_timeout ends that session. Its value is 20 s, the value that the product sets for its own connections."""
  from scripts import render_smoke_services
  out=render_smoke_services.render('control','local/api@sha256:'+'c'*64)
  [postgres]=[i for i in out['items'] if i['kind']=='StatefulSet' and i['metadata']['name']=='postgres']
  self.assertEqual(postgres['spec']['template']['spec']['containers'][0].get('args'),['-c','tcp_keepalives_idle=10','-c','tcp_keepalives_interval=5','-c','tcp_keepalives_count=3','-c','tcp_user_timeout=20000'])
 def test_busy_control_roles_can_use_two_cpus(self):
  """While many steps run, `execution`, the database and Temporal use more CPU than the other roles. A low limit makes each step wait.
  The requests stay small, so a node needs no more free CPU to start them."""
  from scripts import render_smoke_services
  spec.loader.exec_module(mod)
  c={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':'local/api@sha256:'+'a'*64,'runner_image':'local/runner@sha256:'+'b'*64,'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  items=mod.render(c)['items']+render_smoke_services.render('control','local/api@sha256:'+'c'*64)['items']
  cpu={x['metadata']['name']:tuple(x['spec']['template']['spec']['containers'][0]['resources'][k]['cpu'] for k in ('requests','limits')) for x in items if x['kind'] in ('Deployment','StatefulSet')}
  self.assertEqual(cpu,{'api':('100m','500m'),'workflow':('100m','500m'),'control':('100m','500m'),'maintenance':('100m','500m'),'execution':('100m','2000m'),'postgres':('100m','2000m'),'temporal':('200m','2000m')})
 def test_rendered_finite_ceiling_matches_both_authoritative_roles(self):
  spec.loader.exec_module(mod)
  c={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':'local/api@sha256:'+'a'*64,'runner_image':'local/runner@sha256:'+'b'*64,'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  for ceiling in (1000,10000):
   if ceiling==10000:c['max_logical_agents']=ceiling
   out=mod.render(c);roles={x['metadata']['name']:x['spec']['template']['spec']['containers'][0]['args'] for x in out['items'] if x['kind']=='Deployment'}
   for role in ('api','execution'):self.assertEqual(roles[role][roles[role].index('--max-logical-agents')+1],str(ceiling))
   self.assertNotIn('--max-logical-agents',roles['workflow'])
  for invalid in (0,10001,True):
   c['max_logical_agents']=invalid
   with self.assertRaises(ValueError):mod.render(c)

 def test_legacy_notify_setting_does_not_grant_watch(self):
  spec.loader.exec_module(mod)
  c={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':'local/api@sha256:'+'a'*64,'runner_image':'local/runner@sha256:'+'b'*64,'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  def verbs_and_env(**change):
   items=mod.render({**c,**change})['items']
   role=[x for x in items if x['kind']=='Role' and x['metadata']['name']=='connector'][0]
   env=[x for x in items if x['kind']=='Deployment' and x['metadata']['name']=='execution'][0]['spec']['template']['spec']['containers'][0]['env']
   return [r for r in role['rules'] if r['resources']==['sandboxes']][0]['verbs'],[e for e in env if e['name']=='ORCHESTRATOR_READY_NOTIFY']
  self.assertEqual(verbs_and_env(),(['get','create','delete'],[]))
  self.assertEqual(verbs_and_env(ready_notify=False),(['get','create','delete'],[]))
  self.assertEqual(verbs_and_env(ready_notify=True),(['get','create','delete'],[]))
  with self.assertRaises(ValueError):mod.render({**c,'ready_notify':'on'})
 def test_reserved_roles_and_replica_budget(self):
  spec.loader.exec_module(mod)
  c={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':'local/api@sha256:'+'a'*64,'runner_image':'local/runner@sha256:'+'b'*64,'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  deployments={x['metadata']['name']:x for x in mod.render(c)['items'] if x['kind']=='Deployment'}
  self.assertEqual(set(deployments),{'api','workflow','control','execution','maintenance'})
  for item in deployments.values():
   self.assertEqual(item['spec']['strategy']['rollingUpdate']['maxSurge'],0)
   args=item['spec']['template']['spec']['containers'][0]['args']
   self.assertEqual(args[args.index('--product-db-budget')+1],'24')
  c['capacity_budget']={'execution_max_replicas':3}
  with self.assertRaises(ValueError):mod.render(c)
  c['capacity_budget']={'legacy_max_replicas':1}
  with self.assertRaises(ValueError):mod.render(c)
