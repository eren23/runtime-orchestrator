import copy,unittest
from scripts.benchmark import preflight
class PreflightTests(unittest.TestCase):
 def test_missing_auth_images_bounds_no_commands(self):
  c=preflight.template();r=preflight.prepare(c,{'commit':'a'*40,'files':[]});self.assertEqual(r['commands'],[]);self.assertTrue(r['blockers']);self.assertTrue(r['plan_only'])
 def test_budget_does_not_authorize_and_ladder_not_smoke(self):
  c=preflight.template();c['budget_usd']=100;c['logical_agents']=10000
  r=preflight.prepare(c,{'commit':'a'*40,'files':[]});self.assertEqual(r['commands'],[]);self.assertTrue(any('ceiling' in x for x in r['blockers']))
 def test_exact_approval_binding_and_build_only(self):
  manifest={'commit':'a'*40,'files':[]};c=preflight.template();c['source_sha256']=preflight.digest(manifest)
  c['authorization']={'reference':'explicit-human-approval','source_revision':'a'*40,'source_sha256':c['source_sha256'],'destination':'authorized-host','resource_scope':'one tiny host','expires_at':4102444800,'private_upload':True,'resource_spend':True}
  r=preflight.prepare(c,manifest);self.assertEqual(r['commands'],[])
  # Approved metadata remains self-supplied; tool never applies or authenticates it.
  self.assertEqual(r['authorization_authenticity'],'unverified')
 def test_object_store_profile_is_refused(self):
  # There is no S3 store, and the renderer refuses object storage. Thus no packet can use this profile.
  c=preflight.template();c['artifact_profile']='objectstore-production'
  with self.assertRaisesRegex(ValueError,'^invalid storage profile$'):preflight.prepare(c,{'commit':'a'*40,'files':[]})
 def test_current_commit_resolves_each_build_stage(self):
  # The README command reads the current commit.
  # A FROM line without a pinned image, for example FROM scratch, makes the inventory unavailable. No input can then clear that blocker.
  from scripts import source_manifest
  inventory=preflight.committed_inputs(source_manifest.manifest(preflight.ROOT,'HEAD'))
  self.assertLessEqual({'control','smoke-runner'},set(inventory['base_images']))
if __name__=='__main__':unittest.main()

class BoundInputTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  from scripts import source_manifest
  cls.manifest=source_manifest.manifest(preflight.ROOT,'HEAD')
 def packet(self,phase='build-only'):
  m=self.manifest;inventory=preflight.committed_inputs(m);c=preflight.template();c['phase']=phase;c['source_sha256']=preflight.digest(m)
  c['authorization']={'reference':'separately supplied approval metadata','source_revision':m['commit'],'source_sha256':c['source_sha256'],'destination':'authorized-host','resource_scope':'one bounded host','expires_at':4102444800,'private_upload':True,'resource_spend':True};c['external_preconditions_verified']=True
  c['images']=dict(inventory['base_images'] if phase=='build-only' else inventory['workload_public_images'])
  if phase=='workload':
   c['images'].update(control='local/control@sha256:'+'a'*64,runner='local/runner@sha256:'+'b'*64)
   c['runtime_render_config']={'mode':'disposable-smoke','namespace':'control','workload_namespace':'workloads','api_image':c['images']['control'],'runner_image':c['images']['runner'],'oidc_issuer':'https://issuer.invalid','oidc_audience':'runtime','temporal_address':'temporal.control.svc:7233','temporal_namespace':'default','cell':'smoke','gateway_url':'https://gateway.invalid','runtime_class':'gvisor','architecture':'amd64','recovery':'none','admission':'disabled','max_workloads':4,'operator_secret_names':{'api':'runtime-api','execution':'runtime-execution','control':'runtime-control','maintenance':'runtime-maintenance'},'object_store_configured':False,'retention_configured':True}
  c['acquisitions']=[{**record,'bytes':record.get('bytes',1),'verified_local':True} for record in inventory['acquisitions'][phase]]
  return c,inventory
 def test_consistent_exact_committed_build_packet_and_commands(self):
  from unittest.mock import patch
  c,inventory=self.packet()
  with patch.object(preflight,'load_json',side_effect=AssertionError('preparation must not read approval worktree')):r=preflight.prepare(c,self.manifest)
  self.assertEqual(r['blockers'],[]);self.assertEqual(len(r['commands']),2);self.assertEqual(r['exact_input_inventory']['source_revision'],self.manifest['commit']);self.assertIn('go.sum',r['exact_input_inventory']['private_input_sha256'])
 def test_build_commands_fix_the_time_of_creation(self):
  # This case uses the working approval inputs. The other cases read them from the current commit.
  import json,shlex,subprocess
  from unittest.mock import patch
  c,inventory=self.packet();m=self.manifest
  approval=json.loads((preflight.ROOT/'deploy/approval-inputs.json').read_bytes())
  for argv,target in zip(approval['build_commands'],m['targets']): # the rules of committed_inputs hold for the working file
   self.assertLessEqual(len(argv),64)
   for pair in (['--local','context=/approved/source'],['--local','dockerfile=/approved/source/deploy'],['--opt','filename=source.Dockerfile'],['--opt','platform='+m['architecture']],['--opt','target='+target],['--frontend','dockerfile.v0']):
    self.assertTrue(any(argv[i:i+2]==pair for i in range(len(argv)-1)),pair)
  epoch=subprocess.check_output(['git','show','-s','--format=%ct',m['commit']],cwd=preflight.ROOT,text=True).strip()
  with patch.object(preflight,'committed_inputs',return_value=dict(inventory,approval_inputs=approval)):r=preflight.prepare(c,m)
  self.assertEqual(r['blockers'],[]);self.assertEqual(len(r['commands']),2)
  for line in r['commands']:
   argv=shlex.split(line)
   self.assertTrue(any(argv[i:i+2]==['--opt','build-arg:SOURCE_DATE_EPOCH='+epoch] for i in range(len(argv)-1)),line)
   self.assertIn('rewrite-timestamp=true',argv[argv.index('--output')+1].split(','))
 def test_mismatched_image_acquisition_and_revision_never_emit(self):
  for defect in ('image','acquisition','acquisition-name','revision'):
   c,_=self.packet()
   if defect=='image':c['images']['go']='example.invalid/unrelated@sha256:'+'c'*64
   elif defect=='acquisition':c['acquisitions'][0]['digest']='0'*64
   elif defect=='acquisition-name':c['acquisitions'][0]['name']='unrelated-one-byte-archive'
   else:c['authorization']['source_revision']='b'*40
   r=preflight.prepare(c,self.manifest);self.assertTrue(r['blockers']);self.assertEqual(r['commands'],[])
 def test_campaign_ceiling_must_be_rendered_consistently(self):
  c,_=self.packet('workload');c['logical_agents']=10000;c['server_max_agents']=10000
  blocked=preflight.prepare(c,self.manifest);self.assertEqual(blocked['commands'],[]);self.assertTrue(any('rendered' in x and 'ceiling' in x for x in blocked['blockers']))
  c['runtime_render_config']['max_logical_agents']=10000;r=preflight.prepare(c,self.manifest);self.assertEqual(r['blockers'],[])
  roles={x['metadata']['name']:x['spec']['template']['spec']['containers'][0]['args'] for x in r['runtime_plan']['items'] if x['kind']=='Deployment'}
  for role in ('api','execution'):self.assertEqual(roles[role][roles[role].index('--max-logical-agents')+1],'10000')

 def test_tampered_manifest_cannot_rebind_another_selected_input(self):
  c,_=self.packet();m=copy.deepcopy(self.manifest);m['files'][0]['sha256']='0'*64;c['source_sha256']=preflight.digest(m);c['authorization']['source_sha256']=c['source_sha256']
  r=preflight.prepare(c,m);self.assertEqual(r['commands'],[]);self.assertTrue(any('committed' in reason for reason in r['blockers']))

class FinalPacketTests(unittest.TestCase):
 setUpClass=classmethod(BoundInputTests.setUpClass.__func__)
 packet=BoundInputTests.packet
 def test_main_writes_exact_standalone_runtime_plan(self):
  import json,pathlib,tempfile,sys,shlex
  from unittest.mock import patch
  c,_=self.packet('workload');c['runtime_render_config']['max_logical_agents']=1000
  expected=preflight.prepare(c,self.manifest);self.assertEqual(expected['blockers'],[])
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);config=root/'config.json';config.write_text(json.dumps(c));output=root/'packet'
   with patch.object(sys,'argv',['preflight','--config',str(config),'--output',str(output),'--revision',self.manifest['commit']]):preflight.main()
   plan=json.loads((output/'plan.json').read_bytes());argv=shlex.split(plan['commands'][0]);path=pathlib.Path(argv[argv.index('-f')+1]);path=path if path.is_absolute() else output/path
   self.assertTrue(path.is_file(),str(path));self.assertEqual(json.loads(path.read_bytes()),plan['runtime_plan']);self.assertEqual(json.loads(path.read_bytes()),expected['runtime_plan'])
