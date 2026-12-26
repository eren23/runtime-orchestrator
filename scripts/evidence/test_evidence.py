import json, pathlib, tempfile, unittest
from scripts.evidence import run
from runtime_orchestrator import APIError, OutcomeUnknown
class Fake:
 base_url='https://service.invalid'
 def me(self):return {'organization_id':'tenant-1'}
 def __init__(self):self.n=0
 def create(self,*a,**kw):return {'revision':1}
 def register_agent(self,*a):return {'program_digest':'d'*64,'namespace':'registrations','id':a[1]['operation_id'],'agent_id':a[1]['agent_id'],'state':'registered'}
 def submit_event(self,*a):raise OutcomeUnknown()
 def inspect(self,*a):return {'revision':1,'fenced':True}
 def command(self,*a):return {'operation_id':'safe-cancel','revision':2,'state':'completed'}
 def policy(self,*a):return {'revision':1}
class EvidenceTests(unittest.TestCase):
 def test_percentiles_empty_and_actual_rank(self):
  self.assertIsNone(run.distribution([])['p95_ms']);self.assertEqual(run.distribution([1,2,3,4])['p50_ms'],2000)
  with self.assertRaises(ValueError):run.distribution([float('nan')])
 def test_partial_errors_unknown_and_interrupt_manifest_no_token(self):
  c=run.local_config('safe','a'*40)
  for failure in [OutcomeUnknown(),APIError(429,'exhausted'),KeyboardInterrupt()]:
   f=Fake();f.submit_event=lambda *a: (_ for _ in ()).throw(failure)
   with tempfile.TemporaryDirectory() as d:
    result=run.execute(f,c,pathlib.Path(d));encoded=json.dumps(result)
    self.assertNotEqual(result['verdict'],'pass');self.assertEqual(result['cleanup']['status'],'pending');self.assertTrue((pathlib.Path(d)/'ownership.json').exists());self.assertNotIn('Authorization',encoded)
    self.assertEqual(sum(result['metrics']['counts'].values()),len(result['metrics']['samples']))
 def test_false_capacity_and_witness_provenance(self):
  for record in [{},{'verdict':'pass','duration_seconds':1800,'logical_agents':10000,'actual_sandboxes':1000},{'source':'fixture','observations':[]}]:
   self.assertNotEqual(run.capacity_verdict(record)['verdict'],'pass')
 def test_config_bounds(self):
  c=run.local_config('safe','a'*40)
  for k,v in [('logical_agents',21),('concurrency',3),('duration_seconds',31),('max_operations',0)]:
   bad=dict(c);bad[k]=v
   with self.assertRaises(ValueError):run.validate_config(bad)
if __name__=='__main__':unittest.main()

class WitnessTests(unittest.TestCase):
 def test_stale_duplicate_and_fixture_cannot_qualify(self):
  w={'version':1,'source':'fixture','source_revision':'a'*40,'campaign':'owned','observed_at':100,'observations':[{'scope':'o/r','uid':'pod1','generation':'1','state':'active','kind':'runtime','owner':'owned','version':'v1','digest':'b'*64}]}
  result=run.validate_witness(w,now=100);self.assertEqual(result['authenticity'],'unverified');self.assertEqual(result['qualification'],'inconclusive')
  with self.assertRaises(ValueError):run.validate_witness(w,now=161)
  w['observations']*=2
  with self.assertRaises(ValueError):run.validate_witness(w,now=100)
 def test_safe_outputs_not_response_content(self):
  class Success(Fake):
   def create(self,*a,**k):return {'revision':1,'secret':'TOKEN-MUST-NEVER-APPEAR'}
   def submit_event(self,*a):return {'namespace':'events','id':'start-a0','agent_id':'a0','state':'accepted'}
   def agent(self,*a):return {'cursor':1,'status':'finished'}
   def actions(self,*a,**k):return {'actions':[{'kind':'artifact','status':'delivered','artifact':{'artifact_id':'aid'}}]}
   def decisions(self,*a,**k):return {'decisions':[],'next_cursor':''} if k.get('cursor') else {'decisions':[{'decision_id':'d'}],'next_cursor':'1'}
   def decision(self,*a):return {'input':{'event':{'data':{'answer':42}}}}
   def artifact_bytes(self,*a):return b'{"answer":42}'
  with tempfile.TemporaryDirectory() as d:
   r=run.execute(Success(),run.local_config('safe','a'*40),pathlib.Path(d));self.assertEqual(r['verdict'],'pass');self.assertEqual(r['metrics']['actual_runtime_sandboxes'],None);self.assertNotIn('TOKEN-MUST-NEVER-APPEAR',(pathlib.Path(d)/'evidence.json').read_text())

class ReceiptTests(unittest.TestCase):
 def test_malformed_successful_mutation_remains_unknown(self):
  f=Fake();f.submit_event=lambda *a:{};f.agent=lambda *a: (_ for _ in ()).throw(RuntimeError('must stop before polling malformed acceptance'))
  with tempfile.TemporaryDirectory() as d:
   r=run.execute(f,run.local_config('safe','a'*40),pathlib.Path(d));self.assertEqual(r['metrics']['counts']['unknown'],1);self.assertEqual(r['verdict'],'inconclusive')

class OwnershipTests(unittest.TestCase):
 def test_conclusive_create_rejection_never_cancels_existing_run(self):
  for status,code in [(409,'conflict'),(403,'denied')]:
   class Existing(Fake):
    base_url='https://service.invalid'
    def me(self):return {'organization_id':'tenant-1'}
    def create(self,*a,**k):raise APIError(status,code)
    def command(self,*a):self.n+=1;return super().command(*a)
   f=Existing()
   with tempfile.TemporaryDirectory() as d:
    run.execute(f,run.local_config('reused','a'*40),pathlib.Path(d));m=json.loads((pathlib.Path(d)/'ownership.json').read_text())
    self.assertEqual(f.n,0);self.assertEqual(m['creation_disposition'],'unowned');self.assertEqual(m['scope'],{'service':'https://service.invalid','tenant':'tenant-1'})
 def test_ambiguous_create_persists_exact_scope_then_read_only_reconciles(self):
  class Ambiguous(Fake):
   base_url='https://service.invalid'
   def me(self):return {'organization_id':'tenant-1'}
   def create(self,*a,**k):
    manifest=json.loads((self.output/'ownership.json').read_text());self.assertEqual(manifest['creation_disposition'],'uncertain');self.assertEqual(manifest['scope']['tenant'],'tenant-1');self.assertTrue(manifest['creation_request_sha256']);raise OutcomeUnknown()
   def inspect(self,identity):self.seen=identity;return {'revision':1}
   def command(self,*a):self.n+=1;return super().command(*a)
  f=Ambiguous();f.assertEqual=self.assertEqual;f.assertTrue=self.assertTrue
  with tempfile.TemporaryDirectory() as d:
   f.output=pathlib.Path(d);run.execute(f,run.local_config('collision_resistant_run_9f81','a'*40),f.output);m=json.loads((f.output/'ownership.json').read_text())
   self.assertEqual(f.n,0);self.assertEqual(f.seen,'collision_resistant_run_9f81');self.assertEqual(m['creation_disposition'],'uncertain');self.assertEqual(m['reconciliation'],'exists_not_ownership_proof')

class CleanupScopeTests(unittest.TestCase):
 def test_created_run_cannot_be_cancelled_after_tenant_scope_changes(self):
  class Changed(Fake):
   def me(self):self.reads=getattr(self,'reads',0)+1;return {'organization_id':'tenant-1' if self.reads==1 else 'different-tenant'}
   def submit_event(self,*a):raise OutcomeUnknown()
   def command(self,*a):self.n+=1;return super().command(*a)
  f=Changed()
  with tempfile.TemporaryDirectory() as d:
   run.execute(f,run.local_config('same-name','a'*40),pathlib.Path(d));self.assertEqual(f.n,0)

class FinalAccountingTests(unittest.TestCase):
 def test_service_read_failures_are_errors_and_ambiguous_mutations_unknown(self):
  for error,outcome in [(APIError(503,'unavailable'),'errors'),(APIError(429,'exhausted'),'rejected'),(OutcomeUnknown(),'unknown')]:
   f=Fake();f.me=lambda: (_ for _ in ()).throw(error)
   with tempfile.TemporaryDirectory() as d:
    result=run.execute(f,run.local_config('safe','a'*40),pathlib.Path(d));counts=result['metrics']['counts']
    self.assertEqual(counts[outcome],1);self.assertEqual(sum(counts.values()),result['metrics']['offered_requests']);self.assertEqual(result['metrics']['samples'][0]['outcome'],outcome)
 def test_kind_required_exact_witness_fields(self):
  base={'scope':'o/r','uid':'exact-object','generation':'1','state':'present','kind':'object-version','owner':'campaign','version':'v1','digest':'a'*64}
  def check(o):return run.validate_witness({'version':1,'source':'fixture','source_revision':'b'*40,'campaign':'campaign','observed_at':100,'observations':[o]},now=100)
  self.assertEqual(check(base)['authenticity'],'unverified');self.assertEqual(check(base)['qualification'],'inconclusive')
  for key,value in [('state',''),('version',''),('digest',''),('digest','g'*64),('digest','a'*63),('version','\n'),('generation','')]:
   with self.subTest(key=key,value=value):
    with self.assertRaises(ValueError):check({**base,key:value})
