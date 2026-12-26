import base64
import importlib.util
import json
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]/'sdk/python'))
from runtime_orchestrator.authoring import StepInput, input_manifest

SPEC=importlib.util.spec_from_file_location('input_step',pathlib.Path(__file__).parent/'oci/input_step.py')
module=importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)

class InputExampleTests(unittest.TestCase):
    def step_input(self,state,event,*,receipt=None,files=None):
        manifest=input_manifest('synthetic-summary','1','Sum supplied values',files or [])
        info={'Version':2,'AgentID':'summary','Event':{'ID':'publication-event' if receipt else 'event','Kind':'artifact.published','Data':None},'State':None,'InputManifest':base64.b64encode(manifest).decode()}
        if receipt: info['PublicationReceipt']=base64.b64encode(event).decode()
        return StepInput.decode(json.dumps({'Input':info,'State':base64.b64encode(state).decode(),'Event':base64.b64encode(event).decode()}).encode())
    def test_example_waits_for_genuine_receipt_and_reconstructs_checkpoint(self):
        result=json.loads(module.step(self.step_input(b'{}',b'{}'),read_file=lambda _:b'{"values":[3,1,4,1,5,9]}'))
        action=result['Output']['Actions'][0]
        content=base64.b64decode(action['Content'])
        self.assertEqual(json.loads(content)['sum'],23)
        state=base64.b64decode(result['State'])
        fake=json.loads(module.step(self.step_input(state,b'{"kind":"artifact.published"}'),read_file=lambda _:self.fail('unexpected file read')))
        self.assertEqual(fake['Output']['Actions'],[])
        ref={'version':1,'artifact_id':'server-action','sha256':action['Artifact']['Digest'],'size':len(content),'media_type':'application/json'}
        receipt={'version':1,'event_id':'publication-event','producer_agent':'summary','decision_id':'server-decision','action_id':'server-action','action_index':0,'ref':ref}
        raw=json.dumps(receipt).encode()
        resumed=json.loads(module.step(self.step_input(state,raw,receipt=receipt),read_file=lambda _:self.fail('unexpected read before reconstruction')))
        self.assertEqual(resumed['Output']['Actions'][0]['Kind'],'message')
        selected=json.loads(base64.b64decode(resumed['Output']['next_input_manifest']))
        final=json.loads(module.step(self.step_input(base64.b64decode(resumed['State']),b'{}',files=selected['files']),read_file=lambda _:content))
        self.assertEqual(final['Output']['Actions'][0]['Kind'],'finish')

class UploadRunClientTests(unittest.TestCase):
    def test_cli_flow_uses_new_synthetic_input_and_waits_for_finish(self):
        from input_run import run
        class ClientFixture:
            def __init__(self): self.calls=[];self.observations=0
            def create(self,*args,**kwargs): self.calls.append(('create',args,kwargs));return {'revision':1}
            def execution_pools(self,*args): return {'pools':[{'pool_id':'p','pool_revision':'r','profile_revision':'v2','image':'app@sha256:'+'a'*64,'step_version':2,'progress_version':1}]}
            def upload_input(self,run_id,upload):
                self.calls.append(('upload',json.loads(upload.body)))
                body=json.loads(upload.body)
                self.ref={'version':1,'artifact_id':'input-server','sha256':body['sha256'],'size':body['size'],'media_type':body['media_type']}
                return {'publication':'pending','ref':self.ref}
            def input_status(self,*args): return {'publication':'ready','ref':self.ref}
            def register_agent(self,run_id,registration): self.calls.append(('register',registration));return {'program_digest':'server-digest'}
            def grant_input(self,*args,**kwargs): self.calls.append(('grant',args,kwargs));return {'state':'accepted'}
            def command(self,*args): self.calls.append(('policy',args[-1]));return {'revision':2}
            def submit_event(self,*args): self.calls.append(('event',args[-1]));return {'state':'accepted'}
            def agent(self,*args): self.observations+=1;return {'status':'active' if self.observations==1 else 'finished'}
            def actions(self,*args,**kwargs): return {'actions':[{'kind':'artifact','status':'delivered','artifact':{'artifact_id':'server-output'}}]}
            def artifact_bytes(self,*args): return b'{"count":6,"sum":23,"mean":3.8333333333333335}'
        client=ClientFixture()
        result=run(client,'new-run','p',budget_micros=1000,timeout=2,sleep=lambda _:None)
        self.assertEqual(client.observations,2)
        self.assertTrue(result['artifact_verified'])
        self.assertEqual(client.calls[-1][1]['expected_revision'],2)
        upload=next(call[1] for call in client.calls if call[0]=='upload')
        self.assertEqual(json.loads(base64.b64decode(upload['content'])),{'values':[3,1,4,1,5,9]})
        registration=next(call[1] for call in client.calls if call[0]=='register')
        self.assertEqual(registration['program']['version'],'oci-step/v2')
        self.assertNotIn('program_digest',registration)
