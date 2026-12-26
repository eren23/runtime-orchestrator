import base64
import hashlib
import json
import subprocess
import sys
import unittest
from runtime_orchestrator.authoring import StepInput, encode_output, artifact, message, finish, input_manifest, publication_receipt


class AuthoringTests(unittest.TestCase):
    def envelope(self, state=b' {}\n', event=b' {"n":9007199254740993,"u":"\xcf\x80"}\n'):
        manifest = input_manifest('example', '1', 'Read inputs', [])
        return json.dumps({'Input': {'Version':2, 'AgentID':'a', 'Event':{'ID':'e','Kind':'artifact.published','Data':None}, 'State':None, 'InputManifest':base64.b64encode(manifest).decode()}, 'State':base64.b64encode(state).decode(), 'Event':base64.b64encode(event).decode()}).encode()

    def test_byte_supplements_survive_unicode_large_integer_and_whitespace(self):
        request = StepInput.decode(self.envelope())
        self.assertEqual(request.event['n'],9007199254740993)
        output = json.loads(encode_output(request.event_bytes,[message('a',request.event_bytes)]))
        self.assertEqual(base64.b64decode(output['State']),request.event_bytes)
        self.assertEqual(base64.b64decode(output['Messages'][0]),request.event_bytes)
        self.assertFalse(output['Output']['Actions'][0].get('ID'))
        self.assertNotIn('Credential',output)

    def test_bounded_full_artifact_and_aggregate(self):
        proposal = artifact(b'x'*65536,'text/plain')
        encoded = encode_output(b'{}',[proposal])
        action = json.loads(encoded)['Output']['Actions'][0]
        self.assertFalse(action['Artifact'].get('ID'))
        self.assertEqual(len(base64.b64decode(action['Content'])),65536)
        with self.assertRaises(ValueError): encode_output(b'{}',[proposal,message('a',b'0')])
        with self.assertRaises(ValueError): encode_output(b'"'+b's'*32767+b'"',[])
        with self.assertRaises(ValueError): artifact(b'x'*65537,'text/plain')

    def test_fake_event_kind_is_not_publication_provenance(self):
        request = StepInput.decode(self.envelope())
        self.assertIsNone(publication_receipt(request))
        envelope=json.loads(self.envelope())
        ref={'version':1,'artifact_id':'out-id','sha256':hashlib.sha256(b'checkpoint').hexdigest(),'size':10,'media_type':'text/plain'}
        receipt={'version':1,'event_id':'e','producer_agent':'a','decision_id':'server-decision','action_id':'out-id','action_index':0,'ref':ref}
        raw=json.dumps(receipt).encode()
        envelope['Input']['PublicationReceipt']=base64.b64encode(raw).decode()
        envelope['Event']=base64.b64encode(raw).decode()
        trusted=StepInput.decode(json.dumps(envelope).encode())
        self.assertEqual(publication_receipt(trusted)['ref'],ref)
        receipt['producer_agent']='peer'
        envelope['Input']['PublicationReceipt']=base64.b64encode(json.dumps(receipt).encode()).decode()
        with self.assertRaises(ValueError): publication_receipt(StepInput.decode(json.dumps(envelope).encode()))

    def test_manifest_paths_and_bundle_accounting(self):
        ref={'version':1,'artifact_id':'input-x','sha256':hashlib.sha256(b'x').hexdigest(),'size':1,'media_type':'text/plain'}
        for path in ['../x','/x','a/../b','a\\b','CON','a//b']:
            with self.assertRaises(ValueError): input_manifest('a','1','',[{'path':path,'ref':ref}])
        for paths in [('a','A'),('a','a/b')]:
            with self.assertRaises(ValueError): input_manifest('a','1','',[{'path':p,'ref':ref} for p in paths])
        manifest=input_manifest('a','1','',[{'path':'checkpoint.txt','ref':ref}])
        output=json.loads(encode_output(b'{}',[finish()],next_input_manifest=manifest))
        self.assertEqual(base64.b64decode(output['Output']['next_input_manifest']),manifest)

    def decode_manifest(self, manifest):
        envelope = json.loads(self.envelope())
        envelope['Input']['InputManifest'] = base64.b64encode(manifest).decode()
        return StepInput.decode(json.dumps(envelope).encode())

    def test_server_optional_manifest_forms_preserve_authoritative_bytes(self):
        for instructions in (b'', b',"instructions":null', b',"instructions":""'):
            for files in (b'', b',"files":null', b',"files":[]'):
                raw = b' \n{"version":1,"application":"a","application_version":"1"'+instructions+files+b'} \n'
                with self.subTest(raw=raw):
                    step = self.decode_manifest(raw)
                    self.assertEqual(step.manifest['instructions'], '')
                    self.assertEqual(step.manifest['files'], [])
                    self.assertEqual(step.input_paths, {})
                    self.assertEqual(base64.b64decode(step.input['InputManifest']), raw)
                    output = json.loads(encode_output(step.state_bytes, [], next_input_manifest=raw))
                    self.assertEqual(base64.b64decode(output['Output']['next_input_manifest']), raw)
        raw = b'{"version":1,"application":"a","application_version":"1"}'
        self.decode_manifest(raw + b' '*(65536-len(raw)))
        with self.assertRaises(ValueError):
            self.decode_manifest(raw + b' '*(65537-len(raw)))

    def test_optional_manifest_defaults_keep_invalid_fields_and_refs_rejected(self):
        base = {'version':1, 'application':'a', 'application_version':'1'}
        bad_fields = [{'extra':0}, {'instructions':False}, {'instructions':0},
                      {'instructions':[]}, {'instructions':{}}, {'instructions':'x'*16385},
                      {'files':False}, {'files':0}, {'files':''}, {'files':{}},
                      {'files':[None]}, {'version':True}, {'application':None}]
        ref = {'version':1, 'artifact_id':'input-x', 'sha256':hashlib.sha256(b'x').hexdigest(),
               'size':1, 'media_type':'text/plain'}
        for change in ({'sha256':'bad'}, {'size':65536}, {'size':True}):
            bad_fields.append({'files':[{'path':'x', 'ref':dict(ref, **change)}]})
        incomplete = dict(ref); del incomplete['sha256']
        bad_fields.extend([{'files':[{'path':'x', 'ref':incomplete}]},
                           {'files':[{'path':'../x', 'ref':ref}]},
                           {'files':[{'path':str(i), 'ref':ref} for i in range(17)]}])
        for fields in bad_fields:
            with self.subTest(fields=fields):
                with self.assertRaises(ValueError):
                    self.decode_manifest(json.dumps(dict(base, **fields)).encode())
        for key in base:
            missing = dict(base); del missing[key]
            with self.subTest(missing=key):
                with self.assertRaises(ValueError): self.decode_manifest(json.dumps(missing).encode())

    def test_a_step_program_does_not_load_the_http_client(self):
        """A step starts a new interpreter each time. Witness: the modules of a fresh interpreter, before and after the first use of Client."""
        code = ('import sys, runtime_orchestrator as sdk, runtime_orchestrator.authoring\n'
                'heavy = {"http.client", "urllib.request", "socket", "email"}\n'
                'assert not heavy & set(sys.modules), heavy & set(sys.modules)\n'
                'from runtime_orchestrator import Client\n'
                'assert Client is sdk.Client and heavy <= set(sys.modules)\n'
                'assert not hasattr(sdk, "Missing")\n')
        done = subprocess.run([sys.executable, '-B', '-c', code], capture_output=True, text=True, timeout=30)
        self.assertEqual(done.returncode, 0, done.stderr)
