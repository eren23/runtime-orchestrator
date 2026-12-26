import json
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from runtime_orchestrator import Client, Command, PolicyPatch, APIError, OutcomeUnknown

class ClientTests(unittest.TestCase):
    def setUp(self):
        self.calls=[]
        self.committed=set()
        outer=self
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_GET(self): self.handle_api()
            def do_POST(self): self.handle_api()
            def handle_api(self):
                body=self.rfile.read(int(self.headers.get('Content-Length',0)))
                outer.calls.append((self.command,self.path,self.headers.get('Authorization'),body))
                if self.command=='POST' and self.path=='/v1/experiments' and json.loads(body)['id'] in {'malformed','oversized'}:
                    identity=json.loads(body)['id']; outer.committed.add(identity)
                    self.send_response(201); self.end_headers()
                    self.wfile.write(b'{broken' if identity=='malformed' else b'x'*2048); return
                if self.command=='GET' and self.path.endswith('/malformed'):
                    self.send_response(200); self.end_headers(); self.wfile.write(b'{broken'); return
                if self.path.endswith('/commands') and len(outer.calls)==1:
                    self.connection.shutdown(socket.SHUT_RDWR); self.connection.close(); return
                if self.path.endswith('/operations/op'):
                    value={'operation_id':'op','state':'accepted','revision':9007199254740993}
                elif self.path.endswith('/commands'):
                    command=json.loads(body)
                    value={'operation_id':command['operation_id'],'state':'accepted','revision':2,'policy_effect':{'close_for_retention':'retention/closing'}.get(command['kind'],'fence')}
                elif self.path.endswith('/retention'): value={'version':1,'scope':'application_sql_s3','phase':'closed','pin_state':'none','pinned':False,'replay_available':False,'replay_reason':'checking'}
                elif self.path.endswith('/bad'): self.send_response(403); self.end_headers(); self.wfile.write(b'{"error":{"code":"denied","message":"secret-credential"}}'); return
                elif self.path.endswith('/huge'): self.send_response(200); self.end_headers(); self.wfile.write(b'x'*2048); return
                elif self.path.endswith('/redirect'): self.send_response(302); self.send_header('Location',outer.redirect); self.end_headers(); return
                else: value={'experiments':[],'next_cursor':''}
                self.send_response(200); self.send_header('Content-Type','application/json'); self.end_headers(); self.wfile.write(json.dumps(value).encode())
        self.server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True); self.thread.start()
        self.client=Client('http://127.0.0.1:'+str(self.server.server_port),token='private-token',timeout=1,max_response_bytes=1024)
    def tearDown(self):
        self.server.shutdown(); self.server.server_close(); self.thread.join()
    def test_ambiguous_command_exact_replay_and_reconciliation(self):
        command=Command('op','key',1,'update',PolicyPatch(pause_new_admission=True))
        with self.assertRaises(OutcomeUnknown): self.client.command('r',command)
        self.assertEqual(len(self.calls),1)
        receipt=self.client.receipt('r','op')
        self.assertEqual(receipt['revision'],9007199254740993)
        self.client.command('r',command)
        self.assertEqual(self.calls[0][3],self.calls[2][3])
        self.assertEqual(json.loads(self.calls[0][3]),{'operation_id':'op','idempotency_key':'key','expected_revision':1,'kind':'update','payload':{'schema_version':1,'type':'policy.patch','pause_new_admission':True}})
        self.assertTrue(all(x[2]=='Bearer private-token' for x in self.calls))
    def test_url_safety_paging_safe_errors_and_response_bound(self):
        for url in ['http://user:password@127.0.0.1','http://127.0.0.1?token=private-token','http://example.com','https://example.com/#secret']:
            with self.assertRaises(ValueError): Client(url,token='private-token',timeout=1)
        self.client.list(limit=2,cursor='page')
        self.assertEqual(self.calls[-1][1],'/v1/experiments?limit=2&cursor=page')
        with self.assertRaises(APIError) as caught: self.client.inspect('bad')
        self.assertEqual(caught.exception.code,'denied')
        self.assertNotIn('secret',str(caught.exception))
        with self.assertRaises(APIError): self.client.inspect('huge')
    def test_redirect_never_forwards_credentials(self):
        self.redirect=self.client.base_url+'/v1/experiments/target'
        with self.assertRaises(APIError): self.client.inspect('redirect')
        self.assertEqual(len(self.calls),1)
    def test_committed_mutation_with_malformed_or_oversized_success_is_unknown(self):
        for identity in ('malformed','oversized'):
            with self.subTest(identity=identity):
                with self.assertRaises(OutcomeUnknown): self.client.create(identity,{'tokens':0,'micros':0})
                self.assertIn(identity,self.committed)
                self.assertEqual(sum(call[0]=='POST' and json.loads(call[3])['id']==identity for call in self.calls),1)
        for identity,code in [('malformed','invalid_response'),('huge','response_too_large')]:
            with self.assertRaises(APIError) as caught: self.client.inspect(identity)
            self.assertNotIsInstance(caught.exception,OutcomeUnknown)
            self.assertEqual(caught.exception.code,code)
    def test_valid_unicode_identity_and_explicit_null_patch(self):
        self.client.inspect('run café')
        self.assertEqual(self.calls[-1][1],'/v1/experiments/run%20caf%C3%A9')
        with self.assertRaises(ValueError):
            Command('op','key',1,'update',{'schema_version':1,'type':'policy.patch','pause_new_admission':None,'limits':{'per_agent_steps':2}})
    def test_retention_commands_use_frozen_strict_payload_and_status(self):
        self.client.list()  # Lost-reply fixture is covered independently.
        with self.assertRaisesRegex(ValueError,'invalid command kind'):  # There are no evidence pins. The server refuses the kind.
            Command('op','key',1,'pin_evidence',{'version':1})
        for kind,effect in [('close_for_retention','retention/closing')]:
            payload={'version':1}
            command=Command('op','key',1,kind,payload)
            payload['version']=2
            receipt=self.client.command('r',command)
            self.assertEqual(receipt['policy_effect'],effect)
            self.assertEqual(receipt['state'],'accepted')
            sent=json.loads(self.calls[-1][3])
            self.assertEqual(sent['kind'],kind)
            self.assertEqual(sent['payload'],{'version':1})
            self.client.command('r',command)
            self.assertEqual(self.calls[-1][3],self.calls[-2][3])
            for invalid in [None,{}, {'version':True},{'version':2},{'version':1,'days':90}]:
                with self.assertRaises(ValueError): Command('bad','bad',1,kind,invalid)
        status=self.client.retention('run café')
        self.assertEqual(self.calls[-1][1],'/v1/experiments/run%20caf%C3%A9/retention')
        self.assertEqual(status['pin_state'],'none')
        self.assertFalse(status['pinned'])

    def test_policy_strict_and_frozen_bytes(self):
        with self.assertRaises(ValueError): PolicyPatch()
        with self.assertRaises(ValueError): PolicyPatch(limits={'tokens':2})
        with self.assertRaises(ValueError): PolicyPatch(agent={'id':'a','recipients':None})
        patch={'schema_version':1,'type':'policy.patch','pause_new_admission':True}
        command=Command('op','key',1,'update',patch); patch['pause_new_admission']=False
        self.client.list(); self.client.command('r',command)
        self.assertTrue(json.loads(self.calls[-1][3])['payload']['pause_new_admission'])

    def test_journal_metadata_view_is_explicit_and_content_routes_stay_exact(self):
        self.client.decisions('r','a',limit=12)
        self.assertEqual(self.calls[-1][1],'/v1/experiments/r/agents/a/decisions?limit=12&view=metadata')
        self.client.actions('r','a',limit=12)
        self.assertEqual(self.calls[-1][1],'/v1/experiments/r/agents/a/actions?limit=12&view=metadata')
        self.client.decision('r','a','d')
        self.assertEqual(self.calls[-1][1],'/v1/experiments/r/agents/a/decisions/d')

if __name__=='__main__': unittest.main()

class RuntimeGrantTests(unittest.TestCase):
    def test_gateway_grants(self):
        patch=PolicyPatch(agent={'id':'a','gateway_targets':['model'],'gateway_uses':1})
        self.assertEqual(patch.to_dict()['agent']['gateway_uses'],1)
        for invalid in (-1,1001,True):
            with self.assertRaises(ValueError): PolicyPatch(agent={'id':'a','gateway_uses':invalid})
