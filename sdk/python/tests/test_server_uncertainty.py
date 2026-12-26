import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from runtime_orchestrator import APIError, Client, Command, OutcomeUnknown

class ServerUncertaintyTests(unittest.TestCase):
    def test_committed_5xx_exact_replay_receipt_and_controls(self):
        calls=[]; committed={}; statuses=[503,502,504]
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_POST(self):
                body=self.rfile.read(int(self.headers['Content-Length'])); calls.append(body)
                command=json.loads(body); op=command['operation_id']
                if op=='denied': status=403; value={'error':{'code':'denied'}}
                else:
                    committed.setdefault(op,body)
                    if committed[op]!=body: raise AssertionError('identity bytes changed')
                    status=statuses.pop(0) if statuses else 202
                    value={'operation_id':op,'revision':2,'state':'accepted','policy_effect':'fence'}
                self.send_response(status); self.end_headers(); self.wfile.write(json.dumps(value).encode())
            def do_GET(self):
                if self.path.endswith('/operations/stable'):
                    status=200; value={'operation_id':'stable','revision':2,'state':'accepted'}
                else: status=503; value={'error':{'code':'unavailable','message':'CREDENTIAL-SHOULD-NOT-LEAK'}}
                self.send_response(status); self.end_headers(); self.wfile.write(json.dumps(value).encode())
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            client=Client('http://127.0.0.1:'+str(server.server_port),token='synthetic',timeout=1)
            command=Command('stable','same-key',1,'cancel')
            for status in (503,502,504):
                with self.assertRaises(OutcomeUnknown) as caught: client.command('r',command)
                self.assertNotIn('CREDENTIAL',str(caught.exception))
            self.assertEqual(client.receipt('r','stable')['operation_id'],'stable')
            client.command('r',command)
            self.assertEqual(calls,[command.body]*4);self.assertEqual(len(committed),1)
            with self.assertRaises(APIError) as caught:client.command('r',Command('denied','denied',1,'cancel'))
            self.assertNotIsInstance(caught.exception,OutcomeUnknown);self.assertEqual(caught.exception.status,403)
            with self.assertRaises(APIError) as caught:client.inspect('r')
            self.assertNotIsInstance(caught.exception,OutcomeUnknown);self.assertEqual(caught.exception.status,503)
        finally:server.shutdown();server.server_close();thread.join()
