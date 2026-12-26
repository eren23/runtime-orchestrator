import base64
import hashlib
import json
import unittest
from runtime_orchestrator import Client
from runtime_orchestrator.inputs import InputUpload


class InputTests(unittest.TestCase):
    def test_frozen_upload_preserves_bytes_and_replay_identity(self):
        content = b' \n{"n":9007199254740993,"u":"\xcf\x80"}\n'
        upload = InputUpload('op', 'key', 1, content, 'text/plain')
        body = json.loads(upload.body)
        self.assertEqual(base64.b64decode(body['content']), content)
        self.assertEqual(body['sha256'], hashlib.sha256(content).hexdigest())
        self.assertEqual(body['size'], len(content))
        with self.assertRaises((AttributeError, TypeError)):
            upload.body = b'changed'
        for content in (b'x' * 65537, 'not bytes'):
            with self.assertRaises(ValueError):
                InputUpload('op', 'key', 1, content, 'text/plain')

    def test_upload_poll_and_grant_use_scoped_routes(self):
        client = Client('http://127.0.0.1', token='operator-only', timeout=1)
        calls = []
        client._request = lambda *args: calls.append(args) or {'publication': 'pending'}
        upload = InputUpload('op', 'key', 1, b'abc', 'text/plain')
        client.upload_input('r', upload)
        client.upload_input('r', upload)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[0], ('POST', '/v1/experiments/r/artifacts', upload.body))
        self.assertEqual(client.input_status('r', 'op'), {'publication': 'pending'})
        self.assertEqual(calls[-1], ('GET', '/v1/experiments/r/input-ingests/op'))
        ref = {'version':1, 'artifact_id':'input-x', 'sha256':hashlib.sha256(b'abc').hexdigest(), 'size':3, 'media_type':'text/plain'}
        client.grant_input('r', 'grant', 'grant', 1, 'a', ref, allow=True)
        self.assertEqual(calls[-1][1], '/v1/experiments/r/artifact-read-grants')
        self.assertEqual(calls[-1][2]['ref'], ref)
        self.assertNotIn('uploader', calls[-1][2])
