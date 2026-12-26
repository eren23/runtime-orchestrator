import json,pathlib,tempfile,unittest
class MaterializeScenario(unittest.TestCase):
 def test_only_enumerated_values_are_delivered_and_hashed(self):
  from scripts import materialize_config as module
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);templates={'api':{'runtime.json':{'Gateways':[],'Pools':['$observed:pool']},'recovery.json':'$protected:recovery'}};values={'$observed:pool':'exact-pool','$protected:recovery':{'activation':{'deployment':'held'}}}
   output=root/'out';result=module.materialize(templates,values,output,'a'*40,'b'*40,'build-1',4102444800)
   raw=(output/'api/runtime.json').read_bytes();self.assertIn(b'exact-pool',raw);self.assertEqual((output/'api/runtime.json').stat().st_mode&0o777,0o600)
   import hashlib
   self.assertEqual(result['api']['Files']['runtime.json'],hashlib.sha256(raw).hexdigest());self.assertEqual(json.loads((output/'api/deployment.json').read_bytes()),result['api'])
   with self.assertRaises(ValueError):module.materialize(templates,{**values,'unlisted':'value'},root/'bad','a'*40,'b'*40,'build-1',4102444800)
 def test_calibration_delivery_is_refused(self):
  from scripts import materialize_config as module
  for files in ({'runtime.json':{'Purpose':'calibration-v1'}},{'calibration-native.json':{}},{'calibration-hosts.json':'$protected:hosts'}):
   with self.subTest(files=sorted(files)),tempfile.TemporaryDirectory() as d,self.assertRaisesRegex(ValueError,'^calibration materialization is not supported$'):
    values={'$protected:hosts':{}} if 'calibration-hosts.json' in files else {}
    module.materialize({'execution':files},values,pathlib.Path(d)/'out','a'*40,'b'*40,'build-1',4102444800)
