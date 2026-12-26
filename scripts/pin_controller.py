#!/usr/bin/env python3
"""Verify acquired core manifest and replace its exact controller tag with pin."""
import hashlib,json,os,pathlib,sys
p=json.loads((pathlib.Path(__file__).resolve().parent.parent/'deploy/pins.json').read_text())['agent_sandbox']
data=pathlib.Path(sys.argv[1]).read_bytes()
if hashlib.sha256(data).hexdigest()!=p['manifest_sha256']:raise SystemExit('core manifest checksum mismatch')
tag=b'registry.k8s.io/agent-sandbox/agent-sandbox-controller:v1.0.8'
if tag not in data:raise SystemExit('expected controller reference absent')
data=data.replace(tag,p['controller_image'].encode())
fd=os.open(sys.argv[2],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
with os.fdopen(fd,'wb') as f:f.write(data)
print(json.dumps({'derived_manifest_sha256':hashlib.sha256(data).hexdigest(),'controller_image':p['controller_image'],'not_deployed':True}))
