"""Bounded disposable CPU smoke program; invoked only inside authorized sandbox."""
import base64,json,sys
raw=sys.stdin.buffer.read(262145)
if len(raw)>262144:raise SystemExit(2)
json.loads(raw)
print(json.dumps({'Output':{'State':None,'Actions':[]},'State':base64.b64encode(b'{"smoke":"ok"}').decode(),'Messages':[]}))
