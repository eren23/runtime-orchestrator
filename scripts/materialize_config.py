"""Owner-only delivery from enumerated secret/observation slots; no network."""
import datetime,os,pathlib,re
from scripts.deployment_packet import encode

def materialize(templates,values,destination,source,ops,binding,expires):
 needed=set()
 def walk(value,substitute=False):
  if isinstance(value,dict):return {key:walk(v,substitute) for key,v in value.items()}
  if isinstance(value,list):return [walk(v,substitute) for v in value]
  if isinstance(value,str) and value.startswith('$'):
   if not value.startswith(('$secret:','$observed:','$protected:')):raise ValueError('unsupported materialization slot')
   needed.add(value);return values[value] if substitute else value
  return value
 walk(templates)
 if set(values)!=needed or not re.fullmatch('[a-f0-9]{40}',source) or not re.fullmatch('[a-f0-9]{40}',ops) or not binding:raise ValueError('materialization identity/slot mismatch')
 result=walk(templates,True)
 # This repository has no calibration chain. A calibration delivery has no authority here.
 if any('calibration-native.json' in files or 'calibration-hosts.json' in files or isinstance(files.get('runtime.json'),dict) and 'Purpose' in files['runtime.json'] for delivery in (templates,result) for files in delivery.values()):raise ValueError('calibration materialization is not supported')
 destination=pathlib.Path(destination);destination.mkdir(mode=0o700)
 records={}
 for role,files in result.items():
  if not re.fullmatch('[a-z][a-z0-9-]{0,31}',role) or len(files)>16:raise ValueError('role delivery bound')
  directory=destination/role;directory.mkdir(mode=0o700);hashes={}
  for name,value in files.items():
   if not re.fullmatch('[a-z][a-z0-9.-]{0,63}',name) or name=='deployment.json':raise ValueError('delivery path')
   raw=encode(value) if name.endswith('.json') else value.encode()
   if len(raw)>262144 or b'$secret:' in raw or b'$observed:' in raw or b'$protected:' in raw:raise ValueError('unresolved/bounded delivery')
   fd=os.open(directory/name,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
   with os.fdopen(fd,'wb') as out:out.write(raw)
   import hashlib
   hashes[name]=hashlib.sha256(raw).hexdigest()
  records[role]={'Version':1,'Source':source,'Ops':ops,'Binding':binding,'ExpiresAt':datetime.datetime.fromtimestamp(expires,datetime.timezone.utc).isoformat().replace('+00:00','Z'),'Files':hashes}
  fd=os.open(directory/'deployment.json',os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
  with os.fdopen(fd,'wb') as out:out.write(encode(records[role]))
 return records
