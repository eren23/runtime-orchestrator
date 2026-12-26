#!/usr/bin/env python3
"""Verify already acquired inputs, exact inventory/size/digest. No downloader."""
import hashlib,json,os,pathlib,stat,sys
sys.path.insert(0,str(__import__('pathlib').Path(__file__).resolve().parent.parent))

def verify_inventory(records,paths):
 from scripts.deployment_packet import acquisition_inventory
 acquisition_inventory(records)
 if set(paths)!={x['name'] for x in records}:raise ValueError('acquisition file set differs')
 result=[]
 for record in records:
  path=pathlib.Path(paths[record['name']])
  if path.is_symlink():raise ValueError('acquisition link refused')
  with path.open('rb') as f:
   st=os.fstat(f.fileno())
   if not stat.S_ISREG(st.st_mode) or st.st_size!=record['bytes']:raise ValueError('acquisition byte bound')
   h=hashlib.new(record['algorithm']);remaining=record['bytes']
   while remaining:
    chunk=f.read(min(65536,remaining))
    if not chunk:raise ValueError('short acquisition')
    h.update(chunk);remaining-=len(chunk)
   if f.read(1) or h.hexdigest()!=record['digest']:raise ValueError('acquisition digest mismatch')
  result.append(dict(record))
 return result

def main():
 if len(sys.argv)==3:
  # Legacy smoke verifier remains read-only, now resolving immutable committed
  # pins instead of whatever bytes happen to be in the caller checkout.
  from scripts import source_manifest
  from scripts.deployment_packet import committed
  inventory=source_manifest.manifest();pins=json.loads(committed(source_manifest.ROOT,inventory,'deploy/pins.json'));kind,path=sys.argv[1:];pin=pins[kind]
  field,algorithm=('binary_sha256','sha256') if kind=='k3s' else ('manifest_sha256','sha256') if kind=='agent_sandbox' else ('sha512','sha512') if 'sha512' in pin else ('sha256','sha256')
  size=pin.get('binary_bytes' if kind=='k3s' else 'manifest_bytes' if kind=='agent_sandbox' else 'bytes')
  record={'name':kind,'url':pin.get('url',pin.get('binary_url',pin.get('manifest_url'))),'bytes':size,'algorithm':algorithm,'digest':pin[field],'platform':'linux/amd64','dependencies':[]}
  result=verify_inventory([record],{kind:path});print(json.dumps({'source_commit':inventory['commit'],'verified_inputs':result,'qualification':False}));return
 if len(sys.argv)!=4:raise ValueError('usage: verify_acquisition INVENTORY_JSON FILE_MAP_JSON OUTPUT_JSON')
 from scripts.deployment_packet import load,encode
 records=load(sys.argv[1]);paths=load(sys.argv[2]);result=verify_inventory(records,paths)
 with open(sys.argv[3],'xb') as out:os.chmod(sys.argv[3],0o600);out.write(encode({'verified_inputs':result,'qualification':False}))
if __name__=='__main__':
 try:main()
 except (ValueError,OSError,KeyError,TypeError):raise SystemExit('acquisition refused; no download/install performed')
