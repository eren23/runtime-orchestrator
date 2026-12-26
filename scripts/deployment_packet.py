"""Canonical JSON, protected record and committed file helpers. No deployment.

They do not authenticate or prepare a packet.
"""
import hashlib, json, os, re
from scripts import source_manifest

MAX_JSON=262144
def encode(value):return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def load(path,protected=False):
 with open(path,'rb') as f:
  st=os.fstat(f.fileno())
  import stat
  if not stat.S_ISREG(st.st_mode) or st.st_size>MAX_JSON or protected and st.st_mode&0o077:raise ValueError('unsafe protected record')
  raw=f.read(MAX_JSON+1)
 if len(raw)>MAX_JSON:raise ValueError('record bound')
 return json.loads(raw)
def committed(root,inventory,path):
 records={x['path']:x for x in inventory['files']}
 if path not in records:raise ValueError('unlisted committed input: '+path)
 record=records[path];raw=source_manifest.git(root,'cat-file','blob',record['blob'])
 if len(raw)!=record['bytes'] or hashlib.sha256(raw).hexdigest()!=record['sha256']:raise ValueError('committed bytes mismatch')
 return raw

def acquisition_inventory(records):
 if not isinstance(records,list) or not 1<=len(records)<=2048:raise ValueError('finite acquisition closure missing')
 total=0;seen=set()
 for x in records:
  if not isinstance(x,dict) or set(x)!={'name','url','bytes','algorithm','digest','platform','dependencies'}:raise ValueError('acquisition fields')
  if not isinstance(x['name'],str) or x['name'] in seen or not x['name'] or len(x['name'])>128:raise ValueError('duplicate acquisition')
  seen.add(x['name']);algorithm=x['algorithm']
  if algorithm not in ('sha256','sha512') or not isinstance(x['digest'],str) or not re.fullmatch('[0-9a-f]{'+str(64 if algorithm=='sha256' else 128)+'}',x['digest']):raise ValueError('acquisition digest')
  from urllib.parse import urlsplit
  u=urlsplit(x['url'])
  if u.scheme!='https' or not u.hostname or u.username or u.password or u.fragment:raise ValueError('acquisition origin')
  if type(x['bytes']) is not int or not 0<x['bytes']<=4*1024**3 or x['platform'] not in ('linux/amd64','source'):raise ValueError('acquisition bytes/platform unresolved')
  if not isinstance(x['dependencies'],list) or len(x['dependencies'])>2048:raise ValueError('dependency closure')
  total+=x['bytes']
 if total>16*1024**3 or any(set(x['dependencies'])-seen for x in records):raise ValueError('acquisition closure/bound')
 return total
