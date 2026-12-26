#!/usr/bin/env python3
"""Exact committed source inventory; optional verified local archive. Never uploads/builds."""
import argparse, contextlib, hashlib, io, json, pathlib, subprocess, tarfile, tempfile, os
MAX_FILES=2048
MAX_FILE_BYTES=8*1024*1024
MAX_TOTAL_BYTES=32*1024*1024
ROOT=pathlib.Path(__file__).resolve().parent.parent

def git(root,*args,cap=MAX_FILE_BYTES):
 with tempfile.TemporaryFile() as err:
  p=subprocess.Popen(['git',*args],cwd=root,stdout=subprocess.PIPE,stderr=err)
  try:
   data=p.stdout.read(cap+1)
   if len(data)>cap:p.kill();raise ValueError('git output bound exceeded')
   if p.wait(timeout=10):raise ValueError('invalid committed source')
   return data
  finally:
   if p.poll() is None:p.kill()
   p.wait();p.stdout.close()

def commit_time(root,commit):
 """The committer time of the commit in seconds, as text. The builds use it as their fixed time of creation (SOURCE_DATE_EPOCH)."""
 value=git(root,'show','-s','--format=%ct','--end-of-options',commit,cap=32).decode().strip()
 if not value.isdigit():raise ValueError('invalid committed source')
 return value

@contextlib.contextmanager
def _blobs(root):
 """One `git cat-file --batch` process serves one pass. read(blob) returns the committed bytes of one blob."""
 p=subprocess.Popen(['git','cat-file','--batch'],cwd=root,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
 def read(blob):
  # One request at a time: read the full answer before the next request, so neither pipe fills up and blocks.
  # os.write sends the short line (less than PIPE_BUF) in one write, so close() has no buffered data to flush into a dead pipe.
  try:os.write(p.stdin.fileno(),blob.encode()+b'\n')
  except BrokenPipeError:raise ValueError('invalid committed source')
  line=p.stdout.readline(128);parts=line[:-1].split(b' ')
  if not line.endswith(b'\n') or len(parts)!=3 or parts[0]!=blob.encode() or parts[1]!=b'blob' or not parts[2].isdigit():raise ValueError('invalid committed source')
  size=int(parts[2])
  if size>MAX_FILE_BYTES:p.kill();raise ValueError('git output bound exceeded')
  data=p.stdout.read(size+1)
  if len(data)!=size+1 or data[-1:]!=b'\n':raise ValueError('invalid committed source')
  return data[:-1]
 try:
  yield read
  p.stdin.close()
  if p.wait(timeout=10):raise ValueError('invalid committed source')
 finally:
  if p.poll() is None:p.kill()
  p.wait();p.stdin.close();p.stdout.close()

def allowed(path,kind="source",legacy=False):
 parts=pathlib.PurePosixPath(path).parts
 if not parts or path.startswith('/') or any(x in ('..','.git','.work','node_modules','dist','__pycache__') for x in parts):return False
 if any(x.startswith('.env') or x.endswith(('.env','.pem','.key','.p12','.pfx')) or x.lower() in ('credentials','secrets.json') for x in parts):raise ValueError('credential-like tracked source refused')
 if legacy:return path in ('go.mod','go.sum','.dockerignore') or path.startswith(('cmd/','internal/','console/','deploy/'))
 if kind not in ('source','ops'):raise ValueError('unknown inventory kind')
 if kind=='ops':return path.startswith(('scripts/','deploy/','docs/','sdk/','applications/','evaluators/','examples/'))
 return path in ('go.mod','go.sum','.dockerignore','Makefile') or path.startswith(('cmd/','internal/','console/','deploy/','scripts/','sdk/','applications/','evaluators/','examples/'))

def manifest(root=ROOT,revision='HEAD',kind='source',version=2):
 if version not in (1,2) or version==1 and kind!='source':raise ValueError('unsupported inventory version')
 commit=git(root,'rev-parse','--verify',revision+'^{commit}',cap=128).decode().strip()
 files=[];total=0
 entries=git(root,'ls-tree','-rz','--full-tree',commit,cap=1024*1024).split(b'\0')
 with _blobs(root) as read:
  for entry in entries:
   if not entry:continue
   meta,raw=entry.split(b'\t',1);path=raw.decode('utf-8');mode,object_kind,blob=meta.decode().split()
   if not allowed(path,kind,version==1):continue
   if mode not in ('100644','100755') or object_kind!='blob':raise ValueError('only committed regular files allowed')
   content=read(blob);total+=len(content)
   if total>MAX_TOTAL_BYTES or len(files)>=MAX_FILES:raise ValueError('source inventory bound exceeded')
   files.append({'path':path,'mode':mode,'blob':blob,'bytes':len(content),'sha256':hashlib.sha256(content).hexdigest()})
 result={'version':version,'commit':commit,'recipe':'deploy/source.Dockerfile','build_engine':'buildkit-v0.34.1-linux-amd64','architecture':'linux/amd64','targets':['control','smoke-runner'],'private_source_upload_authorized':False,'image_digests_resolved':False,'files':files}
 if version==2:result['kind']=kind
 return result

def export(root,inventory,destination):
 # Reconstruct and compare independently; caller cannot smuggle added paths/digests.
 if inventory!=manifest(root,inventory['commit'],inventory.get('kind','source'),inventory.get('version',1)):raise ValueError('manifest mismatch')
 destination=pathlib.Path(destination)
 try:
  fd=os.open(destination,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
  with os.fdopen(fd,'wb') as out,_blobs(root) as read:
   with tarfile.open(fileobj=out,mode='w') as tar:
    for f in inventory['files']:
     content=read(f['blob']);info=tarfile.TarInfo(f['path']);info.size=len(content);info.mode=int(f['mode'],8)&0o777;info.mtime=0
     tar.addfile(info,io.BytesIO(content))
 except FileExistsError:raise
 except BaseException:
  destination.unlink(missing_ok=True);raise

 try:
  with tarfile.open(destination,'r:') as tar:
   members=tar.getmembers()
   if [x.name for x in members]!=[f['path'] for f in inventory['files']]:raise ValueError('archive inventory mismatch')
   for member,f in zip(members,inventory['files']):
    if not member.isfile() or member.size!=f['bytes'] or member.mode!=(int(f['mode'],8)&0o777) or hashlib.sha256(tar.extractfile(member).read(MAX_FILE_BYTES+1)).hexdigest()!=f['sha256']:raise ValueError('archive bytes mismatch')
  h=hashlib.sha256()
  with destination.open('rb') as src:
   while chunk:=src.read(65536):h.update(chunk)
  return h.hexdigest()
 except BaseException:
  destination.unlink(missing_ok=True);raise

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--revision',default='HEAD');p.add_argument('--archive',type=pathlib.Path);p.add_argument('--kind',choices=('source','ops'),default='source');p.add_argument('--version',type=int,choices=(1,2),default=2);a=p.parse_args()
 try:
  result=manifest(ROOT,a.revision,a.kind,a.version)
  if a.archive:result['archive_sha256']=export(ROOT,result,a.archive)
  print(json.dumps(result,indent=2))
 except (ValueError,OSError):p.exit(1,'source inventory/export refused\n')
if __name__=='__main__':main()
