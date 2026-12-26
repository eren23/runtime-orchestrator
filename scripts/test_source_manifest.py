import contextlib, hashlib, importlib.util, io, pathlib, random, signal, subprocess, tarfile, tempfile, unittest
from unittest.mock import patch
spec=importlib.util.spec_from_file_location('source_manifest',pathlib.Path(__file__).with_name('source_manifest.py'));m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class SourceTests(unittest.TestCase):
 def test_committed_bytes_and_export_reject_links_secrets(self):
  with tempfile.TemporaryDirectory() as d:
   r=pathlib.Path(d);subprocess.run(['git','init','-q',d],check=True);(r/'cmd').mkdir();(r/'cmd/a.go').write_text('committed')
   for args in [['add','.'],['-c','user.name=test','-c','user.email=t@t','commit','-qm','initial']]:subprocess.run(['git',*args],cwd=r,check=True)
   (r/'cmd/a.go').write_text('dirty');(r/'cmd/private.env').write_text('secret')
   result=m.manifest(r,'HEAD');self.assertEqual(result['files'][0]['bytes'],9);self.assertEqual(result['files'][0]['path'],'cmd/a.go')
   legacy=m.manifest(r,'HEAD',version=1);self.assertNotIn('kind',legacy);m.export(r,legacy,r/'legacy.tar')
   archive=r/'local.tar';m.export(r,result,archive);self.assertTrue(archive.exists());self.assertEqual(archive.stat().st_mode&0o777,0o600)
   tampered=dict(result);tampered['files']=[]
   with self.assertRaises(ValueError):m.export(r,tampered,r/'bad.tar')
   self.assertFalse((r/'bad.tar').exists())
   (r/'cmd/private.env').unlink();(r/'cmd/link').symlink_to('/etc/passwd');subprocess.run(['git','add','.'],cwd=r,check=True);subprocess.run(['git','-c','user.name=t','-c','user.email=t@t','commit','-qm','unsafe'],cwd=r,check=True)
   with self.assertRaises(ValueError):m.manifest(r,'HEAD')
   (r/'cmd/link').unlink();(r/'cmd/private.env').write_text('secret');subprocess.run(['git','add','.'],cwd=r,check=True);subprocess.run(['git','-c','user.name=t','-c','user.email=t@t','commit','-qm','credential'],cwd=r,check=True)
   with self.assertRaises(ValueError):m.manifest(r,'HEAD')
 def test_committed_reads_the_listed_blob_and_refuses_a_mismatch(self):
  from scripts.deployment_packet import committed
  with tempfile.TemporaryDirectory() as d:
   r=pathlib.Path(d);commit(r,{'cmd/a.go':b'committed'});(r/'cmd/a.go').write_text('dirty')
   inventory=m.manifest(r,'HEAD');self.assertEqual(committed(r,inventory,'cmd/a.go'),b'committed')
   with self.assertRaises(ValueError):committed(r,inventory,'cmd/absent.go')
   bad={**inventory,'files':[{**inventory['files'][0],'sha256':'0'*64}]}
   with self.assertRaises(ValueError):committed(r,bad,'cmd/a.go')
 def test_commit_time_reads_one_commit_and_takes_no_option(self):
  with tempfile.TemporaryDirectory() as d:
   r=pathlib.Path(d);subprocess.run(['git','init','-q',d],check=True);(r/'a').write_text('a');subprocess.run(['git','add','.'],cwd=r,check=True)
   subprocess.run(['git','-c','user.name=t','-c','user.email=t@t','commit','-qm','fixture'],cwd=r,check=True,env={**__import__('os').environ,'GIT_COMMITTER_DATE':'1700000000 +0000'})
   self.assertEqual(m.commit_time(r,'HEAD'),'1700000000')
   # A value that starts with a dash is not an option of git: it writes no file.
   with self.assertRaises(ValueError):m.commit_time(r,'--output='+str(r/'written'))
   self.assertFalse((r/'written').exists())
   with self.assertRaises(ValueError):m.commit_time(r,'no-such-commit')

def git(root,*args,data=None):return subprocess.run(['git',*args],cwd=root,input=data,check=True,capture_output=True).stdout

def commit(root,files,executable=(),links=()):
 """Commit the regular files ({path: bytes}; mode 755 for the executable paths) and links to /etc/passwd. Return the commit."""
 if not (root/'.git').exists():git(root,'init','-q')
 for path,data in files.items():
  p=root/path;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data);p.chmod(0o755 if path in executable else 0o644)
 for path in links:(root/path).symlink_to('/etc/passwd')
 git(root,'add','-A');git(root,'-c','user.name=t','-c','user.email=t@t','commit','-qm','fixture')
 return git(root,'rev-parse','HEAD').decode().strip()

def reference(root,revision,kind='source',version=2):
 """Independent witness: the inventory files, with one `git cat-file blob` process for each file."""
 files=[]
 for entry in git(root,'ls-tree','-rz','--full-tree',revision).split(b'\0'):
  if not entry:continue
  meta,path=entry.split(b'\t',1);mode,_,blob=meta.decode().split();path=path.decode()
  if m.allowed(path,kind,version==1):
   data=git(root,'cat-file','blob',blob);files.append({'path':path,'mode':mode,'blob':blob,'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()})
 return files

def old_archive(root,files):
 """Independent witness: the SHA-256 of the archive built the old way, with one `git cat-file blob` process for each file."""
 out=io.BytesIO()
 with tarfile.open(fileobj=out,mode='w') as tar:
  for f in files:
   data=git(root,'cat-file','blob',f['blob']);info=tarfile.TarInfo(f['path']);info.size=len(data);info.mode=int(f['mode'],8)&0o777;info.mtime=0
   tar.addfile(info,io.BytesIO(data))
 return hashlib.sha256(out.getvalue()).hexdigest()

def header(root,revision,path):
 oid=git(root,'rev-parse',revision+':'+path).decode().strip();return '%s blob %d\n'%(oid,int(git(root,'cat-file','-s',oid)))

def loose(root,revision,path):
 oid=git(root,'rev-parse',revision+':'+path).decode().strip();return root/'.git/objects'/oid[:2]/oid[2:]

def crafted(root,target):
 """Commit a tree whose entry cmd/x.go has mode 100644 but points at the object `target`. Only `hash-object --literally` writes such a tree; git fsck rejects it."""
 def tree(mode,name,oid):return git(root,'hash-object','-t','tree','--literally','-w','--stdin',data=mode+b' '+name+b'\0'+bytes.fromhex(oid)).decode().strip()
 return git(root,'-c','user.name=t','-c','user.email=t@t','commit-tree',tree(b'40000',b'cmd',tree(b'100644',b'x.go',target)),'-m','crafted').decode().strip()

class Consumed:
 """Proxy for a process stdout. It counts the bytes that the code under test reads."""
 def __init__(self,stream):self.stream=stream;self.count=0
 def __getattr__(self,name):return getattr(self.stream,name)
 def read(self,*args):data=self.stream.read(*args);self.count+=len(data);return data
 def readline(self,*args):data=self.stream.readline(*args);self.count+=len(data);return data

@contextlib.contextmanager
def spawned():
 """Counting wrapper around subprocess.Popen. It yields the list of started processes."""
 started=[];real=subprocess.Popen
 def popen(*args,**kwargs):
  p=real(*args,**kwargs);p.stdout=Consumed(p.stdout);started.append(p);return p
 with patch('subprocess.Popen',side_effect=popen):yield started

class BatchReaderScenario(unittest.TestCase):
 """Intent: one `git cat-file --batch` process for each pass gives the same bytes, bounds and refusals as one process for each file."""
 def processes(self,started,limit):
  """At most `limit` processes. No process continues to run, and all pipes are closed."""
  self.assertLessEqual(len(started),limit,'%d processes, first: %s'%(len(started),[p.args[1] for p in started][:5]))
  for p in started:
   self.assertIsNotNone(p.returncode);self.assertTrue(p.stdout.closed)
   if p.stdin:self.assertTrue(p.stdin.closed)

 def refuses(self,case,call,message,limit,archive=None,over=None):
  """The exact message, no archive, at most `limit` processes. For an over-cap blob: the last reader read only the header `over` and was killed."""
  with spawned() as started:
   try:call();outcome='no refusal'
   except ValueError as error:outcome=str(error)
  with self.subTest(case,part='message'):
   self.assertEqual(outcome,message)
   if archive:self.assertFalse(archive.exists(),'archive left')
  with self.subTest(case,part='processes'):
   self.processes(started,limit)
   if over:
    readers=[p for p in started if p.args[1:3]==['cat-file','--batch']];self.assertTrue(readers,'no batch reader')
    self.assertEqual(readers[-1].returncode,-signal.SIGKILL);self.assertEqual(readers[-1].stdout.count,len(over))

 def test_bytes_equal_per_file_reference_for_nested_paths_both_modes_empty_and_large_files(self):
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);large=random.Random(0).randbytes(300*1024)
   head=commit(root,{'go.mod':b'module fixture\n','cmd/tool/main.go':b'package main\n','internal/a/b/c/deep.go':b'package c\n','deploy/empty':b'',
    'deploy/bin/run.sh':b'#!/bin/sh\n','deploy/large.bin':large,'docs/guide.md':b'# ops\n','scripts/tool.py':b'print(1)\n','README.md':b'not inventoried\n'},
    executable=('deploy/bin/run.sh','scripts/tool.py'))
   for kind,version in (('source',2),('ops',2),('source',1)):
    with self.subTest(kind=kind,version=version):
     inventory=m.manifest(root,'HEAD',kind,version);files=reference(root,head,kind,version)
     self.assertEqual({f['mode'] for f in files},{'100644','100755'});self.assertLessEqual({0,len(large)},{f['bytes'] for f in files})
     self.assertEqual(inventory['commit'],head);self.assertEqual(inventory['files'],files)
     archive=root/('%s-%d.tar'%(kind,version));digest=m.export(root,inventory,archive)
     self.assertEqual(digest,old_archive(root,files));self.assertEqual(hashlib.sha256(archive.read_bytes()).hexdigest(),digest)

 def test_real_repository_head_bytes_equal_per_file_reference(self):
  head=git(m.ROOT,'rev-parse','HEAD').decode().strip()
  for kind in ('source','ops'):
   with self.subTest(kind=kind):
    inventory=m.manifest(m.ROOT,'HEAD',kind);self.assertEqual(inventory['commit'],head);self.assertEqual(inventory['files'],reference(m.ROOT,head,kind))

 def test_one_batch_reader_for_each_pass_whatever_the_file_count(self):
  with tempfile.TemporaryDirectory() as d:
   small=pathlib.Path(d)/'small';small.mkdir();commit(small,{'cmd/c.go':b'c','deploy/a':b'a','deploy/b':b'b'})
   for root in (small,m.ROOT):
    for kind in ('source','ops'):
     with self.subTest(root=str(root),kind=kind):
      with spawned() as started:inventory=m.manifest(root,'HEAD',kind)
      self.processes(started,3)
      with spawned() as started:m.export(root,inventory,pathlib.Path(d)/('%s-%s.tar'%(root.name,kind)))
      self.processes(started,4)

 def refuses_both(self,case,root,revision,message,over=None):
  self.refuses(case+' / manifest',lambda:m.manifest(root,revision),message,3,over=over)
  archive=pathlib.Path(tempfile.mkdtemp(dir=root))/'refused.tar'
  self.refuses(case+' / export',lambda:m.export(root,{'commit':revision,'kind':'source','version':2},archive),message,4,archive=archive,over=over)

 def test_refusals_keep_exact_messages_leave_no_archive_and_kill_the_reader(self):
  with tempfile.TemporaryDirectory() as d:
   d=pathlib.Path(d)
   def repo(name,files=None,links=()):
    root=d/name;root.mkdir();return root,commit(root,{'cmd/a.go':b'a'*10,'cmd/b.go':b'b'*10,**(files or {})},links=links)
   # The old git() binds cap=MAX_FILE_BYTES when it is defined, so a patch cannot lower it: the over-cap blob is real.
   over=repo('over',{'cmd/0.bin':b'x'*(m.MAX_FILE_BYTES+1)})
   self.refuses_both('over-cap blob, real bound (MAX_FILE_BYTES + 1 bytes)',*over,'git output bound exceeded',over=header(*over,'cmd/0.bin'))
   # manifest() reads MAX_TOTAL_BYTES and MAX_FILES when it runs, so these patches reach the old code and the new code.
   bounds=repo('bounds',{'cmd/c.go':b'c'*10})
   with patch.object(m,'MAX_TOTAL_BYTES',20):self.refuses_both('total bound patched low (MAX_TOTAL_BYTES 20, third file)',*bounds,'source inventory bound exceeded')
   with patch.object(m,'MAX_FILES',2):self.refuses_both('count bound patched low (MAX_FILES 2, third file)',*bounds,'source inventory bound exceeded')
   missing=repo('missing',{'cmd/c.go':b'missing blob'});self.assertTrue(loose(*missing,'cmd/c.go').is_file(),'loose object precondition');loose(*missing,'cmd/c.go').unlink()
   self.refuses_both('missing blob object',*missing,'invalid committed source')
   self.refuses_both('symlink',*repo('link',links=('cmd/link',)),'only committed regular files allowed')
   self.refuses_both('credential-like path',*repo('secret',{'cmd/private.env':b'secret'}),'credential-like tracked source refused')
   # Faults after the re-manifest in export(): the archive reader meets them itself.
   def after_manifest(fault):
    real=m.manifest
    def manifest(*args):
     result=real(*args);fault();return result
    return patch.object(m,'manifest',side_effect=manifest)
   late=repo('late',{'cmd/c.go':b'late missing blob'});root,revision=late;inventory=m.manifest(*late);archive=root/'late.tar'
   self.assertTrue(loose(*late,'cmd/c.go').is_file(),'loose object precondition')
   with after_manifest(loose(*late,'cmd/c.go').unlink):
    self.refuses('missing blob object after the re-manifest, part of the archive written / export',lambda:m.export(root,inventory,archive),'invalid committed source',4,archive=archive)
   swap=repo('swap',{'cmd/0.go':b'0'*10});root,revision=swap;inventory=m.manifest(*swap);archive=root/'swap.tar'
   big=git(root,'hash-object','-w','--stdin',data=b'x'*(m.MAX_FILE_BYTES+1)).decode().strip();small=loose(*swap,'cmd/0.go')
   def substitute():small.unlink();small.write_bytes((root/'.git/objects'/big[:2]/big[2:]).read_bytes())
   with after_manifest(substitute):
    self.refuses('over-cap blob after the re-manifest, loose object replaced by a MAX_FILE_BYTES + 1 blob / export',lambda:m.export(root,inventory,archive),
     'git output bound exceeded',4,archive=archive,over='%s blob %d\n'%(inventory['files'][0]['blob'],m.MAX_FILE_BYTES+1))

 def test_tree_object_in_a_blob_entry_is_refused_on_both_sides(self):
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);git(root,'init','-q');blob=git(root,'hash-object','-w','--stdin',data=b'payload\n').decode().strip()
   tree=git(root,'mktree',data=('100644 blob %s\tok.go\n'%blob).encode()).decode().strip()
   self.refuses_both('tree object in a blob entry',root,crafted(root,tree),'invalid committed source')

 def test_tag_object_in_a_blob_entry_is_refused(self):
  # This check is strict on purpose: `git cat-file blob` follows the tag to its blob and accepts the entry.
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);git(root,'init','-q');blob=git(root,'hash-object','-w','--stdin',data=b'payload\n').decode().strip()
   tag=git(root,'mktag',data=('object %s\ntype blob\ntag t1\ntagger t <t@t> 0 +0000\n\nmessage\n'%blob).encode()).decode().strip()
   self.refuses_both('tag object in a blob entry',root,crafted(root,tag),'invalid committed source')
 def test_blob_replaced_by_an_annotated_tag_is_refused_and_read_without_replace_refs(self):
  # `git cat-file blob` follows the replacement tag, so it can record the blob of the tag under the committed blob ID.
  with tempfile.TemporaryDirectory() as d:
   root=pathlib.Path(d);original=b'original\n';head=commit(root,{'cmd/a.go':original});blob=git(root,'rev-parse',head+':cmd/a.go').decode().strip()
   other=git(root,'hash-object','-w','--stdin',data=b'replacement content\n').decode().strip()
   tag=git(root,'mktag',data=('object %s\ntype blob\ntag t1\ntagger t <t@t> 0 +0000\n\nmessage\n'%other).encode()).decode().strip()
   git(root,'replace','-f',blob,tag);self.assertEqual(git(root,'cat-file','-t',blob),b'tag\n','replace ref precondition')
   self.refuses_both('committed blob replaced by an annotated tag (git replace -f)',root,head,'invalid committed source')
   # Control: without replace refs, manifest() and export() read the original bytes.
   with patch.dict('os.environ',{'GIT_NO_REPLACE_OBJECTS':'1'}):
    inventory=m.manifest(root,head);archive=root/'original.tar';m.export(root,inventory,archive)
   self.assertEqual(inventory['files'],[{'path':'cmd/a.go','mode':'100644','blob':blob,'bytes':len(original),'sha256':hashlib.sha256(original).hexdigest()}])
   with tarfile.open(archive) as tar:self.assertEqual(tar.extractfile('cmd/a.go').read(),original)
if __name__=='__main__':unittest.main()
