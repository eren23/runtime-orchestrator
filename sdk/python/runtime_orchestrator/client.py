"""The HTTP client. The package loads this module on the first use of runtime_orchestrator.Client."""
import base64
import hashlib
from http.client import HTTPException
import ipaddress
import json
import math
from urllib.parse import urlsplit, quote, urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError, URLError
from . import APIError, Command, OutcomeUnknown, _CODES, _integer, _json
from . import _id as _public_id

def _id(value): return quote(_public_id(value),safe='')

class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs): return None

class Client:
    def __init__(self,base_url,*,token,timeout,max_response_bytes=1048576):
        try:
            u=urlsplit(base_url)
            local=u.hostname=='localhost' or ipaddress.ip_address(u.hostname or '').is_loopback
        except ValueError:
            u=urlsplit(base_url); local=u.hostname=='localhost'
        if u.scheme not in {'http','https'} or not u.hostname or u.username is not None or u.password is not None or u.query or u.fragment or u.path not in {'','/'} or (u.scheme=='http' and not local): raise ValueError('HTTPS or loopback HTTP base URL without credentials required')
        if not isinstance(token,str) or not token or len(token)>16384 or any(ord(c)<32 or ord(c)>126 for c in token): raise ValueError('invalid bearer credential')
        if isinstance(timeout,bool) or not isinstance(timeout,(float,int)) or not math.isfinite(timeout) or not 0<timeout<=30: raise ValueError('timeout must be 0..30 seconds')
        if type(max_response_bytes) is not int or not 256<=max_response_bytes<=4194304: raise ValueError('invalid response bound')
        self.base_url=base_url.rstrip('/'); self._token=token; self.timeout=timeout; self.max_response_bytes=max_response_bytes; self._opener=build_opener(_NoRedirect())
    def logout(self): self._token=''
    def _request(self,method,path,body=None):
        if not self._token: raise ValueError('client logged out')
        if body is not None and not isinstance(body,bytes): body=_json(body)
        if body is not None and len(body)>131072: raise ValueError('request too large')
        request=Request(self.base_url+path,data=body,method=method,headers={'Authorization':'Bearer '+self._token,'Content-Type':'application/json','Accept':'application/json'})
        try:
            with self._opener.open(request,timeout=self.timeout) as response:
                data=response.read(self.max_response_bytes+1)
                if len(data)>self.max_response_bytes:
                    if method!='GET': raise OutcomeUnknown()
                    raise APIError(response.status,'response_too_large')
                try:
                    value=json.loads(data,parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
                    if not isinstance(value,dict): raise ValueError()
                    return value
                except (ValueError,UnicodeError):
                    if method!='GET': raise OutcomeUnknown() from None
                    raise APIError(response.status,'invalid_response') from None
        except HTTPError as error:
            if method!='GET' and 500<=error.code<600:
                error.close()
                raise OutcomeUnknown(error.code) from None
            code='http_error'
            try:
                data=error.read(min(self.max_response_bytes,4096)+1)
                if len(data)<=4096:
                    supplied=json.loads(data).get('error',{}).get('code')
                    if supplied in _CODES: code=supplied
            except (ValueError,AttributeError,UnicodeError): pass
            finally: error.close()
            raise APIError(error.code,code) from None
        except (URLError,TimeoutError,ConnectionError,OSError,HTTPException):
            if method!='GET': raise OutcomeUnknown() from None
            raise APIError(0,'transport_error') from None
    @staticmethod
    def _run(run): return '/v1/experiments/'+_id(run)
    @staticmethod
    def _page(limit,cursor):
        if type(limit) is not int or not 1<=limit<=100 or not isinstance(cursor,str) or len(cursor)>1024: raise ValueError('invalid page')
        return '?'+urlencode({'limit':limit,**({'cursor':cursor} if cursor else {})})
    def me(self): return self._request('GET','/v1/me')
    def create(self,run,budget,*,execution_limits=None):
        _id(run); value={'id':run,'budget':budget}
        if execution_limits is not None: value['execution_limits']=execution_limits
        return self._request('POST','/v1/experiments',value)
    def list(self,*,limit=50,cursor=''): return self._request('GET','/v1/experiments'+self._page(limit,cursor))
    def inspect(self,run): return self._request('GET',self._run(run))
    def policy(self,run): return self._request('GET',self._run(run)+'/policy')
    def execution_limits(self,run): return self._request('GET',self._run(run)+'/execution-limits')
    def command(self,run,command):
        if not isinstance(command,Command): raise TypeError('Command required for stable replay')
        return self._request('POST',self._run(run)+'/commands',command.body)
    def retention(self,run): return self._request('GET',self._run(run)+'/retention')
    def receipt(self,run,operation_id): return self._request('GET',self._run(run)+'/operations/'+_id(operation_id))
    def events(self,run,*,limit=50,cursor=''): return self._request('GET',self._run(run)+'/events'+self._page(limit,cursor))
    def agents(self,run,*,limit=50,cursor=''): return self._request('GET',self._run(run)+'/agents'+self._page(limit,cursor))
    def register_agent(self,run,registration): return self._request('POST',self._run(run)+'/agents',registration)
    def agent(self,run,agent): return self._request('GET',self._run(run)+'/agents/'+_id(agent))
    def submit_event(self,run,agent,event): return self._request('POST',self._run(run)+'/agents/'+_id(agent)+'/events',event)
    def retry_agent(self,run,agent,retry): return self._request('POST',self._run(run)+'/agents/'+_id(agent)+'/retry',retry)
    def decisions(self,run,agent,*,limit=50,cursor=''): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/decisions'+self._page(limit,cursor)+'&view=metadata')
    def decision(self,run,agent,decision): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/decisions/'+_id(decision))
    def actions(self,run,agent,*,limit=50,cursor=''): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/actions'+self._page(limit,cursor)+'&view=metadata')
    def action(self,run,agent,action): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/actions/'+_id(action))
    def execution_pools(self,run): return self._request('GET',self._run(run)+'/execution-pools')
    def runtime_attempts(self,run,agent,*,limit=20,cursor=''): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/runtime-attempts'+self._page(limit,cursor))
    def runtime_attempt(self,run,agent,decision): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/runtime-attempts/'+_id(decision))
    def gateway_attempts(self,run,agent,*,limit=20,cursor=''): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/gateway-attempts'+self._page(limit,cursor))
    def gateway_attempt(self,run,agent,action): return self._request('GET',self._run(run)+'/agents/'+_id(agent)+'/gateway-attempts/'+_id(action))
    def upload_input(self, run, upload):
        from .inputs import InputUpload
        if not isinstance(upload, InputUpload): raise TypeError('InputUpload required for stable replay')
        return self._request('POST', self._run(run)+'/artifacts', upload.body)
    def input_status(self, run, operation_id):
        return self._request('GET', self._run(run)+'/input-ingests/'+_id(operation_id))
    def grant_input(self, run, operation_id, idempotency_key, expected_revision, agent, ref, *, allow):
        from .inputs import validate_ref
        _id(operation_id); _id(idempotency_key); _id(agent); _integer(expected_revision)
        if type(allow) is not bool: raise ValueError('allow must be boolean')
        return self._request('POST', self._run(run)+'/artifact-read-grants', {
            'version': 1, 'operation_id': operation_id, 'idempotency_key': idempotency_key,
            'expected_revision': expected_revision, 'agent_id': agent,
            'ref': validate_ref(ref), 'allow': allow})
    def artifact(self,run,artifact): return self._request('GET',self._run(run)+'/artifacts/'+_id(artifact))
    def artifact_bytes(self,run,artifact):
        value=self.artifact(run,artifact)
        try: content=base64.b64decode(value['content'],validate=True)
        except (KeyError,ValueError,TypeError): raise APIError(200,'invalid_artifact') from None
        if len(content)!=value.get('size') or hashlib.sha256(content).hexdigest()!=value.get('sha256'): raise APIError(200,'artifact_integrity')
        return content
