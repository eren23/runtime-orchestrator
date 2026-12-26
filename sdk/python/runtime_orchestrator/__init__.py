"""Bounded, dependency-free client for the v1 orchestrator HTTP API.

No implicit mutation retry. Keep Command objects to replay identical bytes after
an OutcomeUnknown, or reconcile using receipt(). Scope is always server-derived.
"""
from dataclasses import dataclass
import json

__version__ = '0.1.0'
_LIMITS = {'max_agents','per_agent_steps','per_agent_pending_events','per_agent_artifact_bytes','max_actions_per_step','max_program_bytes','max_event_bytes','max_state_bytes','max_action_bytes','duration_seconds'}
_CODES = {'invalid','unauthenticated','denied','not_found','conflict','exhausted','unavailable'}

def _id(value):
    if not isinstance(value,str) or not 1 <= len(value.encode('utf-8')) <= 128 or value.strip()!=value or any(ord(c)<32 or ord(c)==127 or c in '/\\?#%' for c in value) or value in {'.','..'}:
        raise ValueError('invalid public identity')
    return value

def _integer(value):
    if type(value) is not int or not 0 < value <= 9223372036854775807: raise ValueError('invalid positive integer')
    return value

def _json(value):
    try: return json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
    except (ValueError,TypeError): raise ValueError('invalid JSON value') from None

class APIError(Exception):
    """Sanitized error: status/code are safe for branching, body is never echoed."""
    def __init__(self,status=0,code='invalid_response'):
        self.status=status; self.code=code
        super().__init__(f'orchestrator HTTP {status}: {code}')

class OutcomeUnknown(APIError):
    """A mutation may have committed. Reconcile or replay its exact identity."""
    def __init__(self,status=0): super().__init__(status,'outcome_unknown')

@dataclass(frozen=True)
class PolicyPatch:
    pause_new_admission: bool | None = None
    limits: dict | None = None
    agent: dict | None = None
    def __post_init__(self): self.to_dict()
    def to_dict(self):
        result={'schema_version':1,'type':'policy.patch'}
        if self.pause_new_admission is not None:
            if type(self.pause_new_admission) is not bool: raise ValueError('pause must be boolean')
            result['pause_new_admission']=self.pause_new_admission
        if self.limits is not None:
            if not isinstance(self.limits,dict) or not self.limits or set(self.limits)-_LIMITS: raise ValueError('unsupported limit')
            result['limits']={key:_integer(value) for key,value in self.limits.items()}
        if self.agent is not None:
            a=self.agent
            if not isinstance(a,dict) or set(a)-{'id','role','recipients','disabled','gateway_targets','gateway_uses'} or 'id' not in a or len(a)<2: raise ValueError('invalid agent patch')
            _id(a['id'])
            if 'role' in a and a['role'] not in {'worker','observer'}: raise ValueError('invalid agent role')
            if 'disabled' in a and type(a['disabled']) is not bool: raise ValueError('disabled must be boolean')
            if 'recipients' in a:
                recipients=a['recipients']
                if not isinstance(recipients,list) or len(recipients)>1000: raise ValueError('invalid recipients')
                for recipient in recipients: _id(recipient)
                if len(set(recipients))!=len(recipients): raise ValueError('duplicate recipients')
            if 'gateway_targets' in a:
                targets=a['gateway_targets']
                if not isinstance(targets,list) or len(targets)>32 or len(set(targets))!=len(targets): raise ValueError('invalid gateway targets')
                for target in targets: _id(target)
            if 'gateway_uses' in a and (type(a['gateway_uses']) is not int or not 0<=a['gateway_uses']<=1000): raise ValueError('invalid gateway uses')
            result['agent']=dict(a)
        if len(result)==2: raise ValueError('empty policy patch')
        return result

@dataclass(frozen=True,init=False)
class Command:
    """Immutable full command bytes; explicit replay never regenerates IDs."""
    operation_id: str
    body: bytes
    def __init__(self,operation_id,idempotency_key,expected_revision,kind,payload=None):
        _id(operation_id); _id(idempotency_key); _integer(expected_revision)
        if kind not in {'update','cancel','revoke','close_for_retention'}: raise ValueError('invalid command kind')
        if isinstance(payload,PolicyPatch): payload=payload.to_dict()
        if kind=='update':
            if not isinstance(payload,dict) or set(payload)-{'schema_version','type','pause_new_admission','limits','agent'} or type(payload.get('schema_version')) is not int or payload.get('schema_version')!=1 or payload.get('type')!='policy.patch' or any(value is None for value in payload.values()): raise ValueError('typed policy patch required')
            payload=PolicyPatch(**{k:v for k,v in payload.items() if k not in {'schema_version','type'}}).to_dict()
        elif kind=='close_for_retention':
            if not isinstance(payload,dict) or set(payload)!={'version'} or type(payload['version']) is not int or payload['version']!=1: raise ValueError('retention version 1 payload required')
        elif payload is None: payload={}
        if not isinstance(payload,dict) or len(_json(payload))>65536: raise ValueError('invalid command payload')
        object.__setattr__(self,'operation_id',operation_id)
        object.__setattr__(self,'body',_json({'operation_id':operation_id,'idempotency_key':idempotency_key,'expected_revision':expected_revision,'kind':kind,'payload':payload}))

def __getattr__(name):
    # The HTTP stack is most of the import time. A step program imports only authoring, so the client loads on its first use.
    if name=='Client':
        from .client import Client
        return Client
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
