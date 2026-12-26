"""Credentialless OCI step/v2 authoring. Inputs are rebuilt for every invocation.

JSON byte supplements are authoritative. Parsed state/event values are conveniences;
reuse state_bytes/event_bytes whenever exact serialization matters.
"""
from dataclasses import dataclass
import base64
import hashlib
import json
import re
from .inputs import validate_ref
from . import _id, _json

STATE_LIMIT = 32768
EVENT_LIMIT = 8192
BODY_LIMIT = 65536
INPUT_WIRE_LIMIT = 262152
OUTPUT_WIRE_LIMIT = 353628


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def _parse(raw, limit):
    if not isinstance(raw, bytes) or len(raw) > limit:
        raise ValueError('JSON byte bound exceeded')
    try:
        return json.loads(raw.decode('utf-8'), object_pairs_hook=_pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite JSON')))
    except (UnicodeError, RecursionError, TypeError) as error:
        raise ValueError('invalid UTF-8 JSON') from error


def _b64(raw):
    return base64.b64encode(raw).decode('ascii')


def _unb64(value):
    if not isinstance(value, str):
        raise ValueError('exact byte supplement required')
    try:
        return base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as error:
        raise ValueError('invalid byte supplement') from error


def _path(path):
    if not isinstance(path, str) or not 0 < len(path) <= 240:
        raise ValueError('invalid input path')
    for part in path.split('/'):
        if not 0 < len(part) <= 64 or part in {'.', '..'} or part.endswith('.') or re.fullmatch('[A-Za-z0-9_.-]+', part) is None:
            raise ValueError('invalid input path')
        base = part.split('.')[0].upper()
        if base in {'CON', 'PRN', 'AUX', 'NUL'} or re.fullmatch('(COM|LPT)[0-9]', base):
            raise ValueError('reserved input path')
    return path


def _manifest(raw):
    value = _parse(raw, BODY_LIMIT)
    required = {'version', 'application', 'application_version'}
    if not isinstance(value, dict) or not required.issubset(value) or set(value) - (required | {'instructions', 'files'}) or type(value['version']) is not int or value['version'] != 1:
        raise ValueError('manifest version1 required')
    # Match Go's zero values for omitted/null optional fields in the parsed
    # view only. The original manifest byte supplement stays authoritative.
    if value.get('instructions') is None:
        value['instructions'] = ''
    if value.get('files') is None:
        value['files'] = []
    _id(value['application']); _id(value['application_version'])
    if not isinstance(value['instructions'], str) or len(value['instructions'].encode('utf-8')) > 16384 or not isinstance(value['files'], list) or len(value['files']) > 16:
        raise ValueError('manifest bound exceeded')
    paths, total = [], len(raw)
    for file in value['files']:
        if not isinstance(file, dict) or set(file) != {'path', 'ref'}:
            raise ValueError('path and full reference required')
        path = _path(file['path']).lower()
        if any(path == prior or path.startswith(prior+'/') or prior.startswith(path+'/') for prior in paths):
            raise ValueError('input path collision')
        paths.append(path)
        ref = validate_ref(file['ref'])
        total += ref['size']
    if total > BODY_LIMIT:
        raise ValueError('manifest plus materialized bytes exceeds64KiB')
    return value


def input_manifest(application, application_version, instructions, files):
    raw = _json({'version':1, 'application':application, 'application_version':application_version,
                 'instructions':instructions, 'files':files})
    _manifest(raw)
    return raw


@dataclass(frozen=True)
class StepInput:
    input: dict
    state_bytes: bytes
    event_bytes: bytes

    @classmethod
    def decode(cls, raw):
        value = _parse(raw, INPUT_WIRE_LIMIT)
        if not isinstance(value, dict) or set(value) != {'Input', 'State', 'Event'} or not isinstance(value['Input'], dict):
            raise ValueError('step byte envelope required')
        info = value['Input']
        if info.get('Version') != 2 or info.get('State') is not None or info.get('Event', {}).get('Data') is not None:
            raise ValueError('step/v2 with authoritative supplements required')
        state, event = _unb64(value['State']), _unb64(value['Event'])
        _parse(state, STATE_LIMIT); _parse(event, EVENT_LIMIT)
        _manifest(_unb64(info.get('InputManifest')))
        return cls(info, state, event)

    @property
    def state(self): return _parse(self.state_bytes, STATE_LIMIT)
    @property
    def event(self): return _parse(self.event_bytes, EVENT_LIMIT)
    @property
    def manifest(self): return _manifest(_unb64(self.input['InputManifest']))
    @property
    def input_paths(self):
        return {file['path']: '/work/inputs/'+file['path'] for file in self.manifest['files']}


@dataclass(frozen=True)
class Action:
    kind: str
    recipient: str = ''
    message: bytes | None = None
    content: bytes | None = None
    media_type: str = ''
    gateway: dict | None = None


def message(recipient, data):
    _id(recipient); _parse(data, EVENT_LIMIT)
    return Action('message', recipient=recipient, message=data)


def artifact(content, media_type):
    if not isinstance(content, bytes) or len(content) > BODY_LIMIT:
        raise ValueError('artifact byte bound exceeded')
    validate_ref({'version':1, 'artifact_id':'validation', 'sha256':hashlib.sha256(content).hexdigest(),
                  'size':len(content), 'media_type':media_type})
    return Action('artifact', content=content, media_type=media_type)


# A checkpoint is a normal artifact. Await its genuine publication receipt before
# using its complete ref in next_input_manifest; no implicit filesystem snapshot.
checkpoint = artifact


def finish(): return Action('finish')


def gateway(target, revision, arguments, recipient, *, maximum_tokens, maximum_micros):
    for identity in (target, revision, recipient): _id(identity)
    _parse(arguments, 16384)
    if type(maximum_tokens) is not int or type(maximum_micros) is not int or not 0 <= maximum_tokens <= 9223372036854775807 or not 0 < maximum_micros <= 9223372036854775807:
        raise ValueError('invalid maximum exposure')
    return Action('gateway', recipient=recipient, gateway={'target_id':target, 'target_revision':revision,
                  'arguments':_b64(arguments), 'maximum_exposure':{'tokens':maximum_tokens, 'micros':maximum_micros}})


def encode_output(state, actions, *, next_input_manifest=None):
    _parse(state, STATE_LIMIT)
    if not isinstance(actions, (list, tuple)) or len(actions) > 32:
        raise ValueError('at most32 actions required')
    encoded, messages, body_bytes = [], [], 0
    for action in actions:
        if not isinstance(action, Action): raise ValueError('action builder required')
        if action.kind not in {'artifact', 'message', 'gateway', 'finish'}: raise ValueError('invalid action')
        row = {'ID':'', 'Kind':action.kind, 'Recipient':action.recipient, 'Message':None,
               'Artifact':None, 'Content':None, 'MediaType':action.media_type}
        if action.kind == 'artifact':
            checked = artifact(action.content, action.media_type)
            row['Artifact'] = {'ID':'', 'Digest':hashlib.sha256(checked.content).hexdigest(), 'Size':len(checked.content)}
            row['Content'] = _b64(checked.content)
            body_bytes += len(checked.content)
        elif action.kind == 'message':
            message(action.recipient, action.message)
            body_bytes += len(action.message)
        elif action.kind == 'gateway':
            row['Gateway'] = action.gateway
            body_bytes += len(_unb64(action.gateway['arguments']))
        messages.append(_b64(action.message) if action.message is not None else None)
        encoded.append(row)
    if body_bytes > BODY_LIMIT: raise ValueError('aggregate action bodies exceed64KiB')
    output = {'Version':2, 'State':None, 'Actions':encoded}
    if next_input_manifest is not None:
        _manifest(next_input_manifest)
        output['next_input_manifest'] = _b64(next_input_manifest)
    raw = _json({'Output':output, 'State':_b64(state), 'Messages':messages})
    if len(raw) > OUTPUT_WIRE_LIMIT: raise ValueError('encoded output bound exceeded')
    return raw


def publication_receipt(step):
    """Read server-joined provenance, never infer publication from event kind."""
    raw = step.input.get('PublicationReceipt')
    if raw is None: return None
    raw = _unb64(raw)
    receipt = _parse(raw, 8192)
    if not isinstance(receipt, dict) or set(receipt) != {'version','event_id','producer_agent','decision_id','action_id','action_index','ref'}:
        raise ValueError('invalid publication provenance')
    if receipt['version'] != 1 or receipt['event_id'] != step.input['Event']['ID'] or receipt['producer_agent'] != step.input['AgentID'] or raw != step.event_bytes:
        raise ValueError('unbound publication provenance')
    if type(receipt['action_index']) is not int or not 0 <= receipt['action_index'] < 32:
        raise ValueError('invalid action position')
    _id(receipt['decision_id']); _id(receipt['action_id'])
    ref = validate_ref(receipt['ref'])
    if ref['artifact_id'] != receipt['action_id']: raise ValueError('unbound publication ref')
    return receipt
