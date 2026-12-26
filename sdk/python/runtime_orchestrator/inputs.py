"""Operator-side immutable uploads. Never import control credentials into a child."""
from dataclasses import dataclass
import base64
import hashlib
import re
from . import _id, _integer, _json


def validate_ref(ref):
    if not isinstance(ref, dict) or set(ref) != {'version', 'artifact_id', 'sha256', 'size', 'media_type'}:
        raise ValueError('complete artifact reference required')
    _id(ref['artifact_id'])
    if type(ref['version']) is not int or ref['version'] != 1 or type(ref['size']) is not int or not 0 <= ref['size'] <= 65536:
        raise ValueError('invalid artifact reference')
    if not isinstance(ref['sha256'], str) or re.fullmatch('[0-9a-f]{64}', ref['sha256']) is None:
        raise ValueError('invalid content digest')
    media = ref['media_type']
    if not isinstance(media, str) or len(media) > 128 or re.fullmatch(r"[a-z0-9!#$&^_.+\-]+/[a-z0-9!#$&^_.+\-]+", media) is None:
        raise ValueError('invalid media type')
    return dict(ref)


@dataclass(frozen=True, init=False)
class InputUpload:
    """Keep this immutable request to explicitly replay an uncertain POST."""
    operation_id: str
    body: bytes

    def __init__(self, operation_id, idempotency_key, expected_revision, content, media_type):
        _id(operation_id)
        _id(idempotency_key)
        _integer(expected_revision)
        if not isinstance(content, bytes) or len(content) > 65536:
            raise ValueError('input must be at most 64 KiB of bytes')
        digest = hashlib.sha256(content).hexdigest()
        validate_ref({'version': 1, 'artifact_id': 'validation', 'sha256': digest,
                      'size': len(content), 'media_type': media_type})
        object.__setattr__(self, 'operation_id', operation_id)
        object.__setattr__(self, 'body', _json({
            'version': 1, 'operation_id': operation_id, 'idempotency_key': idempotency_key,
            'expected_revision': expected_revision, 'media_type': media_type,
            'size': len(content), 'sha256': digest,
            'content': base64.b64encode(content).decode('ascii')}))
