#!/usr/bin/env python3
"""OCI step/v2 synthetic summary, receipt, and explicit checkpoint reconstruction.

Install the authoring SDK into the approved immutable image. No operator bearer,
model credentials, network lookup, file cache, or process continuity is needed.
"""
import hashlib
import json
import math
import sys
from runtime_orchestrator.authoring import (
    StepInput, artifact, encode_output, finish, input_manifest, message,
    publication_receipt, INPUT_WIRE_LIMIT,
)


def read_bounded(path):
    with open(path, 'rb') as stream:
        content = stream.read(65537)
    if len(content) > 65536: raise ValueError('input exceeds64KiB')
    return content


def encoded(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()


def step(request, *, read_file=read_bounded):
    state = request.state
    phase = state.get('phase', 'initial')
    if phase == 'initial':
        source = json.loads(read_file('/work/inputs/data/values.json'))
        values = source['values']
        if not isinstance(values, list) or not 1 <= len(values) <= 1000 or any(type(x) not in (int, float) or not math.isfinite(x) or abs(x) > 1000000 for x in values):
            raise ValueError('bounded finite synthetic values required')
        content = encoded({'count': len(values), 'sum': sum(values), 'mean': sum(values)/len(values)})
        state = {'phase':'awaiting', 'sha256':hashlib.sha256(content).hexdigest(), 'size':len(content)}
        return encode_output(encoded(state), [artifact(content, 'application/json')])
    if phase == 'awaiting':
        receipt = publication_receipt(request)
        if receipt is None:
            return encode_output(request.state_bytes, [])
        ref = receipt['ref']
        if ref['sha256'] != state['sha256'] or ref['size'] != state['size'] or ref['media_type'] != 'application/json':
            raise ValueError('unexpected publication receipt')
        manifest = input_manifest('synthetic-summary', '1', 'Verify the explicit checkpoint.',
                                  [{'path':'checkpoint/summary.json', 'ref':ref}])
        state['phase'] = 'resume'
        return encode_output(encoded(state), [message(request.input['AgentID'], b'{}')], next_input_manifest=manifest)
    if phase == 'resume':
        content = read_file('/work/inputs/checkpoint/summary.json')
        if hashlib.sha256(content).hexdigest() != state['sha256'] or len(content) != state['size']:
            raise ValueError('checkpoint mismatch')
        state['phase'] = 'complete'
        return encode_output(encoded(state), [finish()])
    raise ValueError('invalid application phase')


def main():
    request = StepInput.decode(sys.stdin.buffer.read(INPUT_WIRE_LIMIT+1))
    sys.stdout.buffer.write(step(request))


if __name__ == '__main__': main()
