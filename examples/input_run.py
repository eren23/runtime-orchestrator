"""Upload a bounded new synthetic input and run the OCI step/v2 summary example.

Requires an already configured pool whose approved image runs oci/input_step.py,
a worker, PostgreSQL and Temporal. This CLI neither builds images nor provisions
infrastructure. Its tests use control-client doubles and do not qualify a runtime.
"""
import argparse
import base64
import json
import os
import time
from runtime_orchestrator import APIError, Client, Command, PolicyPatch
from runtime_orchestrator.authoring import input_manifest
from runtime_orchestrator.inputs import InputUpload


def run(client, run_id, pool_id, *, budget_micros, timeout=120, sleep=time.sleep):
    if type(budget_micros) is not int or budget_micros <= 0 or not 1 <= timeout <= 120:
        raise ValueError('positive budget and timeout1..120 required')
    limits = {'version':1, 'max_agents':1, 'per_agent_steps':8, 'per_agent_pending_events':8,
              'per_agent_artifact_bytes':131072, 'max_actions_per_step':4, 'max_program_bytes':32768,
              'max_event_bytes':8192, 'max_state_bytes':32768, 'max_action_bytes':65536,
              'duration_seconds':120}
    created = client.create(run_id, {'tokens':0, 'micros':budget_micros}, execution_limits=limits)
    revision = created['revision']
    pools = client.execution_pools(run_id)['pools']
    pool = next((p for p in pools if p['pool_id'] == pool_id and p.get('step_version') == 2), None)
    if pool is None: raise RuntimeError('explicit step/v2 pool required; inspect execution-pools')
    deadline = time.monotonic()+timeout
    def pause():
        if time.monotonic() >= deadline:
            raise TimeoutError('bounded wait expired; reconcile retained run and stable operation identities')
        sleep(.1)
    # Public synthetic bytes authored here, never a private file or remote URL.
    upload = InputUpload('upload-values', 'upload-values', revision, b'{"values":[3,1,4,1,5,9]}', 'application/json')
    status = client.upload_input(run_id, upload)
    while status['publication'] != 'ready':
        if status['publication'] == 'quarantined': raise RuntimeError('input publication quarantined')
        pause()
        status = client.input_status(run_id, upload.operation_id)
    manifest = input_manifest('synthetic-summary', '1', 'Summarize the supplied values.',
                              [{'path':'data/values.json', 'ref':status['ref']}])
    program = {'version':'oci-step/v2', 'input_manifest':base64.b64encode(manifest).decode(),
               'oci':{key:pool[key] for key in ('pool_id', 'pool_revision', 'profile_revision', 'image')}}
    registered = client.register_agent(run_id, {
        'version':1, 'progress_version':pool.get('progress_version', 0),
        'operation_id':'register-summary', 'idempotency_key':'register-summary',
        'expected_revision':revision, 'agent_id':'summary', 'program':program, 'initial_state':{}})
    client.grant_input(run_id, 'grant-values', 'grant-values', revision, 'summary', status['ref'], allow=True)
    receipt = client.command(run_id, Command('self-route', 'self-route', revision, 'update',
                                             PolicyPatch(agent={'id':'summary', 'recipients':['summary']})))
    revision = receipt['revision']
    accepted = client.submit_event(run_id, 'summary', {'version':1, 'event_id':'start-summary',
                                   'expected_revision':revision, 'kind':'start', 'data':{}})
    while True:
        observed = client.agent(run_id, 'summary')
        if observed['status'] == 'finished': break
        if observed['status'] in {'blocked', 'exhausted'}: raise RuntimeError('program blocked; inspect retained decision/action evidence')
        pause()
    published = [a for a in client.actions(run_id, 'summary', limit=20)['actions']
                 if a['kind'] == 'artifact' and a['status'] == 'delivered']
    if len(published) != 1: raise RuntimeError('expected one verified summary artifact')
    artifact_id = published[0]['artifact']['artifact_id']
    content = client.artifact_bytes(run_id, artifact_id)
    result = json.loads(content)
    if result != {'count':6, 'sum':23, 'mean':23/6}: raise RuntimeError('independent summary check failed')
    return {'run_id':run_id, 'artifact_id':artifact_id, 'artifact_verified':True,
            'program_digest':registered['program_digest'], 'activation_receipt':accepted,
            'result':result, 'scope':'Public API application check; runtime isolation and HA qualification remain separate.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--api', required=True); parser.add_argument('--run', required=True)
    parser.add_argument('--pool', required=True); parser.add_argument('--budget-micros', type=int, required=True)
    parser.add_argument('--timeout', type=float, default=120)
    args = parser.parse_args()
    try:
        client = Client(args.api, token=os.environ.get('ORCHESTRATOR_TOKEN',''), timeout=5)
        print(json.dumps(run(client, args.run, args.pool, budget_micros=args.budget_micros, timeout=args.timeout), indent=2))
    except (APIError, ValueError, RuntimeError, TimeoutError) as error:
        parser.exit(1, str(error)+'\n')


if __name__ == '__main__': main()
