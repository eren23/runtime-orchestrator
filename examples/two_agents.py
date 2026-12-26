"""Actual public HTTP two-agent development run; PostgreSQL + Temporal required.

The server owns orchestration. This client declares programs, activates A once,
reads A→B's message/decisions/actions and verifies the immutable HTTP artifact.
No shell/model gateway, sandbox isolation or real domain-solving is claimed.
"""
import argparse
import json
import os
import time
from runtime_orchestrator import Client, APIError

def run(client,run_id,timeout=30):
    experiment=client.create(run_id,{'tokens':0,'micros':0})
    revision=experiment['revision'];digests={}
    scripts={
        'a':{'version':'scripted/v1','copy_event':True,'actions':[{'kind':'message','recipient':'b','from_event':True},{'kind':'finish'}]},
        'b':{'version':'scripted/v1','copy_event':True,'actions':[{'kind':'artifact','from_event':True,'media_type':'application/json'},{'kind':'finish'}]},
    }
    for agent,program in scripts.items():
        receipt=client.register_agent(run_id,{'version':1,'operation_id':'register-'+agent,'idempotency_key':'register-'+agent,'expected_revision':revision,'agent_id':agent,'program':program,'initial_state':{}})
        digests[agent]=receipt['program_digest'] # authoritative server canonical digest
    event={'version':1,'event_id':'start-a','expected_revision':revision,'kind':'start','data':{'answer':42}}
    accepted=client.submit_event(run_id,'a',event)
    deadline=time.monotonic()+timeout
    while True:
        a=client.agent(run_id,'a');b=client.agent(run_id,'b')
        if a['status']=='blocked' or b['status']=='blocked': raise RuntimeError('development progression blocked; inspect agents')
        actions=client.actions(run_id,'b',limit=20)['actions']
        published=[x for x in actions if x['kind']=='artifact' and x['status']=='delivered']
        if published and a['cursor']==1 and b['cursor']==1: break
        if time.monotonic()>=deadline: raise TimeoutError('bounded wait expired; retained run/event identity must be reconciled')
        time.sleep(.1)
    decisions={}
    for agent in ('a','b'):
        page=client.decisions(run_id,agent,limit=20)['decisions']
        if len(page)!=1: raise RuntimeError('expected exactly one decision per agent')
        decisions[agent]=client.decision(run_id,agent,page[0]['decision_id'])
    sent=next(x for x in decisions['a']['output']['actions'] if x['kind']=='message')
    if sent['recipient']!='b' or sent['message']!={'answer':42} or decisions['b']['input']['event']['data']!=sent['message']: raise RuntimeError('message witness mismatch')
    artifact_id=published[0]['artifact']['artifact_id'];metadata=client.artifact(run_id,artifact_id);content=client.artifact_bytes(run_id,artifact_id)
    if json.loads(content)!={'answer':42}: raise RuntimeError('artifact content mismatch')
    return {'run_id':run_id,'driver':'scripted/v1','registration_digests':digests,'activation_receipt':accepted,'decision_ids':{a:d['decision_id'] for a,d in decisions.items()},'message':sent,'artifact_id':artifact_id,'artifact_sha256':metadata['sha256'],'artifact_size':len(content),'artifact_verified':True,'scope':'Actual public HTTP / PostgreSQL / Temporal development execution. Arbitrary code, models and runtime isolation unsupported.'}

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--api',required=True);parser.add_argument('--run',required=True);parser.add_argument('--timeout',type=float,default=30);args=parser.parse_args()
    if not 1<=args.timeout<=60: parser.error('timeout must be 1..60 seconds')
    client=Client(args.api,token=os.environ.get('ORCHESTRATOR_TOKEN',''),timeout=5)
    try: print(json.dumps(run(client,args.run,args.timeout),indent=2))
    except (APIError,TimeoutError,RuntimeError) as error: parser.exit(1,str(error)+'\n')

if __name__=='__main__':main()
