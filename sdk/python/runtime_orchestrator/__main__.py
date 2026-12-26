import argparse
import json
import os
from . import Client, APIError

def main():
    parser=argparse.ArgumentParser(description='Read orchestrator state; bearer only from ORCHESTRATOR_TOKEN')
    parser.add_argument('--api',required=True); parser.add_argument('--timeout',type=float,default=10)
    parser.add_argument('command',choices=['list','inspect','policy','receipt','events'])
    parser.add_argument('--run'); parser.add_argument('--operation')
    args=parser.parse_args()
    try:
        client=Client(args.api,token=os.environ.get('ORCHESTRATOR_TOKEN',''),timeout=args.timeout)
        if args.command=='list': result=client.list()
        else:
            if not args.run: parser.error('--run required')
            if args.command=='receipt':
                if not args.operation: parser.error('--operation required')
                result=client.receipt(args.run,args.operation)
            else: result=getattr(client,args.command)(args.run)
        print(json.dumps(result,ensure_ascii=False))
    except (APIError,ValueError) as error: parser.exit(1,str(error)+'\n')

if __name__=='__main__': main()
