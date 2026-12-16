"""Remote worker using only serialized actions and coordinator-issued leases."""
import argparse
import json
from pathlib import Path
import threading
import time
from urllib.request import Request,urlopen
from urllib.error import HTTPError
from .actions import execute


def request(url,token,path,body=None):
    req=Request(url.rstrip('/')+path,data=json.dumps(body).encode() if body is not None else None,
                headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'})
    with urlopen(req,timeout=10) as response: return json.load(response)


def worker_loop(url,token,worker_id,namespaces=('production',),idle_timeout=1,resources=None):
    registration=request(url,token,'/api/workers/register',{'key':worker_id,'resources':resources or {'cpu':1},'namespaces':list(namespaces)})
    session=registration['session']
    idle=time.monotonic()
    completed=0
    while time.monotonic()-idle<idle_timeout:
        job=request(url,token,'/api/workers/claim',{'worker_id':worker_id,'session':session})
        if not job:
            time.sleep(.03)
            continue
        idle=time.monotonic()
        binding={'run_id':job['run_id'],'task_id':job['task_id'],'worker_id':worker_id,'session':session,'token':job['lease']['token']}
        stop=threading.Event()
        def heartbeat():
            interval=job['lease']['renewal_interval']
            while not stop.wait(interval):
                try: request(url,token,'/api/workers/heartbeat',binding)
                except Exception: return
        thread=threading.Thread(target=heartbeat,daemon=True)
        thread.start()
        try:
            try: payload={'outputs':execute(job['spec'],job['inputs'])}
            except Exception as exc: payload={'error':str(exc)}
            try:
                request(url,token,'/api/workers/complete',binding|payload)
                completed+=1
            except HTTPError as exc:
                if exc.code!=403: raise
                # Cancellation, expiration or invalidation fences this result.
        finally:
            stop.set()
            thread.join(timeout=1)
        idle=time.monotonic()
    return {'worker_id':worker_id,'completed':completed}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--url',required=True)
    parser.add_argument('--token-file',required=True)
    parser.add_argument('--worker-id',required=True)
    parser.add_argument('--namespace',choices=('production','experiment'),default='production')
    parser.add_argument('--cpu',type=float,default=1)
    parser.add_argument('--memory-mb',type=float,default=256)
    parser.add_argument('--idle-timeout',type=float,default=1)
    args=parser.parse_args()
    print(json.dumps(worker_loop(args.url,Path(args.token_file).read_text().strip(),args.worker_id,
        (args.namespace,),args.idle_timeout,{'cpu':args.cpu,'memory_mb':args.memory_mb})))

if __name__=='__main__': main()
