"""Authenticated research API, dashboard, durable runs and experience memory."""
import argparse
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
from urllib.parse import urlparse,parse_qs
from .distributed import Coordinator
from .durable_memory import DurableMemory
from .memory import Experience
from .causal import Evidence
from .telemetry import Telemetry


def make_server(directory,tokens,host='127.0.0.1',port=0,limits=None,otlp_endpoint=None):
    if set(tokens)!={'reader','operator','worker'} or len(set(tokens.values()))!=3: raise ValueError('three distinct role credentials required')
    directory=Path(directory)
    directory.mkdir(parents=True,exist_ok=True)
    limits=limits or {}
    # Initialize schema before concurrent requests begin.
    Coordinator(str(directory/'runs.sqlite'),**limits).close()
    DurableMemory(str(directory/'memory.sqlite')).close()
    telemetry=Telemetry(str(directory/'spans.jsonl'),otlp_endpoint)
    exported=set()
    import threading
    export_lock=threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def send(self,status,value,kind='application/json'):
            body=json.dumps(value,allow_nan=False).encode() if kind=='application/json' else value.encode()
            self.send_response(status)
            self.send_header('Content-Type',kind)
            self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store')
            self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'")
            self.end_headers()
            self.wfile.write(body)
        def route(self):
            path=urlparse(self.path)
            if self.command=='GET' and path.path=='/':
                return self.send(200,Path(__file__).with_name('dashboard.html').read_text(),'text/html; charset=utf-8')
            role=None
            header=self.headers.get('Authorization','')
            for candidate,token in tokens.items():
                if hmac.compare_digest(header,'Bearer '+token): role=candidate
            if role is None: return self.send(403,{'error':'credential required'})
            coordinator=Coordinator(str(directory/'runs.sqlite'),**limits)
            memory=DurableMemory(str(directory/'memory.sqlite'))
            try:
                if self.command=='POST':
                    length=int(self.headers.get('Content-Length','0'))
                    if not 0<length<=1024*1024: raise ValueError('invalid body length')
                    body=json.loads(self.rfile.read(length))
                    if path.path.startswith('/api/workers/'):
                        if role!='worker': raise PermissionError('worker role required')
                        op=path.path.split('/')[-1]
                        if op=='register': result=coordinator.register(**body)
                        elif op=='claim': result=coordinator.claim(**body)
                        elif op=='heartbeat': result=coordinator.heartbeat(**body)
                        elif op=='complete': result=coordinator.complete(**body)
                        else: raise ValueError('unknown worker operation')
                    else:
                        if role!='operator': raise PermissionError('operator role required')
                        if path.path=='/api/runs': result=coordinator.submit(**body)
                        elif path.path.endswith('/patch'): result=coordinator.patch(path.path.split('/')[3],**body)
                        elif path.path.endswith('/cancel'): result=coordinator.cancel(path.path.split('/')[3],body.get('task_id'))
                        elif path.path=='/api/memory':
                            fields=dict(body['experience'])
                            fields['intervention_evidence']=[Evidence(**e) for e in fields['intervention_evidence']]
                            result=memory.create(Experience(**fields),body.get('category','causal'))
                        elif path.path=='/api/memory/transition': result=memory.transition(**body)
                        elif path.path=='/api/memory/rollback': result=memory.rollback(**body)
                        elif path.path=='/api/memory/drift': result=memory.invalidate_drift(body['environment_version'])
                        else: raise ValueError('unknown route')
                else:
                    if role=='worker': raise PermissionError('worker cannot read control plane')
                    query=parse_qs(path.query)
                    if path.path=='/api/runs': result=coordinator.runs()
                    elif path.path=='/api/workers':
                        result=[{k:v for k,v in w.items() if k!='session'} for w in coordinator.workers()]
                    elif path.path=='/api/memory': result=memory.list()
                    elif path.path.startswith('/api/memory/'):
                        result=memory.history(path.path.split('/')[3])
                    elif path.path=='/api/policies':
                        # Durable approval registry stays authoritative. This API
                        # only inspects it, never approves or promotes policies.
                        import sqlite3
                        db_path=directory/'policies.sqlite'
                        result=[]
                        if db_path.exists():
                            db=sqlite3.connect(f'file:{db_path}?mode=ro',uri=True)
                            try: result=[json.loads(r[0]) for r in db.execute('SELECT body FROM deployments ORDER BY version')]
                            finally: db.close()
                    elif path.path.startswith('/api/runs/'):
                        parts=path.path.split('/')
                        run=coordinator.get(parts[3])
                        view=parts[4] if len(parts)>4 else 'state'
                        events=coordinator.events(run['id'],int(query.get('after',['0'])[0]))
                        if view=='events' or view=='timeline': result=events
                        elif view=='patches': result=[e for e in events if e['type']=='graph_patch']
                        elif view=='causal': result=run['metadata'].get('causal_graph',{'nodes':[],'edges':[]})
                        elif view=='experiments': result=[r for r in coordinator.runs() if r['metadata'].get('baseline_run_id')==run['id']]
                        elif view in {'graph','state'}: result=run
                        else: raise ValueError('unknown run view')
                    else: raise ValueError('unknown route')
                # Export committed events once per service lifetime. Durable event
                # sequence IDs allow collectors to deduplicate after restart.
                with export_lock:
                    for run in coordinator.runs():
                        for event in coordinator.events(run['id']):
                            identity=(run['id'],event['sequence'])
                            if identity not in exported:
                                telemetry.record(event)
                                exported.add(identity)
                self.send(200,result)
            except PermissionError as exc: self.send(403,{'error':str(exc)})
            except (ValueError,KeyError,TypeError,IndexError) as exc: self.send(400,{'error':str(exc)})
            finally:
                coordinator.close()
                memory.close()
        do_GET=route
        do_POST=route
    server=ThreadingHTTPServer((host,port),Handler)
    server.telemetry=telemetry
    return server


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--directory',default='.agent-service')
    parser.add_argument('--credentials',required=True,help='JSON reader/operator/worker token file')
    parser.add_argument('--init-credentials',action='store_true')
    parser.add_argument('--host',default='127.0.0.1')
    parser.add_argument('--port',type=int,default=3000)
    parser.add_argument('--otlp-endpoint')
    args=parser.parse_args()
    if args.init_credentials:
        import os
        path=Path(args.credentials)
        path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        tokens={role:secrets.token_urlsafe(32) for role in ('reader','operator','worker')}
        for target,body in [(path,json.dumps(tokens))]+[(path.parent/(role+'.token'),value) for role,value in tokens.items()]:
            fd=os.open(str(target),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
            with os.fdopen(fd,'w') as handle: handle.write(body)
        print('Created owner-only service credentials at '+str(path))
        return
    server=make_server(args.directory,json.loads(Path(args.credentials).read_text()),args.host,args.port,otlp_endpoint=args.otlp_endpoint)
    print(f'Agent API listening on {args.host}:{server.server_port}',flush=True)
    try: server.serve_forever()
    finally:
        server.server_close()
        server.telemetry.close()

if __name__=='__main__': main()
