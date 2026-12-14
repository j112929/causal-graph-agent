"""Loopback-only authenticated approval HTTP service.

This is a local research service. Real multi-user deployment must run the
proposer, evaluator and reviewer under separate identities/filesystem permissions;
remote access requires a separately configured TLS/authentication gateway.
"""
import argparse
import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
from urllib.parse import parse_qs, urlparse
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from .evaluation.protocol import suite_fingerprint
from .promotion import Authority

ROLES={'proposer','evaluator','reviewer','operator','monitor'}


class Credentials:
    def __init__(self,records):
        if not records or any(r['role'] not in ROLES or not r['identity'] for r in records):
            raise ValueError('invalid identities')
        if len({r['token_hash'] for r in records})!=len(records):
            raise ValueError('roles must have separate credentials')
        self.records=records

    def authenticate(self,header):
        if not header.startswith('Bearer '): raise PermissionError('bearer credential required')
        hashed=hashlib.sha256(header[7:].encode()).hexdigest()
        matches=[r for r in self.records if hmac.compare_digest(r['token_hash'],hashed)]
        if len(matches)!=1: raise PermissionError('invalid bearer credential')
        return matches[0]


def make_server(authority,credentials,host='127.0.0.1',port=0):
    if host not in {'127.0.0.1','localhost'}:
        raise ValueError('service is loopback-only; use an authenticated TLS gateway for remote access')
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass  # Never log credentials or request bodies.

        def respond(self,status,body):
            data=json.dumps(body,allow_nan=False).encode()
            self.send_response(status)
            self.send_header('Content-Type','application/json')
            self.send_header('Content-Length',str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def dispatch(self):
            identity={'identity':'unauthenticated','role':None}
            try:
                identity=credentials.authenticate(self.headers.get('Authorization',''))
                path=urlparse(self.path)
                query=parse_qs(path.query)
                actor=identity['identity']
                if self.command=='GET':
                    if path.path=='/status':
                        result={'deployment':authority.deployment(),'audit_valid':authority.verify_audit()}
                    elif path.path=='/candidate':
                        result=authority.candidate(int(query['id'][0]))
                    elif path.path=='/evaluation-request':
                        result=authority.evaluation_request(int(query['id'][0]))
                    elif path.path=='/monitor-request':
                        result=authority.monitor_request(query.get('scenario',['normal'])[0])
                    else:
                        self.respond(404,{'error':'unknown route'})
                        return
                elif self.command=='POST':
                    routes={'/candidates':'proposer','/receipts':'evaluator','/approve':'reviewer',
                            '/promote':'operator','/monitor':'monitor','/stop':'operator'}
                    if path.path not in routes:
                        self.respond(404,{'error':'unknown route'})
                        return
                    if identity['role']!=routes[path.path]: raise PermissionError('role is not authorized for this action')
                    length=int(self.headers.get('Content-Length','0'))
                    if not 0<length<=1024*1024: raise ValueError('request body outside size limit')
                    body=json.loads(self.rfile.read(length))
                    if path.path=='/candidates': result=authority.propose(body['changes'],actor)
                    elif path.path=='/receipts': result=authority.accept(body['receipt'],actor)
                    elif path.path=='/approve': result=authority.approve(body['candidate_id'],body['receipt_digest'],actor)
                    elif path.path=='/promote': result=authority.promote(body['candidate_id'],actor)
                    elif path.path=='/monitor': result=authority.monitor(body['receipt'],actor)
                    else:
                        authority.stop(actor)
                        result={'stopped':True}
                else:
                    self.respond(405,{'error':'method not supported'})
                    return
                self.respond(200,result)
            except PermissionError as exc:
                authority.reject(identity['identity'],str(exc))
                self.respond(403,{'error':str(exc)})
            except (ValueError,KeyError,TypeError,OverflowError) as exc:
                authority.reject(identity['identity'],'invalid request')
                self.respond(400,{'error':'invalid request'})
        do_GET=dispatch
        do_POST=dispatch
    return HTTPServer((host,port),Handler)


def initialize(directory):
    directory=Path(directory)
    directory.mkdir(parents=True,exist_ok=True,mode=0o700)
    if any(directory.iterdir()): raise ValueError('credential directory must be empty')
    os.chmod(directory,0o700)
    def secret_file(name,data):
        fd=os.open(str(directory/name),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        with os.fdopen(fd,'wb') as handle: handle.write(data)
    private=Ed25519PrivateKey.generate()
    secret_file('evaluator-private.key',private.private_bytes(serialization.Encoding.Raw,
        serialization.PrivateFormat.Raw,serialization.NoEncryption()))
    public=private.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
    identities=[]
    for role in sorted(ROLES):
        token=secrets.token_urlsafe(32)
        secret_file(role+'.token',token.encode())
        identities.append({'role':role,'identity':role+'-local','token_hash':hashlib.sha256(token.encode()).hexdigest()})
    config={'evaluator_public_key':base64.b64encode(public).decode(),'credentials':identities,
            'suite_digest':suite_fingerprint()}
    secret_file('service.json',json.dumps(config,indent=2).encode())
    return directory/'service.json'


def main():
    parser=argparse.ArgumentParser()
    sub=parser.add_subparsers(dest='command',required=True)
    init=sub.add_parser('init')
    init.add_argument('--directory',required=True)
    serve=sub.add_parser('serve')
    serve.add_argument('--config',required=True)
    serve.add_argument('--database',required=True)
    serve.add_argument('--port',type=int,default=3001)
    args=parser.parse_args()
    if args.command=='init':
        print('Created local test credentials at '+str(initialize(args.directory)))
        print('Distribute the private evaluator key and reviewer token to separate trusted identities before non-test use.')
        return
    config=json.loads(Path(args.config).read_text())
    if config['suite_digest']!=suite_fingerprint(): raise ValueError('evaluation code changed; reviewed configuration update required')
    authority=Authority(args.database,base64.b64decode(config['evaluator_public_key']),config['suite_digest'])
    server=make_server(authority,Credentials(config['credentials']),port=args.port)
    print(f'Approval service listening on 127.0.0.1:{server.server_port}',flush=True)
    try: server.serve_forever()
    finally:
        server.server_close()
        authority.close()

if __name__=='__main__': main()
