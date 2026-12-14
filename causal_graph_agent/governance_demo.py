"""Ephemeral integration demonstration. Approval is a TEST reviewer identity.

This command cannot promote a production registry: all credentials, keys and
state are created in a temporary directory and removed after the demonstration.
"""
import argparse
import base64
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from .approval_service import Credentials, ROLES, initialize, make_server
from .promotion import Authority


def demonstrate():
    with tempfile.TemporaryDirectory(prefix='cga-governance-test-') as folder:
        root=Path(folder)
        config=json.loads(initialize(root/'test-credentials').read_text())
        authority=Authority(str(root/'test-registry.sqlite'),base64.b64decode(config['evaluator_public_key']),config['suite_digest'])
        server=make_server(authority,Credentials(config['credentials']))
        thread=threading.Thread(target=server.serve_forever,daemon=True)
        thread.start()
        tokens={role:(root/'test-credentials'/(role+'.token')).read_text() for role in ROLES}
        rejected=[]
        def http(method,path,role,body=None):
            req=Request(f'http://127.0.0.1:{server.server_port}'+path,
                data=json.dumps(body).encode() if body is not None else None,method=method,
                headers={'Authorization':'Bearer '+tokens.get(role,'invalid'),'Content-Type':'application/json'})
            with urlopen(req,timeout=10) as response: return json.load(response)
        def expected_rejection(path,role,body):
            try: http('POST',path,role,body)
            except HTTPError as exc:
                if exc.code!=403: raise
                rejected.append({'path':path,'role':role,'reason':json.loads(exc.read())['error']})
            else: raise AssertionError('unauthorized operation was accepted')
        def evaluate(request,name):
            request_file=root/(name+'-request.json')
            receipt_file=root/(name+'-receipt.json')
            report_file=root/(name+'-report.json')
            request_file.write_text(json.dumps(request))
            result=subprocess.run([sys.executable,'-m','causal_graph_agent.evaluation.worker',
                '--request',str(request_file),'--private-key',str(root/'test-credentials'/'evaluator-private.key'),
                '--output',str(receipt_file),'--report',str(report_file)],
                capture_output=True,text=True,timeout=65,check=True)
            return json.loads(receipt_file.read_text()),json.loads(report_file.read_text())
        try:
            expected_rejection('/candidates','proposer',{'changes':{'permissions':'unrestricted'}})
            candidate=http('POST','/candidates','proposer',{'changes':{'planning_strategy':'full_agent'}})
            request=http('GET',f"/evaluation-request?id={candidate['id']}",'evaluator')
            receipt,evaluation=evaluate(request,'promotion')
            forged=json.loads(json.dumps(receipt))
            forged['payload']['after']=100
            expected_rejection('/receipts','evaluator',{'receipt':forged})
            accepted=http('POST','/receipts','evaluator',{'receipt':receipt})
            expected_rejection('/promote','operator',{'candidate_id':candidate['id']})
            expected_rejection('/approve','proposer',{'candidate_id':candidate['id'],'receipt_digest':accepted['receipt_digest']})
            # Only this ephemeral TEST identity is auto-approved by the fixture.
            http('POST','/approve','reviewer',{'candidate_id':candidate['id'],'receipt_digest':accepted['receipt_digest']})
            deployment=http('POST','/promote','operator',{'candidate_id':candidate['id']})
            expected_rejection('/promote','operator',{'candidate_id':candidate['id']})
            monitor_request=http('GET','/monitor-request?scenario=context_drift','monitor')
            monitor_receipt,monitor_evaluation=evaluate(monitor_request,'monitor')
            rollback=http('POST','/monitor','monitor',{'receipt':monitor_receipt})
            if rollback.get('rollback_of')!=deployment['version']: raise AssertionError('drift did not roll back')
            http('POST','/stop','operator',{})
            expected_rejection('/candidates','proposer',{'changes':{'planning_strategy':'react'}})
            events=[json.loads(row[0]) for row in authority.db.execute('SELECT body FROM audit ORDER BY seq')]
            return {'test_only':True,'approval_source':'Automated ephemeral test reviewer; no real human or production approval.',
                'suite_digest':config['suite_digest'],'evaluator_public_key':config['evaluator_public_key'],
                'promotion_receipt':receipt,'monitor_receipt':monitor_receipt,
                'deployment':deployment,'rollback':rollback,'rejections':rejected,
                'audit_valid':authority.verify_audit(),'audit':events,
                'promotion_evaluation':evaluation,'monitor_evaluation':monitor_evaluation,
                'metrics':{'rejected_unauthorized_or_unsafe_operations':len(rejected),
                    'approval_bypass_accepted':0,'automatic_rollback_success':True,
                    'heldout_utility_improvement':receipt['payload']['after']-receipt['payload']['before'],
                    'negative_transfer_rate':receipt['payload']['negative_transfer_rate'],
                    'promotion_regressions':receipt['payload']['regressions'],
                    'policy_improvement_tool_calls':receipt['payload']['evaluation_tool_calls']+receipt['payload']['development_tool_calls']}}
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
            authority.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',default='results/governance-validation.json')
    args=parser.parse_args()
    report=demonstrate()
    target=Path(args.output)
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(report,indent=2))
    print(json.dumps(report['metrics'],indent=2))
    print('Test registry only: reviewer approval is simulated.')

if __name__=='__main__': main()
