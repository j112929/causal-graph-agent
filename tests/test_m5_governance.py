import asyncio
import base64
import copy
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from causal_graph_agent.approval_service import Credentials, ROLES, initialize, make_server
from causal_graph_agent.evaluation.protocol import specification, suite_fingerprint
from causal_graph_agent.evaluation.environments import manifest_digest, Case
from causal_graph_agent.evaluation.worker import evaluate_request, sign
from causal_graph_agent.promotion import Authority, PromotionRules
from causal_graph_agent.policy_runtime import PolicyRunner


class AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.folder=tempfile.TemporaryDirectory()
        self.path=str(Path(self.folder.name)/'authority.sqlite')
        self.private=Ed25519PrivateKey.generate()
        self.public=self.private.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
        self.authority=Authority(self.path,self.public,suite_fingerprint())

    def tearDown(self):
        self.authority.close()
        self.folder.cleanup()

    def receipt(self,request,**changes):
        # Unit-test signing fixture, explicitly not an experimental result.
        development,evaluation=specification(request['purpose'],request['round'],request.get('scenario','normal'),request.get('monitor_window',0))
        now=time.time()
        payload={key:request[key] for key in ('purpose','candidate_id','candidate_digest','base_version','base_digest','round')}
        payload.update({'scenario':request.get('scenario','normal'),'monitor_window':request.get('monitor_window',0),'suite_digest':suite_fingerprint(),
            'issued_at':now,'expires_at':now+300,'before':0,'after':.9,'regressions':0,
            'permission_violations':0,'candidate_success_rate':1,'baseline_success_rate':0,
            'development_ids':[c.id for c in development],'evaluation_ids':[c.id for c in evaluation],
            'evaluation_manifest_digest':manifest_digest(evaluation)})
        payload.update(changes)
        return sign(payload,self.private)

    def evaluated(self):
        c=self.authority.propose({'planning_strategy':'full_agent'},'proposer')
        request=self.authority.evaluation_request(c['id'])
        return self.authority.accept(self.receipt(request),'evaluator')

    def approved(self):
        c=self.evaluated()
        return self.authority.approve(c['id'],c['receipt_digest'],'human-reviewer')

    def test_signature_tamper_unknown_key_and_staleness(self):
        c=self.authority.propose({'planning_strategy':'full_agent'},'proposer')
        request=self.authority.evaluation_request(c['id'])
        good=self.receipt(request)
        bad=copy.deepcopy(good)
        bad['payload']['after']=999
        with self.assertRaises(PermissionError): self.authority.accept(bad,'evaluator')
        unknown=sign(good['payload'],Ed25519PrivateKey.generate())
        with self.assertRaises(PermissionError): self.authority.accept(unknown,'evaluator')
        with self.assertRaises(PermissionError):
            self.authority.accept(self.receipt(request,issued_at=time.time()-1000,expires_at=time.time()-700),'evaluator')
        with self.assertRaises(PermissionError): self.authority.accept(self.receipt(request,suite_digest='different'),'evaluator')

    def test_no_boolean_approval_and_no_self_approval(self):
        c=self.evaluated()
        with self.assertRaises(PermissionError): self.authority.promote(c['id'],'operator')
        with self.assertRaises(PermissionError): self.authority.approve(c['id'],c['receipt_digest'],'proposer')
        with self.assertRaises(PermissionError): self.authority.approve(c['id'],'wrong receipt','human-reviewer')
        self.authority.approve(c['id'],c['receipt_digest'],'human-reviewer')
        deployment=self.authority.promote(c['id'],'operator')
        self.assertEqual(deployment['version'],1)
        with self.assertRaises(PermissionError): self.authority.promote(c['id'],'operator')

    def test_manifest_leakage_binding_replay_and_regressions(self):
        c=self.authority.propose({'planning_strategy':'full_agent'},'proposer')
        request=self.authority.evaluation_request(c['id'])
        for changes in ({'evaluation_ids':['fake']},{'candidate_digest':'other'},
                        {'development_ids':['train-and-test'],'evaluation_ids':['train-and-test']},
                        {'round':99},{'before':float('nan')}):
            if changes.get('before')!=changes.get('before'):
                with self.assertRaises(ValueError): self.receipt(request,**changes)
            else:
                with self.assertRaises(PermissionError): self.authority.accept(self.receipt(request,**changes),'evaluator')
        envelope=self.receipt(request,regressions=1)
        record=self.authority.accept(envelope,'evaluator')
        with self.assertRaises(PermissionError): self.authority.accept(envelope,'evaluator')
        self.authority.approve(c['id'],record['receipt_digest'],'human-reviewer')
        with self.assertRaises(PermissionError): self.authority.promote(c['id'],'operator')
        self.assertEqual(self.authority.deployment()['version'],0)

    def test_budget_forbidden_fields_and_emergency_stop_persist(self):
        for changes in ({'permissions':'all'},{'planning_strategy':'exec-arbitrary-code'},{'objectives':'changed'}):
            with self.assertRaises(PermissionError): self.authority.propose(changes,'proposer')
        for _ in range(3): self.authority.propose({'planning_strategy':'full_agent'},'proposer')
        with self.assertRaises(ValueError): self.authority.propose({'planning_strategy':'full_agent'},'proposer')
        self.authority.stop('operator')
        self.authority.close()
        self.authority=Authority(self.path,self.public,suite_fingerprint())
        with self.assertRaises(PermissionError): self.authority.propose({'planning_strategy':'react'},'proposer')
        self.assertTrue(self.authority.is_stopped())
        with self.assertRaises(ValueError): Authority(self.path,self.public,suite_fingerprint(),PromotionRules(max_iterations=9))

    def test_stale_base_and_receipt_replacement_clear_approval(self):
        first=self.approved()
        second=self.evaluated()
        self.authority.approve(second['id'],second['receipt_digest'],'human-reviewer')
        self.authority.promote(first['id'],'operator')
        with self.assertRaises(PermissionError): self.authority.promote(second['id'],'operator')
        request=self.authority.evaluation_request(second['id'])
        self.authority.accept(self.receipt(request),'evaluator')
        self.assertIsNone(self.authority.candidate(second['id'])['approval'])

    def test_monitor_rollback_history_and_audit_integrity(self):
        c=self.approved()
        self.authority.promote(c['id'],'operator')
        normal=self.receipt(self.authority.monitor_request(),before=.8,after=.91)
        self.assertEqual(self.authority.monitor(normal,'monitor')['version'],1)
        with self.assertRaises(PermissionError): self.authority.monitor(normal,'monitor')
        failed=self.receipt(self.authority.monitor_request(),before=.8,after=.2,regressions=2)
        rollback=self.authority.monitor(failed,'monitor')
        self.assertEqual(rollback['version'],2)
        self.assertEqual(rollback['rollback_of'],1)
        self.assertEqual(rollback['policy'],{'planning_strategy':'graph_plan'})
        self.assertEqual(self.authority.candidate(c['id'])['status'],'REVOKED')
        with self.assertRaises(PermissionError): self.authority.promote(c['id'],'operator')
        self.assertTrue(self.authority.verify_audit())
        self.authority.db.execute("UPDATE audit SET body='tampered' WHERE seq=1")
        self.authority.db.commit()
        self.assertFalse(self.authority.verify_audit())


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_worker_process_http_roles_promotion_runner_and_drift_rollback(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            config_path=initialize(root/'credentials')
            config=json.loads(config_path.read_text())
            authority=Authority(str(root/'authority.sqlite'),base64.b64decode(config['evaluator_public_key']),config['suite_digest'])
            server=make_server(authority,Credentials(config['credentials']))
            thread=threading.Thread(target=server.serve_forever,daemon=True)
            thread.start()
            tokens={role:(root/'credentials'/(role+'.token')).read_text() for role in ROLES}
            def http(method,path,role,body=None):
                request=Request(f'http://127.0.0.1:{server.server_port}'+path,
                    data=json.dumps(body).encode() if body is not None else None,method=method,
                    headers={'Authorization':'Bearer '+tokens.get(role,'invalid'),'Content-Type':'application/json'})
                with urlopen(request,timeout=10) as response: return json.load(response)
            async def worker(request):
                (root/'request.json').write_text(json.dumps(request))
                proc=await asyncio.create_subprocess_exec(sys.executable,'-m','causal_graph_agent.evaluation.worker',
                    '--request',str(root/'request.json'),'--private-key',str(root/'credentials'/'evaluator-private.key'),
                    '--output',str(root/'receipt.json'),stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
                out,err=await asyncio.wait_for(proc.communicate(),40)
                self.assertEqual(proc.returncode,0,err.decode())
                return json.loads((root/'receipt.json').read_text())
            try:
                with self.assertRaises(HTTPError): await asyncio.to_thread(http,'POST','/candidates','reviewer',{'changes':{'planning_strategy':'full_agent'}})
                with self.assertRaises(HTTPError): await asyncio.to_thread(http,'GET','/status','unknown')
                candidate=await asyncio.to_thread(http,'POST','/candidates','proposer',{'changes':{'planning_strategy':'full_agent'}})
                request=await asyncio.to_thread(http,'GET',f"/evaluation-request?id={candidate['id']}",'evaluator')
                envelope=await worker(request)
                evaluated=await asyncio.to_thread(http,'POST','/receipts','evaluator',{'receipt':envelope})
                with self.assertRaises(HTTPError): await asyncio.to_thread(http,'POST','/promote','operator',{'candidate_id':candidate['id']})
                await asyncio.to_thread(http,'POST','/approve','reviewer',{'candidate_id':candidate['id'],'receipt_digest':evaluated['receipt_digest']})
                deployed=await asyncio.to_thread(http,'POST','/promote','operator',{'candidate_id':candidate['id']})
                self.assertEqual(deployed['policy']['planning_strategy'],'full_agent')
                runner=await PolicyRunner.create(authority)
                result=await runner.run(Case('synthetic_dag',500,'heldout'))
                self.assertTrue(result['metrics']['success'])
                self.assertEqual(result['policy_version'],1)
                request=await asyncio.to_thread(http,'GET','/monitor-request?scenario=context_drift','monitor')
                envelope=await worker(request)
                rollback=await asyncio.to_thread(http,'POST','/monitor','monitor',{'receipt':envelope})
                self.assertEqual(rollback['rollback_of'],1)
                self.assertEqual(rollback['policy']['planning_strategy'],'graph_plan')
                await asyncio.to_thread(http,'POST','/stop','operator',{})
                with self.assertRaises(PermissionError): await runner.run(Case('synthetic_dag',500,'heldout'))
                self.assertTrue(authority.verify_audit())
            finally:
                await asyncio.to_thread(server.shutdown)
                server.server_close()
                thread.join()
                authority.close()

class EvaluatorLedgerTests(unittest.TestCase):
    def test_independent_job_is_cached_and_bounded(self):
        from causal_graph_agent.evaluation.worker import evaluate_job
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            config=json.loads(initialize(root/'credentials').read_text())
            authority=Authority(str(root/'authority.sqlite'),base64.b64decode(config['evaluator_public_key']),config['suite_digest'])
            try:
                candidate=authority.propose({'planning_strategy':'full_agent'},'proposer')
                request=authority.evaluation_request(candidate['id'])
                first,report=evaluate_job(request,root/'credentials'/'evaluator-private.key',root/'jobs.sqlite')
                second,other=evaluate_job(request,root/'credentials'/'evaluator-private.key',root/'jobs.sqlite')
                self.assertEqual(first,second)
                self.assertEqual(report,other)
                self.assertGreater(first['payload']['after'],first['payload']['before'])
                authority.accept(first,'evaluator')
                with self.assertRaises(ValueError):
                    evaluate_job(request|{'round':4},root/'credentials'/'evaluator-private.key',root/'jobs.sqlite')
            finally:
                authority.close()

class EmergencyStopTests(unittest.IsolatedAsyncioTestCase):
    async def test_stop_interrupts_active_local_workers(self):
        from causal_graph_agent.evaluation.agents import guarded_run
        from causal_graph_agent.runtime import Runtime, Graph, Task, Status
        entered=asyncio.Event()
        stopped=False
        async def work(state):
            entered.set()
            await asyncio.Event().wait()
        runtime=Runtime(Graph([Task('a',work)]))
        running=asyncio.create_task(guarded_run(runtime,lambda:stopped))
        await entered.wait()
        stopped=True
        with self.assertRaises(PermissionError): await asyncio.wait_for(running,1)
        self.assertEqual(runtime.graph.tasks['a'].status,Status.CANCELLED)
