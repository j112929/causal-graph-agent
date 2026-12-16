import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from causal_graph_agent.distributed import Coordinator


def nodes():
    return [{'id':'a','action':'constant','writes':['a'],'args':{'value':2}},
            {'id':'b','action':'constant','writes':['b'],'args':{'value':3}},
            {'id':'sum','action':'add','reads':['a','b'],'writes':['total'],'dependencies':['a','b']}]


class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.folder=tempfile.TemporaryDirectory()
        self.path=str(Path(self.folder.name)/'cluster.sqlite')
        self.now=100.
        self.c=Coordinator(self.path,clock=lambda:self.now)
        self.w=self.c.register('worker',{'cpu':2},['production','experiment'])
    def tearDown(self):
        self.c.close()
        self.folder.cleanup()
    def claim(self): return self.c.claim(self.w['id'],self.w['session'])
    def binding(self,job):
        return {'run_id':job['run_id'],'task_id':job['task_id'],'worker_id':self.w['id'],
                'session':self.w['session'],'token':job['lease']['token']}

    def test_parallel_claim_dependency_and_duplicate_completion(self):
        run=self.c.submit(nodes())
        a,b=self.claim(),self.claim()
        self.assertEqual({a['task_id'],b['task_id']},{'a','b'})
        self.assertIsNone(self.claim())
        for job,value in ((a,2),(b,3)):
            payload={'outputs':{job['task_id']:value}}
            self.c.complete(**self.binding(job),**payload)
            self.assertFalse(self.c.complete(**self.binding(job),**payload)['applied'])
        job=self.claim()
        self.assertEqual(job['inputs'],{'a':2,'b':3})
        self.c.complete(**self.binding(job),outputs={'total':5})
        self.assertEqual(self.c.get(run['id'])['state']['total'],5)
        self.assertEqual(len([e for e in self.c.events(run['id']) if e['type']=='task_finished']),3)

    def test_restart_expiration_retry_key_and_stale_worker(self):
        run=self.c.submit(nodes()[:1])
        job=self.claim()
        self.c.close()
        self.now+=2
        self.c=Coordinator(self.path,clock=lambda:self.now)
        replacement=self.claim()
        self.assertNotEqual(job['lease']['token'],replacement['lease']['token'])
        self.assertEqual(job['action_id'],replacement['action_id'])
        with self.assertRaises(PermissionError): self.c.complete(**self.binding(job),outputs={'a':9})
        self.c.complete(**self.binding(replacement),outputs={'a':2})
        self.assertEqual(self.c.get(run['id'])['state']['a'],2)

    def test_heartbeat_deadline_and_retry_exhaustion(self):
        self.c.submit([{'id':'a','action':'constant','writes':['a'],'timeout':2,'retries':0}])
        job=self.claim()
        self.now+=.8
        lease=self.c.heartbeat(**self.binding(job))
        self.assertGreater(lease['expires_at'],job['lease']['expires_at'])
        self.now+=1.3
        with self.assertRaises(PermissionError): self.c.heartbeat(**self.binding(job))
        self.assertIsNone(self.claim())
        self.assertEqual(self.c.runs()[0]['tasks']['a']['status'],'FAILED')

    def test_atomic_patch_versions_reuse_and_cycle_rejection(self):
        run=self.c.submit(nodes())
        job=self.claim()
        self.c.complete(**self.binding(job),outputs={'a':2})
        b=self.claim()
        patched=self.c.patch(run['id'],1,[{'operation':'INVALIDATE_NODE','task_id':'b'}])
        self.assertEqual(patched['tasks']['a']['status'],'SUCCEEDED')
        with self.assertRaises(PermissionError): self.c.complete(**self.binding(b),outputs={'b':8})
        with self.assertRaises(ValueError): self.c.patch(run['id'],1,[])
        with self.assertRaises(ValueError): self.c.patch(run['id'],2,[{'operation':'ADD_EDGE','task_id':'a','dependency':'sum'}])
        self.assertEqual(self.c.get(run['id'])['version'],2)

    def test_cancel_and_worker_registration_fence(self):
        run=self.c.submit(nodes())
        job=self.claim()
        self.c.cancel(run['id'],'a')
        with self.assertRaises(PermissionError): self.c.complete(**self.binding(job),outputs={'a':2})
        self.assertEqual(self.c.get(run['id'])['tasks']['sum']['status'],'CANCELLED')
        self.c.register('worker')
        with self.assertRaises(PermissionError): self.claim()

    def test_backpressure_resource_and_experiment_isolation(self):
        small=Coordinator(str(Path(self.folder.name)/'small.sqlite'),max_pending=2)
        try:
            with self.assertRaises(ValueError): small.submit(nodes())
        finally: small.close()
        self.c.submit([{'id':'heavy','action':'constant','resources':{'cpu':10}}])
        self.assertIsNone(self.claim())
        production=self.c.submit(nodes()[:1])
        experiment=self.c.submit(nodes()[:1],namespace='experiment',metadata={'baseline_run_id':production['id']})
        p,e=self.claim(),self.claim()
        self.assertNotEqual(p['run_id'],e['run_id'])
        self.c.complete(**self.binding(e),outputs={'a':55})
        self.assertNotIn('a',self.c.get(production['id'])['state'])
        self.assertEqual(self.c.get(experiment['id'])['state']['a'],55)

    def test_declared_writes_and_fail_propagation(self):
        run=self.c.submit(nodes()[:1])
        job=self.claim()
        with self.assertRaises(ValueError): self.c.complete(**self.binding(job),outputs={'secret':1})
        self.c.complete(**self.binding(job),error='worker exception')
        retry=self.claim()
        self.c.complete(**self.binding(retry),error='still failing')
        self.assertEqual(self.c.get(run['id'])['tasks']['a']['status'],'FAILED')
