import asyncio
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler,HTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from causal_graph_agent.causal import DeliveryEnvironment,experiment
from causal_graph_agent.memory import Experience
from causal_graph_agent.durable_memory import DurableMemory
from causal_graph_agent.service import make_server
from causal_graph_agent.backends import AsyncBackend,ProcessBackend
from causal_graph_agent.worker import request
from causal_graph_agent.telemetry import Telemetry
from test_m7_distributed import nodes


class MemoryTests(unittest.TestCase):
    def test_lifecycle_provenance_drift_rollback_and_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            path=str(Path(folder)/'memory.sqlite')
            env=DeliveryEnvironment()
            evidence=asyncio.run(experiment(env.snapshot(),{'dependency':1}))
            experience=Experience({},env.snapshot(),{'dependency':1},{'build_ok':True},'compatibility',[evidence],{},.9,{'compiler':1},env.version)
            memory=DurableMemory(path)
            record=memory.create(experience)
            with self.assertRaises(ValueError): memory.transition(record['id'],1,'ACTIVE')
            for state in ('EXPERIMENTALLY_SUPPORTED','VALIDATED','ACTIVE'):
                record=memory.transition(record['id'],record['version'],state)
            self.assertEqual(len(memory.retrieve({'compiler':1,'environment_version':env.version})),1)
            memory.close()
            memory=DurableMemory(path)
            self.assertEqual(len(memory.history(record['id'])),4)
            with self.assertRaises(ValueError): memory.transition(record['id'],1,'REVOKED')
            memory.invalidate_drift('delivery-v2')
            self.assertFalse(memory.retrieve({'compiler':1,'environment_version':env.version}))
            memory.transition(record['id'],5,'REVOKED')
            rolled=memory.rollback(record['id'],6,4)
            self.assertEqual(rolled['verification_status'],'CANDIDATE')
            self.assertFalse(memory.retrieve({'compiler':1,'environment_version':env.version}))
            memory.close()

    def test_unsupported_candidate_cannot_be_supported(self):
        with tempfile.TemporaryDirectory() as folder:
            memory=DurableMemory(str(Path(folder)/'m.sqlite'))
            record=memory.create(Experience({}, {}, {}, {},'guess',[],{},.99,{},'v1'))
            with self.assertRaises(ValueError): memory.transition(record['id'],1,'EXPERIMENTALLY_SUPPORTED')
            memory.close()


class ServiceTests(unittest.TestCase):
    def test_api_process_workers_graph_views_and_telemetry(self):
        with tempfile.TemporaryDirectory() as folder:
            tokens={'reader':'reader-secret','operator':'operator-secret','worker':'worker-secret'}
            server=make_server(folder,tokens)
            thread=threading.Thread(target=server.serve_forever,daemon=True)
            thread.start()
            url=f'http://127.0.0.1:{server.server_port}'
            try:
                with self.assertRaises(HTTPError): request(url,tokens['reader'],'/api/runs',{'nodes':nodes()})
                with self.assertRaises(HTTPError): request(url,tokens['worker'],'/api/runs')
                run=request(url,tokens['operator'],'/api/runs',{'nodes':nodes(),'metadata':{'title':'Test DAG','causal_graph':{'nodes':[{'id':'a'},{'id':'total'}],'edges':[{'source':'a','target':'total','status':'ASSUMED'}]}}})
                result=ProcessBackend().run(url,tokens['worker'],2)
                self.assertEqual(len(result),2)
                final=request(url,tokens['reader'],'/api/runs/'+run['id'])
                self.assertEqual(final['state']['total'],5)
                for view in ('graph','causal','timeline','patches','experiments'):
                    self.assertIsNotNone(request(url,tokens['reader'],f"/api/runs/{run['id']}/{view}"))
                self.assertEqual(len(request(url,tokens['reader'],'/api/workers')),2)
                self.assertTrue(Path(folder,'spans.jsonl').stat().st_size)
                spans=[json.loads(line) for line in Path(folder,'spans.jsonl').read_text().splitlines()]
                self.assertTrue(any(s['attributes'].get('run_id')==run['id'] for s in spans))
                other=request(url,tokens['operator'],'/api/runs',{'nodes':nodes()})
                AsyncBackend().run(url,tokens['worker'],2)
                self.assertEqual(request(url,tokens['reader'],'/api/runs/'+other['id'])['state']['total'],5)
            finally:
                server.shutdown();server.server_close();thread.join();server.telemetry.close()

    def test_real_otlp_http_protobuf_export(self):
        bodies=[]
        class Collector(BaseHTTPRequestHandler):
            def do_POST(self):
                bodies.append(self.rfile.read(int(self.headers['Content-Length'])))
                self.send_response(200);self.end_headers()
            def log_message(self,*args): pass
        server=HTTPServer(('127.0.0.1',0),Collector)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            telemetry=Telemetry(otlp_endpoint=f'http://127.0.0.1:{server.server_port}/v1/traces')
            telemetry.record({'type':'task_finished','run_id':'run','task_id':'a','graph_version':2,'state_version':1,'action_id':'act','causal_variable_id':'x','hypothesis_id':'h','intervention_id':'i','experiment_id':'e','reflection_id':'r','policy_version':3})
            telemetry.close()
            from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
            message=ExportTraceServiceRequest();message.ParseFromString(bodies[0])
            spans=message.resource_spans[0].scope_spans[0].spans
            self.assertEqual(spans[0].name,'task_finished')
            attrs={a.key for a in spans[0].attributes}
            self.assertTrue({'hypothesis_id','experiment_id','policy_version'}<=attrs)
        finally: server.shutdown();server.server_close();thread.join()

class WorkerIntegrationTests(unittest.TestCase):
    def test_process_death_then_recovery_and_real_parallelism(self):
        import subprocess,sys,time
        with tempfile.TemporaryDirectory() as folder:
            server=make_server(folder,{'reader':'r','operator':'o','worker':'w'},limits={'lease_seconds':.2})
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            url=f'http://127.0.0.1:{server.server_port}'
            child=None
            try:
                specs=[{'id':key,'action':'sleep','writes':[key],'args':{'seconds':.3,'value':True}} for key in ('a','b')]
                run=request(url,'o','/api/runs',{'nodes':specs})
                marker=Path(folder)/'claimed.json'
                script="""import json,sys,time
from pathlib import Path
from causal_graph_agent.worker import request
w=request(sys.argv[1],'w','/api/workers/register',{'key':'doomed'})
j=request(sys.argv[1],'w','/api/workers/claim',{'worker_id':'doomed','session':w['session']})
Path(sys.argv[2]).write_text(json.dumps(j))
time.sleep(20)
"""
                child=subprocess.Popen([sys.executable,'-c',script,url,str(marker)])
                deadline=time.monotonic()+5
                while not marker.exists() and time.monotonic()<deadline: time.sleep(.01)
                self.assertTrue(marker.exists())
                child.kill();child.wait()
                time.sleep(.25)
                ProcessBackend().run(url,'w',2)
                final=request(url,'r','/api/runs/'+run['id'])
                self.assertEqual(final['state'],{'a':True,'b':True})
                events=request(url,'r','/api/runs/'+run['id']+'/events')
                self.assertTrue(any(e['type']=='lease_expired' for e in events))
                starts=[e for e in events if e['type']=='task_started' and e['worker_id']!='doomed']
                ends=[e for e in events if e['type']=='task_finished']
                self.assertEqual(len(starts),2)
                self.assertLess(max(e['time'] for e in starts),min(e['time'] for e in ends))
            finally:
                if child is not None and child.poll() is None: child.kill();child.wait()
                server.shutdown();server.server_close();thread.join();server.telemetry.close()

    @unittest.skipUnless(__import__('importlib.util',fromlist=['find_spec']).find_spec('ray'),'optional Ray dependency is not installed')
    def test_real_ray_adapter(self):
        from causal_graph_agent.backends import RayBackend
        with tempfile.TemporaryDirectory() as folder:
            server=make_server(folder,{'reader':'r','operator':'o','worker':'w'})
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            url=f'http://127.0.0.1:{server.server_port}'
            try:
                run=request(url,'o','/api/runs',{'nodes':nodes()})
                result=RayBackend().run(url,'w',2)
                self.assertEqual(len(result),2)
                self.assertEqual(request(url,'r','/api/runs/'+run['id'])['state']['total'],5)
            finally: server.shutdown();server.server_close();thread.join();server.telemetry.close()
