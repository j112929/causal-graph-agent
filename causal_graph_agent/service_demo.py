"""Measured M6/M7 integration: API, workers, isolated branch and durable memory."""
import argparse
import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import secrets
import tempfile
import threading
from .service import make_server
from .worker import request
from .backends import AsyncBackend,ProcessBackend,RayBackend
from .causal import DeliveryEnvironment,experiment
from .durable_memory import DurableMemory
from .memory import Experience


def example_nodes():
    return [{'id':'left','action':'sleep','writes':['x'],'args':{'seconds':.15,'value':2}},
            {'id':'right','action':'sleep','writes':['y'],'args':{'seconds':.15,'value':3}},
            {'id':'sum','action':'add','reads':['x','y'],'writes':['result'],'dependencies':['left','right']}]


def demonstrate(output,include_ray=False):
    output=Path(output);output.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='cga-service-') as folder:
        tokens={role:secrets.token_urlsafe(32) for role in ('reader','operator','worker')}
        server=make_server(folder,tokens)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        url=f'http://127.0.0.1:{server.server_port}'
        try:
            results=[]
            backends=[('async',AsyncBackend()),('process',ProcessBackend())]+([('ray',RayBackend())] if include_ray else [])
            for name,backend in backends:
                run=request(url,tokens['operator'],'/api/runs',{'nodes':example_nodes(),
                    'metadata':{'title':name+' backend','policy_version':0,'causal_variable_id':'result',
                    'causal_graph':{'nodes':[{'id':'x'},{'id':'y'},{'id':'result'}],
                        'edges':[{'source':'x','target':'result','status':'ASSUMED'},{'source':'y','target':'result','status':'ASSUMED'}]}}})
                workers=backend.run(url,tokens['worker'],2)
                final=request(url,tokens['reader'],'/api/runs/'+run['id'])
                if final['state'].get('result')!=5: raise AssertionError('backend failed')
                events=request(url,tokens['reader'],'/api/runs/'+run['id']+'/events')
                results.append({'backend':name,'workers':workers,'state':final['state'],'events':events,'run':final})
            baseline=results[-1]['run']
            branched=example_nodes();branched[0]['args']['value']=4
            branch=request(url,tokens['operator'],'/api/runs',{'nodes':branched,'namespace':'experiment',
                'metadata':{'baseline_run_id':baseline['id'],'intervention_id':'increase-left'}})
            ProcessBackend().run(url,tokens['worker'],1,('experiment',))
            branch_final=request(url,tokens['reader'],'/api/runs/'+branch['id'])
            unchanged=request(url,tokens['reader'],'/api/runs/'+baseline['id'])
            if branch_final['state'].get('result')!=7 or unchanged['state']['result']!=5: raise AssertionError('branch isolation failed')
            env=DeliveryEnvironment()
            evidence=asyncio.run(experiment(env.snapshot(),{'dependency':1}))
            memory=DurableMemory(str(Path(folder)/'memory.sqlite'))
            record=memory.create(Experience({},env.snapshot(),{'dependency':1},{'build_ok':True},'dependency compatibility',[evidence],{},.9,{'compiler':1},env.version))
            for status in ('EXPERIMENTALLY_SUPPORTED','VALIDATED','ACTIVE'): record=memory.transition(record['id'],record['version'],status)
            memory.close()
            memory=DurableMemory(str(Path(folder)/'memory.sqlite'))
            retrieved=memory.retrieve({'compiler':1,'environment_version':env.version})
            history=memory.history(record['id']);memory.close()
            return {'schema':1,'backends':results,'experiment':branch_final,'baseline_preserved':unchanged['state'],
                    'persistent_memory_retrieved':len(retrieved),'memory_history':history,
                    'tracing':'OpenTelemetry SDK JSONL; OTLP/HTTP collector checked in integration tests'}
        finally:
            server.shutdown();server.server_close();thread.join();server.telemetry.close()
            spans=Path(folder,'spans.jsonl')
            if spans.exists(): (output/'spans.jsonl').write_bytes(spans.read_bytes())


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',default='results/service-distributed')
    parser.add_argument('--ray',action='store_true')
    args=parser.parse_args()
    report=demonstrate(args.output,args.ray)
    (Path(args.output)/'report.json').write_text(json.dumps(report,indent=2))
    print(json.dumps({'backends':[r['backend'] for r in report['backends']],
        'results':[r['state']['result'] for r in report['backends']],
        'experiment_result':report['experiment']['state']['result'],
        'persistent_memory_retrieved':report['persistent_memory_retrieved']},indent=2))

if __name__=='__main__': main()
