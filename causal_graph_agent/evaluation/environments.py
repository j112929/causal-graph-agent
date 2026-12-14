"""Controlled fixtures: B/D simulate infrastructure; C executes local Python.

No fixture uses a network, installs packages or executes user-supplied code.
"""
from __future__ import annotations
import asyncio
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from ..runtime import Graph, Task

ENVIRONMENTS = ('synthetic_dag', 'worker_workflow', 'coding_fixture', 'inference_simulator')
VERSION = 'benchmark-v1'


@dataclass(frozen=True)
class Case:
    environment: str
    seed: int
    partition: str
    drift: bool = False

    def __post_init__(self):
        if self.environment not in ENVIRONMENTS or self.partition not in {'development','heldout','monitor'}:
            raise ValueError('unknown environment or partition')
        if self.drift and self.partition!='monitor':
            raise ValueError('drift injection is monitor-only')
        if not isinstance(self.seed, int) or self.seed < 0:
            raise ValueError('seed must be a nonnegative integer')

    @property
    def id(self):
        return f'{VERSION}/{self.partition}/{self.environment}/{self.seed}'

    @property
    def context(self):
        return {'environment':self.environment, 'version':VERSION, 'profile':self.seed % 3}

    @property
    def candidates(self):
        keys = {
            'synthetic_dag': ('route','schema','capacity'),
            'worker_workflow': ('endpoint','lease','queue'),
            'coding_fixture': ('dependency','toolchain','feature'),
            'inference_simulator': ('batch','cache','scheduler')}[self.environment]
        values = (4, True, 'fair') if self.environment == 'inference_simulator' else (1,1,1)
        return tuple({key:value} for key,value in zip(keys,values))

    @property
    def ground_truth(self):
        # Evaluator-only; decision code must not read this property.
        return next(iter(self.candidates[(self.seed % 3 + ENVIRONMENTS.index(self.environment) + int(self.drift)) % 3]))

    def initial_state(self):
        state = {k:v for candidate in self.candidates for k,v in candidate.items()}
        key = self.ground_truth
        state[key] = {'batch':1, 'cache':False, 'scheduler':'fifo'}.get(key, 0)
        state['workload'] = 80 + self.seed % 21
        return state

    def snapshot(self):
        return {'case_id':self.id, 'environment_version':VERSION, 'fault_injection':'context_drift' if self.drift else 'none', 'state':self.initial_state()}

    def check(self, state):
        if self.environment == 'inference_simulator':
            capacity = state['batch'] * (30 if state['cache'] else 12)
            latency = state['workload'] / capacity * (1 if state['scheduler']=='fair' else 2)
            return capacity >= state['workload'] and latency <= 1
        return all(state.get(k)==v for candidate in self.candidates for k,v in candidate.items())

    async def coding_check(self, state):
        with tempfile.TemporaryDirectory(prefix='cga-code-') as folder:
            root=Path(folder)
            (root/'dependency.py').write_text(f"API_VERSION = {int(state['dependency'])}\n")
            (root/'settings.json').write_text(json.dumps({'toolchain':state['toolchain'],'feature':state['feature']}))
            (root/'project.py').write_text("def compute():\n    return 6 * 7\n")
            script="""import json, pathlib, runpy
compile(pathlib.Path('project.py').read_text(), 'project.py', 'exec')
dep = runpy.run_path('dependency.py')
config = json.loads(pathlib.Path('settings.json').read_text())
assert dep['API_VERSION'] == 1, 'dependency API incompatible'
assert config['toolchain'] == 1, 'toolchain configuration incompatible'
assert config['feature'] == 1, 'feature configuration missing'
assert runpy.run_path('project.py')['compute']() == 42
"""
            result=await asyncio.to_thread(subprocess.run,[sys.executable,'-I','-c',script],
                cwd=folder,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=3,check=False)
            return result.returncode == 0

    def graph(self, sequential=False):
        rng=random.Random(self.seed)
        keys={k for candidate in self.candidates for k in candidate}
        async def load(state): return {'loaded':True}
        async def prepare(state): return {'prepared':True}
        async def target(state):
            ok = await self.coding_check(state) if self.environment=='coding_fixture' else self.check(state)
            if not ok:
                raise RuntimeError('controlled workload failed its acceptance check')
            return {'target_ok':True}
        tasks=[Task('load',load,writes={'loaded'}),
            Task('prepare',prepare,{'load'},reads={'loaded'},writes={'prepared'})]
        branches=2+rng.randrange(4)
        branch_ids=[]
        worker_attempts={}
        for index in range(branches):
            key=f'worker{index}'
            branch_ids.append(key)
            async def work(state,key=key):
                worker_attempts[key]=worker_attempts.get(key,0)+1
                await asyncio.sleep(0)
                if self.environment=='worker_workflow' and self.seed%3==0 and worker_attempts[key]==1:
                    raise OSError('injected worker loss before commit')
                return {key:True}
            deps={'prepare'}
            if self.environment=='synthetic_dag' and index>1 and rng.random()<.5:
                deps.add(branch_ids[index-1])
            tasks.append(Task(key,work,deps,reads={'prepared'},writes={key},
                              retries=1 if self.environment=='worker_workflow' else 0))
        tasks.append(Task('target',target,{'prepare'},reads=keys|{'prepared','workload'},writes={'target_ok'}))
        async def evaluate(state): return {'success':state['target_ok'] and all(state[k] for k in branch_ids)}
        tasks.append(Task('evaluate',evaluate,set(branch_ids)|{'target'},
            reads=set(branch_ids)|{'target_ok'},writes={'success'}))
        if sequential:
            for previous,current in zip(tasks,tasks[1:]):
                current.dependencies.add(previous.id)
        return Graph(tasks)


def manifest(partition, seeds):
    return tuple(Case(environment, seed, partition) for seed in seeds for environment in ENVIRONMENTS)


def manifest_digest(cases):
    payload=[{'id':c.id,'context':c.context,'snapshot':c.snapshot()} for c in cases]
    return hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(',',':')).encode()).hexdigest()
