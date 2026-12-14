import asyncio
import itertools
import json
import os
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from causal_graph_agent.runtime import EventLog, Graph, Runtime, Status, Task
from causal_graph_agent.tools import ExternalAction

async def noop(state): return {}


class DurableTests(unittest.IsolatedAsyncioTestCase):
    async def test_process_death_after_external_effect(self):
        # Real child-process death, between a provider commit and runtime commit.
        with tempfile.TemporaryDirectory() as folder:
            database=str(Path(folder)/'runtime.sqlite')
            provider=str(Path(folder)/'provider.sqlite')
            run_file=str(Path(folder)/'run.txt')
            script='''
import asyncio, os, sqlite3, sys
from pathlib import Path
from causal_graph_agent.runtime import EventLog, Graph, Runtime, Task
from causal_graph_agent.tools import ExternalAction
async def action(state,key):
    db=sqlite3.connect(sys.argv[2])
    db.execute('CREATE TABLE effects (key TEXT PRIMARY KEY, body TEXT)')
    with db: db.execute('INSERT INTO effects VALUES (?,?)',(key,'{"result": 1}'))
    os._exit(71)
r=Runtime(Graph([Task('external',ExternalAction(action,'test-v1',True),writes={'result'})]),log=EventLog(sys.argv[1]))
Path(sys.argv[3]).write_text(r.run_id)
asyncio.run(r.run())
'''
            result=subprocess.run([sys.executable,'-c',script,database,provider,run_file],capture_output=True,text=True)
            self.assertEqual(result.returncode,71,result.stderr)
            seen=[]
            async def provider_call(state,key):
                with sqlite3.connect(provider) as db:
                    seen.append(key)
                    row=db.execute('SELECT body FROM effects WHERE key=?',(key,)).fetchone()
                    self.assertIsNotNone(row)
                    return json.loads(row[0])
            log=EventLog(database)
            run_id=Path(run_file).read_text()
            before=log.snapshot(run_id)
            self.assertEqual(before['tasks']['external']['status'],'RUNNING')
            graph=Graph([Task('external',ExternalAction(provider_call,'test-v1',True),writes={'result'})])
            recovered=Runtime.resume(graph,log,run_id)
            self.assertTrue(await recovered.run())
            self.assertEqual(recovered.state['result'],1)
            self.assertEqual(recovered.spent,2)
            self.assertEqual(seen,[before['tasks']['external']['execution_key']])
            with sqlite3.connect(provider) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM effects').fetchone()[0],1)
            # Completed results remain durable and are not sent to the provider again.
            second=Runtime.resume(Graph([Task('external',ExternalAction(provider_call,'test-v1',True),writes={'result'})]),log,run_id)
            self.assertTrue(await second.run())
            self.assertEqual(len(seen),1)
            log.close()

    async def test_retry_stable_key(self):
        keys=[]
        async def action(state,key):
            keys.append(key)
            if len(keys)==1: raise OSError('response lost after effect')
            return {'ok':True}
        runtime=Runtime(Graph([Task('a',ExternalAction(action,'v1',True),writes={'ok'},retries=1)]))
        self.assertTrue(await runtime.run())
        self.assertEqual(keys[0],keys[1])
        with self.assertRaises(ValueError): ExternalAction(action,'v1')

    async def test_cancel_running_and_pending_descendants(self):
        entered=asyncio.Event()
        async def action(state):
            entered.set()
            await asyncio.Event().wait()
        runtime=Runtime(Graph([Task('a',action),Task('b',noop,{'a'}),Task('c',noop)]))
        running=asyncio.create_task(runtime.run())
        await entered.wait()
        runtime.cancel('a')
        self.assertFalse(await running)
        self.assertEqual(runtime.graph.tasks['a'].status,Status.CANCELLED)
        self.assertEqual(runtime.graph.tasks['b'].status,Status.CANCELLED)
        self.assertEqual(runtime.graph.tasks['c'].status,Status.SUCCEEDED)

    async def test_parent_cancellation_cleans_workers(self):
        entered=asyncio.Event()
        async def action(state):
            entered.set()
            await asyncio.Event().wait()
        runtime=Runtime(Graph([Task('a',action)]))
        running=asyncio.create_task(runtime.run())
        await entered.wait()
        running.cancel()
        with self.assertRaises(asyncio.CancelledError): await running
        self.assertEqual(runtime.graph.tasks['a'].status,Status.CANCELLED)
        self.assertFalse(runtime._workers)

    async def test_key_version_fence_and_unrelated_updates(self):
        for key,expected_calls in [('x',2),('unrelated',1)]:
            entered,release=asyncio.Event(),asyncio.Event()
            calls=[]
            async def action(state):
                calls.append(state['x'])
                entered.set()
                await release.wait()
                return {'result':state['x']}
            runtime=Runtime(Graph([Task('a',action,reads={'x'},writes={'result'})]),{'x':1})
            running=asyncio.create_task(runtime.run())
            await entered.wait()
            runtime.update_state({key:2})
            release.set()
            self.assertTrue(await running)
            self.assertEqual(len(calls),expected_calls)
            self.assertEqual(runtime.state['result'],2 if key=='x' else 1)

    async def test_versions_detect_aba_and_output_overwrite(self):
        async def action(state): return {'out':state['x']}
        runtime=Runtime(Graph([Task('a',action,reads={'x'},writes={'out'})]),{'x':1})
        await runtime.run()
        runtime.update_state({'x':2})
        runtime.update_state({'x':1})
        self.assertEqual(runtime.invalid(),{'a'})
        await runtime.run()
        runtime.update_state({'out':9})
        self.assertEqual(runtime.invalid(),{'a'})

    async def test_checkpoint_contract_mismatch_and_budget(self):
        runtime=Runtime(Graph([Task('a',noop)]),budget=2)
        await runtime.run()
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'checkpoint.json'
            runtime.checkpoint(path)
            other=Runtime(Graph([Task('a',noop,action_version='changed')]))
            with self.assertRaises(ValueError): other.recover(path)
            other=Runtime(Graph([Task('a',noop)]),budget=999)
            other.recover(path)
            self.assertEqual(other.budget,2)
            self.assertEqual(other.log.replay()[:-1],runtime.log.replay())

    async def test_atomic_duplicate_does_not_change_snapshot(self):
        log=EventLog()
        log.append({'x':1},'same',{'run_id':'r','x':1})
        log.append({'x':2},'same',{'run_id':'r','x':2})
        self.assertEqual(log.snapshot('r')['x'],1)


class SchedulingProperties(unittest.IsolatedAsyncioTestCase):
    async def assert_dag(self, dependencies, failed=None):
        completed=set()
        invoked=[]
        tasks=[]
        for key,deps in dependencies.items():
            async def action(state,key=key,deps=deps):
                self.assertTrue(deps <= completed)
                await asyncio.sleep(0)
                invoked.append(key)
                if key==failed:
                    raise OSError('injected worker failure')
                completed.add(key)
                return {str(key):key}
            tasks.append(Task(str(key),action,{str(d) for d in deps},writes={str(key)}))
        runtime=Runtime(Graph(tasks))
        succeeded=await runtime.run()
        self.assertEqual(len(invoked),len(set(invoked)))
        blocked=runtime.graph.closure({str(failed)}) if failed is not None else set()
        self.assertEqual({str(k) for k in completed},set(runtime.graph.tasks)-blocked)
        self.assertEqual(succeeded,failed is None)
        # Re-running a valid completed DAG invokes no successful actions again.
        before=list(invoked)
        await runtime.run()
        self.assertEqual(invoked,before)

    async def test_all_four_node_dags_and_faults(self):
        edges=list(itertools.combinations(range(4),2))
        for mask in range(1<<len(edges)):
            deps={i:set() for i in range(4)}
            for index,(a,b) in enumerate(edges):
                if mask & (1<<index): deps[b].add(a)
            for failed in (None,0,2):
                await self.assert_dag(deps,failed)

    async def test_seeded_generated_dags(self):
        for seed in range(30):
            rng=random.Random(seed)
            n=rng.randint(5,15)
            deps={i:{j for j in range(i) if rng.random()<.2} for i in range(n)}
            await self.assert_dag(deps,rng.choice([None,*range(n)]))

    async def test_conflicting_access_never_overlaps(self):
        active=set()
        async def action(state,key):
            self.assertFalse(active)
            active.add(key)
            await asyncio.sleep(0)
            active.remove(key)
            return {'shared':key}
        tasks=[Task(str(i),lambda state,i=i:action(state,i),writes={'shared'}) for i in range(10)]
        self.assertTrue(await Runtime(Graph(tasks)).run())

class RecoveryEdgeTests(unittest.IsolatedAsyncioTestCase):
    async def test_durable_patch_recovery(self):
        with tempfile.TemporaryDirectory() as folder:
            log=EventLog(str(Path(folder)/'state.sqlite'))
            runtime=Runtime(Graph([Task('a',noop)]),log=log)
            await runtime.run()
            runtime.patch(1,[('INVALIDATE_NODE','a',None)])
            graph=Graph([Task('a',noop)],version=2)
            restored=Runtime.resume(graph,log,runtime.run_id)
            self.assertEqual(restored.graph.tasks['a'].status,Status.INVALIDATED)
            self.assertTrue(await restored.run())
            log.close()

    async def test_patch_validation_and_durable_failure_are_atomic(self):
        runtime=Runtime(Graph([Task('a',noop),Task('b',noop,{'a'})]))
        with self.assertRaises(ValueError): runtime.patch(1,[('ADD_EDGE','a','b')])
        self.assertEqual(runtime.graph.version,1)
        runtime.log.close()
        with self.assertRaises(sqlite3.ProgrammingError): runtime.patch(1,[('INVALIDATE_NODE','a',None)])
        self.assertEqual(runtime.graph.version,1)
        self.assertEqual(runtime.graph.tasks['a'].status,Status.PENDING)

    async def test_recovery_does_not_expand_spending_budget(self):
        async def blocked(state): await asyncio.Event().wait()
        with tempfile.TemporaryDirectory() as folder:
            log=EventLog(str(Path(folder)/'state.sqlite'))
            runtime=Runtime(Graph([Task('a',blocked)]),log=log,budget=1)
            # Persist precisely the image at an interrupted dispatch.
            t=runtime.graph.tasks['a']
            t.status, t.execution_key, t.attempts = Status.RUNNING,'stable',1
            runtime.spent=1
            runtime.emit('task_started',task_id='a',action_id='stable')
            restored=Runtime.resume(Graph([Task('a',blocked)]),log,runtime.run_id)
            self.assertFalse(await restored.run())
            self.assertEqual(restored.spent,1)
            self.assertEqual(restored.graph.tasks['a'].status,Status.FAILED)
            log.close()

    async def test_same_value_update_invalidates_and_read_write_reuse(self):
        async def increment(state): return {'x':state['x']+1}
        runtime=Runtime(Graph([Task('a',increment,reads={'x'},writes={'x'})]),{'x':0})
        await runtime.run()
        self.assertFalse(runtime.invalid())
        await runtime.run()
        self.assertEqual(runtime.state['x'],1)
        runtime.update_state({'x':1})
        self.assertEqual(runtime.invalid(),{'a'})
        await runtime.run()
        self.assertEqual(runtime.state['x'],2)

    async def test_changed_request_gets_new_external_key(self):
        keys=[]
        async def action(state,key):
            keys.append((state,key))
            return {'out':state['x']}
        adapter=ExternalAction(action,'v1',True)
        runtime=Runtime(Graph([Task('a',adapter,reads={'x'},writes={'out'})]),{'x':1,'unrelated':3})
        await runtime.run()
        runtime.update_state({'x':2})
        await runtime.run()
        self.assertNotEqual(keys[0][1],keys[1][1])
        self.assertEqual(keys[0][0],{'x':1})
        self.assertEqual(keys[1][0],{'x':2})

    async def test_update_invalidates_completed_reader_and_running_descendant(self):
        entered,release=asyncio.Event(),asyncio.Event()
        calls=[]
        async def first(state): return {'y':state['x']}
        async def second(state):
            calls.append(state['y'])
            entered.set()
            await release.wait()
            return {'z':state['y']}
        runtime=Runtime(Graph([Task('a',first,reads={'x'},writes={'y'}),
            Task('b',second,{'a'},reads={'y'},writes={'z'})]),{'x':1})
        running=asyncio.create_task(runtime.run())
        await entered.wait()
        runtime.update_state({'x':2})
        release.set()
        self.assertTrue(await running)
        self.assertEqual(runtime.state['z'],2)
        self.assertEqual(calls,[1,2])
