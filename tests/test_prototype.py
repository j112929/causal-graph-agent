import asyncio
import tempfile
import unittest
from pathlib import Path
from causal_graph_agent.runtime import Graph, Task, Runtime, Status, EventLog
from causal_graph_agent.causal import SCM, DeliveryEnvironment, experiment, reflect
from causal_graph_agent.demo import demonstrate, workflow, select_intervention
from causal_graph_agent.evolution import Controller
from causal_graph_agent.memory import Memory, Experience

async def noop(s): return {}

class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_end_to_end(self):
        report = await demonstrate()
        self.assertTrue(report['final_success'])
        self.assertEqual(report['invalidated'], ['build','evaluate','install','test'])
        self.assertEqual(report['task_invocations'], 7)
        self.assertEqual(report['memory_matches'], 1)
        self.assertTrue(report['memory_context_rejected'])
        self.assertTrue(report['environment_drift_rejected'])

    async def test_parallel_and_dependencies(self):
        started = set()
        gate = asyncio.Event()
        async def work(s, key):
            started.add(key)
            if len(started) == 2: gate.set()
            await asyncio.wait_for(gate.wait(), .5)
            return {key: True}
        async def dependent(s):
            self.assertTrue(s['a'] and s['b'])
            return {}
        graph = Graph([Task(k, lambda s,k=k: work(s,k), writes={k}) for k in ('a','b')] +
                      [Task('c', dependent, {'a','b'}, reads={'a','b'})])
        self.assertTrue(await Runtime(graph).run())

    async def test_failed_worker_blocks_and_recovery(self):
        graph = workflow()
        runtime = Runtime(graph, {'dependency':2,'compiler':1})
        self.assertFalse(await runtime.run())
        self.assertEqual(graph.tasks['test'].status, Status.BLOCKED)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'checkpoint.json'
            runtime.checkpoint(path)
            restored = Runtime(workflow())
            restored.recover(path)
            self.assertEqual(restored.state, runtime.state)
            self.assertEqual(restored.graph.tasks['load'].status, Status.SUCCEEDED)
            restored.state['dependency'] = 1
            self.assertTrue(await restored.run())

    async def test_stale_worker(self):
        started, release = asyncio.Event(), asyncio.Event()
        count = 0
        async def work(s):
            nonlocal count
            count += 1
            started.set()
            await release.wait()
            return {'x': count}
        graph = Graph([Task('a', work, writes={'x'})])
        runtime = Runtime(graph)
        running = asyncio.create_task(runtime.run())
        await started.wait()
        graph.patch(1, [('INVALIDATE_NODE','a',None)], runtime.log)
        release.set()
        await running
        self.assertTrue(any(e['type']=='stale_result_rejected' for e in runtime.log.replay()))
        self.assertEqual(runtime.state['x'], 2)

    async def test_budget_and_undeclared_writes(self):
        runtime = Runtime(Graph([Task('a',noop)]), budget=0)
        self.assertFalse(await runtime.run())
        self.assertEqual(runtime.spent, 0)
        async def bad(s): return {'secret':1}
        runtime = Runtime(Graph([Task('a',bad)]))
        self.assertFalse(await runtime.run())
        self.assertNotIn('secret',runtime.state)

    async def test_invalid_reuse_outside_causal_descendants(self):
        async def read(s): return {'result':s['x']}
        runtime = Runtime(Graph([Task('a',read,reads={'x'},writes={'result'})]), {'x':1})
        await runtime.run()
        runtime.state['x']=2
        self.assertEqual(runtime.invalid(), {'a'})
        await runtime.run()
        self.assertEqual(runtime.state['result'],2)

    async def test_experiment_and_abstention(self):
        env = DeliveryEnvironment()
        original = env.snapshot()
        evidence = await experiment(original, {'dependency':1})
        self.assertGreater(evidence.success_lower_bound,.8)
        self.assertEqual(env.snapshot(), original)
        result = await reflect(original)
        self.assertEqual(result.candidate_causes[1].status,'REJECTED')
        with self.assertRaises(ValueError): await experiment(original,{'production_access':True})
        with self.assertRaises(ValueError): select_intervention(result,{},budget=0)
        scm = SCM(original,{'ok':lambda s:s['dependency']==s['compiler']})
        with self.assertRaises(ValueError): scm.counterfactual({'ok':True},{'dependency':1},'ok')

class ValidationTests(unittest.TestCase):
    def test_dag_and_atomic_patch(self):
        with self.assertRaises(ValueError): Graph([Task('a',noop,{'a'})])
        with self.assertRaises(ValueError): Graph([Task('a',noop,{'missing'})])
        graph = Graph([Task('a',noop),Task('b',noop,{'a'})])
        with self.assertRaises(ValueError): graph.patch(1,[('ADD_EDGE','a','b')],EventLog())
        self.assertEqual(graph.version,1)
        self.assertEqual(graph.tasks['a'].dependencies,set())
        with self.assertRaises(ValueError): graph.patch(0,[],EventLog())

    def test_duplicate_events(self):
        log = EventLog()
        log.append({'type':'test'},'id')
        log.append({'type':'test'},'id')
        self.assertEqual(log.replay(),[{'type':'test'}])

    def test_unsupported_memory(self):
        record = Experience({}, {}, {}, {}, 'guess', [], {}, .99, {}, 'v1')
        with self.assertRaises(ValueError): Memory().activate(record)

    def test_governance(self):
        c=Controller()
        with self.assertRaises(PermissionError): c.propose({'permissions':'all'},1)
        key=c.propose({'prompt_template':'v2'},1)
        kwargs=dict(development_ids={'train'},heldout_ids={'test'},before=.5,after=.8,regressions=False)
        with self.assertRaises(PermissionError): c.promote(key,human_approved=False,**kwargs)
        with self.assertRaises(ValueError): c.promote(key,human_approved=True,**{**kwargs,'regressions':True})
        with self.assertRaises(ValueError): c.promote(key,human_approved=True,**{**kwargs,'heldout_ids':{'train'}})
        c.promote(key,human_approved=True,**kwargs)
        self.assertEqual(c.active,{'prompt_template':'v2'})
        c.rollback()
        self.assertEqual(c.active,{})
        c.emergency_stop()
        with self.assertRaises(PermissionError): c.propose({'prompt_template':'v3'},0)
        with self.assertRaises(PermissionError): c.promote(key,human_approved=True,**kwargs)

if __name__ == '__main__': unittest.main()

class ReplayTests(unittest.IsolatedAsyncioTestCase):
    async def test_trace_projection_and_execution_replay(self):
        from causal_graph_agent.replay import trace_replay, execution_replay
        report=await demonstrate()
        projected=trace_replay(report['trace'])
        self.assertTrue(projected['state']['success'])
        self.assertTrue(all(s=='SUCCEEDED' for s in projected['statuses'].values()))
        env=DeliveryEnvironment()
        result=await execution_replay(env,env.snapshot(),[{}, {'dependency':1}])
        self.assertEqual(result['outcomes'],[{'build_ok':False},{'build_ok':True}])

    async def test_memory_contradiction_and_revoke(self):
        env=DeliveryEnvironment()
        e=await experiment(env.snapshot(),{'dependency':1})
        record=Experience({},env.snapshot(),{'dependency':1},{'build_ok':True},'compatibility',[e],{},.9,
                          {'compiler':1,'environment_version':env.version},env.version)
        memory=Memory()
        memory.activate(record)
        record.observed_outcome={'build_ok':False}
        with self.assertRaises(ValueError): memory.activate(record)
        memory.revoke(0)
        self.assertFalse(memory.retrieve({'compiler':1,'environment_version':env.version}))
