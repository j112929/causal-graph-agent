import unittest
from causal_graph_agent.evaluation.agents import STRATEGIES, FrozenMemory, learn_memory, solve
from causal_graph_agent.evaluation.environments import Case, ENVIRONMENTS, manifest
from causal_graph_agent.evaluation.suite import comparative_suite, evaluate_policies, validate_partitions


class ComparativeTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_baselines_all_environments_and_ablations(self):
        report=await comparative_suite(seeds=3,train_seeds=3)
        self.assertEqual(len(report['runs']),7*4*3)
        self.assertEqual(set(report['summaries']),set(STRATEGIES))
        self.assertEqual(len(report['ablations']),3)
        for policy in STRATEGIES:
            self.assertEqual(set(report['summaries'][policy]),set(ENVIRONMENTS)|{'all'})
        self.assertEqual(report['summaries']['full_agent']['all']['success_rate'],1)
        self.assertEqual(report['summaries']['graph_plan']['all']['success_rate'],0)
        self.assertLess(report['summaries']['full_agent']['all']['total_tool_invocations'],
                        report['summaries']['causal_replanning']['all']['total_tool_invocations'])
        self.assertLess(report['summaries']['causal_replanning']['all']['task_invocations'],
                        report['summaries']['causal_reflection']['all']['task_invocations'])
        self.assertFalse(set(report['development_ids'])&set(report['evaluation_ids']))
        self.assertTrue(set(report['memory_source_ids'])<=set(report['development_ids']))
        self.assertEqual(report['summaries']['full_agent']['all']['paid_llm_tokens'],0)

    async def test_reproducible_counts_without_fabricating_timings(self):
        case=Case('synthetic_dag',107,'heldout')
        a=await solve(case,'causal_replanning')
        b=await solve(case,'causal_replanning')
        for key in a['metrics']:
            if key not in {'latency_seconds','replanning_seconds'}:
                self.assertEqual(a['metrics'][key],b['metrics'][key])
        self.assertEqual(a['selected_action'],b['selected_action'])
        self.assertEqual(case.snapshot(),Case('synthetic_dag',107,'heldout').snapshot())

    async def test_coding_environment_really_runs_dependency_and_configuration(self):
        case=Case('coding_fixture',100,'heldout')
        initial=case.initial_state()
        self.assertFalse(await case.coding_check(initial))
        repaired=dict(initial)
        repaired.update(next(c for c in case.candidates if case.ground_truth in c))
        self.assertTrue(await case.coding_check(repaired))

    async def test_freeze_retrieve_reject_drift_and_no_heldout_learning(self):
        memory=await learn_memory(manifest('development',range(3)))
        before=memory.digest
        case=Case('synthetic_dag',100,'heldout')
        result=await solve(case,'full_agent',memory)
        self.assertTrue(result['metrics']['memory_hit'])
        self.assertEqual(memory.digest,before)
        self.assertIsNone(memory.retrieve(case.context|{'version':'future-version'}))
        with self.assertRaises(ValueError): await learn_memory((case,))

    async def test_leakage_detects_relabelled_cases(self):
        with self.assertRaises(ValueError):
            validate_partitions(manifest('development',range(3)),manifest('heldout',range(3)))
        with self.assertRaises(ValueError):
            await evaluate_policies(('unknown',),manifest('development',range(3)),manifest('heldout',range(100,103)))

    async def test_fault_isolation_and_experiment_budget(self):
        case=Case('worker_workflow',102,'heldout')
        before=case.snapshot()
        result=await solve(case,'causal_replanning',max_experiments=0)
        self.assertFalse(result['metrics']['success'])
        self.assertEqual(result['metrics']['experiment_invocations'],0)
        self.assertEqual(case.snapshot(),before)
        recovered=await solve(case,'causal_replanning')
        self.assertTrue(recovered['metrics']['success'])
        self.assertGreater(recovered['metrics']['experiment_invocations'],0)
