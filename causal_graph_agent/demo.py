import argparse
import asyncio
import json
import statistics
from dataclasses import asdict
from pathlib import Path
from .runtime import Graph, Task, Runtime, Status
from .causal import DeliveryEnvironment, SCM, reflect
from .memory import Memory, Experience


def workflow():
    async def load(s): return {'loaded': True}
    async def install(s): return {'installed': s['dependency']}
    async def build(s):
        if s['installed'] != s['compiler']:
            raise RuntimeError('dependency compatibility failure')
        return {'built': True}
    async def test(s): return {'tested': s['built']}
    async def evaluate(s): return {'success': s['tested']}
    return Graph([
        Task('load', load, writes={'loaded'}),
        Task('install', install, {'load'}, reads={'dependency','loaded'}, writes={'installed'}),
        Task('build', build, {'install'}, reads={'installed','compiler'}, writes={'built'}),
        Task('test', test, {'build'}, reads={'built'}, writes={'tested'}),
        Task('evaluate', evaluate, {'test'}, reads={'tested'}, writes={'success'})])


def select_intervention(reflection, costs, budget=10, risk_limit=0):
    acceptable = [e for e in reflection.supporting_evidence if e.success_lower_bound >= .8 and
                  costs.get(json.dumps(e.intervention, sort_keys=True), float('inf')) <= budget]
    if risk_limit < 0 or not acceptable:
        raise ValueError('no acceptable supported intervention')
    return min(acceptable, key=lambda e: costs[json.dumps(e.intervention, sort_keys=True)])


async def demonstrate(seed=0, full_rerun=False, output=None):
    env = DeliveryEnvironment(seed)
    initial = env.snapshot()
    runtime = Runtime(workflow(), initial)
    first = await runtime.run()
    assert not first
    reflection = await reflect(initial)
    selected = select_intervention(reflection, {'{"dependency": 1}': 1})
    # Restore and intervene on the actual controlled environment, independently
    # from the branches used to generate evidence.
    env.restore(initial)
    observed = await env.execute(selected.intervention)
    runtime.state.update(selected.intervention)
    affected = runtime.invalid() | {'build'}
    if full_rerun:
        affected = set(runtime.graph.tasks)
    patch = runtime.graph.patch(runtime.graph.version,
        [('INVALIDATE_NODE', key, None) for key in sorted(affected)], runtime.log)
    runtime.emit('intervention_applied', intervention=selected.intervention, state=runtime.state)
    final = await runtime.run()
    if not final:
        raise RuntimeError('recovery failed')
    scm = SCM(initial, {'build_ok': lambda s: s['dependency'] == s['compiler']})
    estimate = scm.counterfactual({'build_ok': False}, selected.intervention, 'build_ok')
    memory = Memory()
    memory.episodic.extend(runtime.log.replay())
    memory.reflections.append(reflection)
    record = Experience({}, initial, selected.intervention, observed, 'dependency must match compiler',
        [selected], estimate, selected.success_lower_bound, reflection.applicability_conditions, env.version)
    memory.activate(record)
    matching = {'compiler': 1, 'environment_version': env.version}
    report = {'seed': seed, 'strategy': 'full_rerun' if full_rerun else 'causal_incremental',
        'initial_success': first, 'final_success': final, 'invalidated': sorted(patch),
        'task_invocations': sum(e['type'] == 'task_started' for e in runtime.log.replay()),
        'execution_cost': runtime.spent, 'experiment_invocations': sum(len(e.outcomes)*2 for e in reflection.supporting_evidence + reflection.conflicting_evidence),
        'reflection': asdict(reflection), 'scm_estimate': estimate,
        'memory_matches': len(memory.retrieve(matching)),
        'memory_context_rejected': not memory.retrieve({**matching, 'compiler': 3}),
        'environment_drift_rejected': not memory.retrieve({**matching, 'environment_version': 'delivery-v2'}),
        'trace': runtime.log.replay()}
    if output:
        destination = Path(output)
        destination.mkdir(parents=True, exist_ok=True)
        (destination/'demo.json').write_text(json.dumps(report, indent=2))
        runtime.checkpoint(destination/'checkpoint.json')
    return report


async def benchmark(seeds=range(10)):
    seeds = list(seeds)
    if len(seeds) < 2:
        raise ValueError('benchmark needs at least two seeds')
    rows = [await demonstrate(seed, full) for seed in seeds for full in (True, False)]
    aggregates = {}
    for strategy in ('full_rerun', 'causal_incremental'):
        subset = [r for r in rows if r['strategy'] == strategy]
        costs = [r['task_invocations'] for r in subset]
        mean = statistics.mean(costs)
        half = 1.96 * statistics.stdev(costs) / len(costs)**.5
        aggregates[strategy] = {'success_rate': sum(r['final_success'] for r in subset)/len(subset),
            'mean_task_invocations': mean, 'approx_95pct_mean_interval': [mean-half, mean+half],
            'experiment_invocations': subset[0]['experiment_invocations']}
    return {'environment': DeliveryEnvironment.version, 'seeds': seeds, 'results': aggregates,
        'limitations': 'Deterministic toy, seed noise is irrelevant to the fault. Zero between-seed variance does not imply real-world certainty. Both arms use the known repair; baseline measures full-rerun overhead only. Experiment calls are reported separately. No LLM tokens, latency claims, or held-out learning results.',
        'runs': [{k:r[k] for k in ('seed','strategy','final_success','task_invocations')} for r in rows]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', default='results')
    parser.add_argument('--benchmark', action='store_true')
    args = parser.parse_args()
    if args.benchmark:
        report = asyncio.run(benchmark())
        Path(args.output).mkdir(parents=True, exist_ok=True)
        (Path(args.output)/'benchmark.json').write_text(json.dumps(report, indent=2))
        print(json.dumps(report['results'], indent=2))
    else:
        report = asyncio.run(demonstrate(output=args.output))
        print(json.dumps({k:report[k] for k in ('final_success','invalidated','task_invocations','memory_matches','memory_context_rejected')}, indent=2))

if __name__ == '__main__':
    main()
