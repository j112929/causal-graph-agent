"""Seven baselines × four environments with development-only memory learning."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import random
import statistics
import platform
from .agents import STRATEGIES, learn_memory, solve
from .environments import ENVIRONMENTS, manifest, manifest_digest
from ..research import wilson
from .protocol import suite_fingerprint


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def validate_partitions(development, evaluation):
    if not development or not evaluation:
        raise ValueError('nonempty development and evaluation partitions required')
    if any(c.partition!='development' for c in development) or any(c.partition not in {'heldout','monitor'} for c in evaluation):
        raise ValueError('invalid partition label')
    if len({c.id for c in development+evaluation}) != len(development+evaluation):
        raise ValueError('duplicate case IDs')
    # Check underlying environment/seed identities too: changing the label must
    # not disguise train/test overlap.
    if {(c.environment,c.seed) for c in development} & {(c.environment,c.seed) for c in evaluation}:
        raise ValueError('development/evaluation overlap')


def bootstrap_mean_interval(values, seed=71, repeats=1000):
    if len(values)<2:
        return None
    rng=random.Random(seed)
    draws=sorted(statistics.mean(rng.choices(values,k=len(values))) for _ in range(repeats))
    return [draws[int(.025*repeats)],draws[min(repeats-1,int(.975*repeats))]]


def summarize(rows):
    summaries={}
    for strategy in STRATEGIES:
        subset=[r for r in rows if r['strategy']==strategy]
        if not subset:
            continue
        summaries[strategy]={}
        for environment in (*ENVIRONMENTS,'all'):
            group=[r for r in subset if environment=='all' or r['environment']==environment]
            if not group:
                continue
            successes=sum(r['metrics']['success'] for r in group)
            values={key:statistics.mean(float(r['metrics'][key]) for r in group) for key in (
                'task_invocations','experiment_invocations','total_tool_invocations','execution_cost',
                'experiment_cost','recovery_cost','redundant_execution_rate','mock_reasoner_tokens',
                'paid_llm_tokens','latency_seconds','replanning_seconds','root_cause_correct','memory_hit',
                'permission_violations','audit_complete','intervention_effective')}
            # Bootstrap seeds as clusters, preserving within-seed dependence
            # across the four environment fixtures.
            cluster=[statistics.mean(r['metrics']['total_tool_invocations'] for r in group if r['seed']==seed)
                     for seed in sorted({r['seed'] for r in group})]
            summaries[strategy][environment]={'n':len(group),'success_rate':successes/len(group),
                'success_95pct_wilson':wilson(successes,len(group)),
                'tool_calls_seed_bootstrap_95pct':bootstrap_mean_interval(cluster),**values}
    return summaries


async def evaluate_policies(policies, development, evaluation, *, include_traces=False):
    validate_partitions(development,evaluation)
    if not policies or any(p not in STRATEGIES for p in policies):
        raise ValueError('unsupported evaluation policy')
    memory=await learn_memory(development)
    before=memory.digest
    rows=[]
    for case in evaluation:
        for strategy in policies:
            row=await solve(case,strategy,memory)
            metrics=row['metrics']
            metrics['root_cause_correct']=metrics['diagnosis']==case.ground_truth
            metrics['intervention_effective']=bool(row['selected_action']) and metrics['success']
            # This is single-root localization, not graph discovery precision.
            row['ground_truth_root']=case.ground_truth
            if not include_traces:
                row['execution_trace_digest']=digest(row.pop('execution_trace'))
            rows.append(row)
    if memory.digest!=before:
        raise RuntimeError('evaluation mutated frozen development memory')
    return {'schema':1,'environment_version':'benchmark-v1',
        'provenance':{'python_version':platform.python_version(),'code_digest':suite_fingerprint(),
                      'reasoner_version':'deterministic-mock-v1','llm_provider':'none'},
        'development_ids':[c.id for c in development],'evaluation_ids':[c.id for c in evaluation],
        'development_manifest_digest':manifest_digest(development),
        'evaluation_manifest_digest':manifest_digest(evaluation),'frozen_memory_digest':before,
        'memory_source_ids':[r.source_case_id for r in memory.records],
        'development_memory_cost':{'task_invocations':memory.training_task_calls,
            'experiment_invocations':memory.training_experiment_calls,
            'total_tool_invocations':memory.training_task_calls+memory.training_experiment_calls,
            'execution_cost_units':memory.training_cost},
        'summaries':summarize(rows),'runs':rows}


async def comparative_suite(seeds=10, train_seeds=6, include_traces=False):
    if seeds<2 or train_seeds<3:
        raise ValueError('at least two evaluation seeds and three development seeds required')
    report=await evaluate_policies(STRATEGIES,manifest('development',range(train_seeds)),
        manifest('heldout',range(100,100+seeds)),include_traces=include_traces)
    ablations=[]
    for name,comparison in [('memory_disabled','causal_replanning'),
                            ('incremental_disabled','causal_reflection'),
                            ('experiments_disabled','verbal_reflection')]:
        # Memory-disabled isolates full-agent memory against causal replanning.
        # Other contrasts are nested pipeline removals, explicitly not orthogonal.
        pairs=[]
        for seed in range(100,100+seeds):
            full=[r for r in report['runs'] if r['seed']==seed and r['strategy']=='full_agent']
            other=[r for r in report['runs'] if r['seed']==seed and r['strategy']==comparison]
            pairs.append(statistics.mean(r['metrics']['total_tool_invocations'] for r in other)-
                         statistics.mean(r['metrics']['total_tool_invocations'] for r in full))
        ablations.append({'name':name,'comparison_policy':comparison,'reference':'full_agent',
            'paired_mean_extra_tool_calls':statistics.mean(pairs),
            'paired_seed_bootstrap_95pct':bootstrap_mean_interval(pairs),
            'limitations':'Only memory_disabled isolates one change. Other contrasts remove nested pipeline features.'})
    report['ablations']=ablations
    report['definitions']={
        'react':'serial observe/action/recovery loop; tries repairs on the live fixture',
        'plan_execute':'static serial plan; one heuristic repair followed by a full rerun',
        'graph_plan':'parallel DAG; retries failed subgraph without diagnosing persistent configuration faults',
        'verbal_reflection':'DAG and one unverified heuristic explanation/repair',
        'causal_reflection':'isolated intervention trials then full workflow rerun',
        'causal_replanning':'isolated intervention trials then only invalidated subgraph',
        'full_agent':'causal replanning plus frozen development-only verified skills'}
    report['limitations']=[
        'Reference offline control flows with deterministic mock reasoning, not published ReAct/GraphPlan model implementations.',
        'B simulates worker loss and D simulates inference performance; C runs generated local Python fixtures.',
        'Wall-clock timings and UUID trace digests vary; seeded task outcomes and invocation counts are reproducible.',
        'Mock token counts are emitted whitespace tokens; paid LLM consumption is zero.',
        'Evaluation episode costs exclude development memory learning, which is measured separately in development_memory_cost; savings are not free learning.',
        'Single-root localization is measured; full causal-edge precision/recall and prediction calibration are covered separately in M3, not inferred from these traces.',
        'Permission violations are counted within a fixed allowlisted fixture action space; adversarial governance tests are separate.',
        'Evaluation cases are solved online with isolated trials, but memory/policy is frozen before evaluation and never trained on held-out outcomes.']
    return report


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--seeds',type=int,default=10)
    parser.add_argument('--train-seeds',type=int,default=6)
    parser.add_argument('--output',default='results/comparative.json')
    parser.add_argument('--traces',action='store_true')
    args=parser.parse_args()
    report=asyncio.run(comparative_suite(args.seeds,args.train_seeds,args.traces))
    target=Path(args.output)
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(report,indent=2))
    print(json.dumps({p:s['all'] for p,s in report['summaries'].items()},indent=2))

if __name__=='__main__': main()
