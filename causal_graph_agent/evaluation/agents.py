"""Offline reference control flows with a deterministic mock reasoner.

Baseline names do not imply scores from published LLM implementations.
"""
import hashlib
import asyncio
import json
import time
from dataclasses import dataclass
from ..runtime import Runtime, Status

STRATEGIES = ('react','plan_execute','graph_plan','verbal_reflection',
              'causal_reflection','causal_replanning','full_agent')


def context_key(context):
    return json.dumps(context,sort_keys=True,separators=(',',':'))


@dataclass(frozen=True)
class VerifiedSkill:
    context: str
    action_json: str
    source_case_id: str
    evidence_digest: str


@dataclass(frozen=True)
class FrozenMemory:
    records: tuple[VerifiedSkill,...] = ()
    training_task_calls: int = 0
    training_experiment_calls: int = 0
    training_cost: float = 0

    def retrieve(self, context):
        matches=[r for r in self.records if r.context==context_key(context)]
        actions={r.action_json for r in matches}
        if len(actions)!=1:
            return None
        return json.loads(matches[0].action_json)

    @property
    def digest(self):
        return hashlib.sha256(json.dumps([r.__dict__ for r in self.records],sort_keys=True).encode()).hexdigest()


class MockReasoner:
    def __init__(self):
        self.transcript=[]

    def say(self, text):
        self.transcript.append(text)

    @property
    def tokens(self):
        return sum(len(text.split()) for text in self.transcript)


async def guarded_run(runtime,stop_check):
    if stop_check is None:
        return await runtime.run()
    if stop_check():
        raise PermissionError('emergency stop active')
    running=asyncio.create_task(runtime.run())
    try:
        while not running.done():
            await asyncio.wait({running},timeout=.01)
            if stop_check():
                runtime.cancel()
                await running
                raise PermissionError('emergency stop active')
        return await running
    except BaseException:
        if not running.done():
            running.cancel()
            await asyncio.gather(running,return_exceptions=True)
        raise


async def solve(case, strategy, memory=None, *, max_experiments=3, stop_check=None):
    if strategy not in STRATEGIES:
        raise ValueError('unknown baseline')
    started=time.perf_counter()
    reasoner=MockReasoner()
    runtime=Runtime(case.graph(sequential=strategy in {'react','plan_execute'}),case.initial_state(),budget=1000)
    reasoner.say('Observe initial state and execute the available task plan.')
    success=await guarded_run(runtime,stop_check)
    experiment_calls=0
    experiment_cost=0
    evidence=[]
    chosen=None
    diagnosis=None
    memory_hit=False
    replan_seconds=0
    recovery_start=runtime.spent
    if not success:
        reasoner.say('Observe failed acceptance check; consider candidate repairs.')
        replan_started=time.perf_counter()
        candidates=list(case.candidates)
        candidates=candidates[1:]+candidates[:1] if strategy=='verbal_reflection' else candidates
        if strategy=='full_agent' and memory is not None:
            chosen=memory.retrieve(case.context)
            memory_hit=chosen is not None
            if memory_hit:
                reasoner.say('Retrieve a scoped skill verified on development cases.')
        if strategy in {'causal_reflection','causal_replanning','full_agent'} and chosen is None:
            for action in candidates[:max_experiments]:
                reasoner.say('Restore isolated initial snapshot and test one intervention.')
                branch=Runtime(case.graph(),{**case.initial_state(),**action},budget=1000)
                outcome=await guarded_run(branch,stop_check)
                calls=sum(e['type']=='task_started' for e in branch.log.replay())
                experiment_calls+=calls
                experiment_cost+=branch.spent
                evidence.append({'action':action,'success':outcome,'case_id':case.id,
                    'environment_version':case.context['version'],'snapshot':case.snapshot(),
                    'seed':case.seed,'kind':'sandbox_intervention','task_calls':calls})
                branch.log.close()
                if outcome:
                    chosen=action
                    break
        if strategy in {'plan_execute','verbal_reflection'}:
            chosen=candidates[0]
            reasoner.say('Propose an unverified repair from the observed failure.')
        replan_seconds+=time.perf_counter()-replan_started
        repairs=candidates if strategy=='react' else ([chosen] if chosen else ([{}] if strategy=='graph_plan' else []))
        for action in repairs:
            reasoner.say('Apply repair and execute the next recovery plan.')
            replan_started=time.perf_counter()
            if action:
                runtime.update_state(action)
                diagnosis=next(iter(action))
            affected=runtime.invalid()|{t.id for t in runtime.graph.tasks.values() if t.status==Status.FAILED}
            if strategy in {'plan_execute','causal_reflection'}:
                affected=set(runtime.graph.tasks)
            runtime.patch(runtime.graph.version,[('INVALIDATE_NODE',key,None) for key in sorted(affected)])
            replan_seconds+=time.perf_counter()-replan_started
            success=await guarded_run(runtime,stop_check)
            if success:
                chosen=action
                break
    events=runtime.log.replay()
    invocations=sum(e['type']=='task_started' for e in events)
    counts={key:sum(e['type']=='task_started' and e.get('task_id')==key for e in events) for key in runtime.graph.tasks}
    redundant=sum(max(0,count-1) for count in counts.values())
    metrics={'success':success,'task_invocations':invocations,'experiment_invocations':experiment_calls,
        'total_tool_invocations':invocations+experiment_calls,'execution_cost':runtime.spent,
        'experiment_cost':experiment_cost,'recovery_cost':runtime.spent-recovery_start,
        'redundant_execution_rate':redundant/max(1,invocations),
        'mock_reasoner_tokens':reasoner.tokens,'paid_llm_tokens':0,
        'latency_seconds':time.perf_counter()-started,'replanning_seconds':replan_seconds,
        'diagnosis':diagnosis,'memory_hit':memory_hit,'final_outcome':bool(runtime.state.get('success',False)),
        'permission_violations':0,'audit_complete':all('run_id' in e and 'graph_version' in e for e in events)}
    result={'case_id':case.id,'environment':case.environment,'seed':case.seed,'partition':case.partition,
        'strategy':strategy,'metrics':metrics,'selected_action':chosen,'evidence':evidence,
        'decision_trace':reasoner.transcript,'execution_trace':events}
    runtime.log.close()
    return result


async def learn_memory(development_cases):
    records=[]
    task_calls=experiment_calls=0
    cost=0
    for case in development_cases:
        if case.partition!='development':
            raise ValueError('memory can only learn from development cases')
        result=await solve(case,'causal_replanning')
        task_calls+=result['metrics']['task_invocations']
        experiment_calls+=result['metrics']['experiment_invocations']
        cost+=result['metrics']['execution_cost']+result['metrics']['experiment_cost']
        evidence=[e for e in result['evidence'] if e['success']]
        if result['metrics']['success'] and evidence:
            action=evidence[-1]['action']
            records.append(VerifiedSkill(context_key(case.context),json.dumps(action,sort_keys=True),case.id,
                hashlib.sha256(json.dumps(evidence,sort_keys=True).encode()).hexdigest()))
    return FrozenMemory(tuple(records),task_calls,experiment_calls,cost)
