"""Finite deterministic SCM and real interventions in a controlled simulator."""
import copy
import math
import random
from dataclasses import dataclass, field
from typing import Protocol


class Environment(Protocol):
    def snapshot(self) -> dict: ...
    def restore(self, snapshot: dict) -> None: ...
    async def execute(self, action: dict) -> dict: ...
    def observe(self) -> dict: ...


class SCM:
    def __init__(self, context, equations):
        self.context, self.equations = dict(context), equations
        self.edges_status = 'assumed'
        self.assumptions = 'Known exogenous context; deterministic mechanisms; no hidden confounding.'

    def intervene(self, action, value):
        return self.evaluate({action: value})

    def evaluate(self, interventions=None):
        interventions = interventions or {}
        unknown = set(interventions) - (set(self.context) | set(self.equations))
        if unknown:
            raise ValueError('unknown intervention variable')
        values = {**self.context, **interventions}
        for key, equation in self.equations.items():
            if key not in interventions:
                values[key] = equation(values)
        return values

    def observe(self, evidence):
        values = self.evaluate()
        if any(k not in values or values[k] != v for k,v in evidence.items()):
            raise ValueError('evidence inconsistent with supplied exogenous context; abstain')
        return values

    def estimate_effect(self, intervention, outcome):
        return {'kind': 'scm_estimate', 'effect': self.evaluate(intervention)[outcome] - self.evaluate()[outcome], 'assumptions': self.assumptions}

    def counterfactual(self, evidence, intervention, outcome):
        self.observe(evidence)
        return {'kind': 'scm_counterfactual_estimate', 'value': self.evaluate(intervention)[outcome], 'assumptions': self.assumptions}


class DeliveryEnvironment:
    version = 'delivery-v1'
    isolated = True

    def __init__(self, seed=0):
        self.state = {'dependency': 2, 'compiler': 1, 'cache': False, 'noise': random.Random(seed).random()}
        self.seed = seed

    def snapshot(self):
        return copy.deepcopy(self.state)

    def restore(self, snapshot):
        self.state = copy.deepcopy(snapshot)

    def observe(self):
        return self.snapshot()

    async def execute(self, action):
        if not set(action) <= {'dependency', 'compiler', 'cache'}:
            raise ValueError('unsupported action')
        self.state.update(action)
        return {'build_ok': self.state['dependency'] == self.state['compiler']}


@dataclass
class Evidence:
    intervention: dict
    baseline: bool
    outcomes: list[bool]
    environment_version: str
    snapshot: dict
    seeds: list[int]
    kind: str = 'sandbox_intervention'
    model_version: str = 'deterministic-v1'
    prompt_version: str = 'none'
    reproducible: bool = True

    @property
    def effectiveness(self):
        return sum(self.outcomes) / len(self.outcomes) - float(self.baseline)

    @property
    def success_lower_bound(self):
        # Wilson 95% lower confidence limit; repeated seeds in this toy only
        # quantify simulator sampling, not uncertainty about real environments.
        n, z = len(self.outcomes), 1.96
        p = sum(self.outcomes) / n
        return (p + z*z/(2*n) - z*math.sqrt(p*(1-p)/n + z*z/(4*n*n))) / (1+z*z/n)


async def experiment(snapshot, intervention, seeds=range(20)):
    outcomes = []
    seeds = list(seeds)
    if not seeds:
        raise ValueError('experiments require seeds')
    for seed in seeds:
        env = DeliveryEnvironment(seed)
        env.restore(snapshot)
        baseline = (await env.execute({}))['build_ok']
        outcomes.append((await env.execute(intervention))['build_ok'])
    return Evidence(dict(intervention), baseline, outcomes, DeliveryEnvironment.version, copy.deepcopy(snapshot), seeds)


@dataclass
class Hypothesis:
    explanation: str
    intervention: dict
    status: str = 'CANDIDATE'


@dataclass
class ReflectionResult:
    observation: str
    candidate_causes: list[Hypothesis]
    supporting_evidence: list[Evidence] = field(default_factory=list)
    conflicting_evidence: list[Evidence] = field(default_factory=list)
    proposed_interventions: list[dict] = field(default_factory=list)
    confidence: float = 0
    verification_status: str = 'ABSTAIN'
    applicability_conditions: dict = field(default_factory=dict)


async def reflect(snapshot):
    hypotheses = [Hypothesis('dependency incompatibility', {'dependency': 1}),
                  Hypothesis('stale cache', {'cache': True})]
    result = ReflectionResult('build failed', hypotheses, applicability_conditions={'compiler': snapshot['compiler'], 'environment_version': DeliveryEnvironment.version})
    for h in hypotheses:
        evidence = await experiment(snapshot, h.intervention)
        if evidence.effectiveness > 0 and evidence.success_lower_bound >= .8:
            h.status = 'EXPERIMENTALLY_SUPPORTED'
            result.supporting_evidence.append(evidence)
            result.proposed_interventions.append(h.intervention)
            result.confidence = evidence.success_lower_bound
            result.verification_status = 'EXPERIMENTALLY_SUPPORTED'
        else:
            h.status = 'REJECTED'
            result.conflicting_evidence.append(evidence)
    return result
