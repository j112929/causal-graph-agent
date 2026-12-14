"""Exact finite SCM inference: enumerate U, abduct, act, then predict.

All answers are conditional on the supplied mechanisms and joint P(U). Hidden
common causes may be represented in U; this does not identify them from data.
"""
from __future__ import annotations
import copy
import math
import random
from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class Mechanism:
    parents: tuple[str, ...]
    function: Callable[[dict], object]


@dataclass(frozen=True)
class World:
    values: dict
    probability: float


@dataclass(frozen=True)
class Distribution:
    masses: tuple[tuple[object, float], ...]
    kind: str
    assumptions: tuple[str, ...]
    evidence_probability: float = 1
    posterior_worlds: int = 0

    def probability(self, value):
        return sum(p for x,p in self.masses if x == value)

    @property
    def mean(self):
        if any(not isinstance(x, (int, float)) or not math.isfinite(x) for x,_ in self.masses):
            raise ValueError('numeric outcome required')
        return sum(float(x)*p for x,p in self.masses)

    @property
    def variance(self):
        mean = self.mean
        return sum((float(x)-mean)**2*p for x,p in self.masses)

    @property
    def entropy_bits(self):
        return -sum(p*math.log2(p) for _,p in self.masses if p)

    def quantile(self, q):
        if not 0 <= q <= 1:
            raise ValueError('quantile outside [0,1]')
        self.mean  # validate numeric outcomes
        cumulative = 0
        ordered = sorted(self.masses)
        for value,p in ordered:
            cumulative += p
            if cumulative >= q:
                return value
        return ordered[-1][0]


class FiniteSCM:
    def __init__(self, worlds, mechanisms, *, assumptions, model_version='finite-v1', max_worlds=100000):
        worlds = list(worlds)
        if not worlds or len(worlds) > max_worlds:
            raise ValueError('empty or oversized exogenous support')
        if not assumptions:
            raise ValueError('explicit causal assumptions required')
        if any(not math.isfinite(w.probability) or w.probability < 0 for w in worlds):
            raise ValueError('invalid exogenous probability')
        total = sum(w.probability for w in worlds)
        if not math.isclose(total, 1, rel_tol=1e-9, abs_tol=1e-12):
            raise ValueError('joint P(U) must sum to one')
        self._u_names = set(worlds[0].values)
        if any(set(w.values) != self._u_names for w in worlds):
            raise ValueError('inconsistent exogenous variables')
        if self._u_names & mechanisms.keys():
            raise ValueError('exogenous/endogenous overlap')
        self._worlds = tuple(World(copy.deepcopy(w.values), w.probability/total) for w in worlds if w.probability)
        self._mechanisms = dict(mechanisms)
        self.assumptions, self.model_version = tuple(assumptions), model_version
        self.evidence_history = []
        self.edge_status = {(p,k):'ASSUMED' for k,m in mechanisms.items() for p in m.parents}
        self._order = []
        active, done = set(), set(self._u_names)
        def visit(key):
            if key in done:
                return
            if key in active:
                raise ValueError('cyclic causal mechanisms')
            if key not in self._mechanisms:
                raise ValueError('unknown causal parent')
            active.add(key)
            for parent in self._mechanisms[key].parents:
                visit(parent)
            active.remove(key)
            done.add(key)
            self._order.append(key)
        for key in mechanisms:
            visit(key)

    def _evaluate(self, world, intervention):
        if not set(intervention) <= self._mechanisms.keys():
            raise ValueError('do() can target endogenous variables only')
        state = copy.deepcopy(world.values)
        for key in self._order:
            mechanism = self._mechanisms[key]
            state[key] = copy.deepcopy(intervention[key]) if key in intervention else mechanism.function(
                {p:copy.deepcopy(state[p]) for p in mechanism.parents})
        return state

    def abduct(self, evidence):
        if not set(evidence) <= (self._u_names | self._mechanisms.keys()):
            raise ValueError('unknown evidence variable')
        compatible = [(w,w.probability) for w in self._worlds
            if all(self._evaluate(w,{})[key] == value for key,value in evidence.items())]
        normalizer = sum(p for _,p in compatible)
        if normalizer == 0:
            raise ValueError('zero-probability evidence; abstain')
        return tuple(World(copy.deepcopy(w.values),p/normalizer) for w,p in compatible), normalizer

    def _distribution(self, outcome, intervention, evidence, kind):
        if outcome not in self._u_names | self._mechanisms.keys():
            raise ValueError('unknown outcome')
        posterior, likelihood = self.abduct(evidence)
        masses = {}
        for world in posterior:
            value = self._evaluate(world,intervention)[outcome]
            try:
                hash(value)
            except TypeError as exc:
                raise ValueError('outcomes must be finite scalar values') from exc
            if isinstance(value,float) and not math.isfinite(value):
                raise ValueError('nonfinite outcome')
            masses[value] = masses.get(value,0) + world.probability
        return Distribution(tuple(masses.items()),kind,self.assumptions,likelihood,len(posterior))

    def observe(self, evidence, outcome):
        return self._distribution(outcome,{},evidence,'observational_conditional')

    def intervene(self, action, value, outcome):
        return self._distribution(outcome,{action:value},{},'scm_interventional_estimate')

    def counterfactual(self, evidence, intervention, outcome):
        return self._distribution(outcome,intervention,evidence,'scm_counterfactual_estimate')

    def estimate_effect(self, intervention, outcome, reference=None):
        treated = self._distribution(outcome,intervention,{},'scm_interventional_estimate')
        baseline = self._distribution(outcome,reference or {},{},'scm_interventional_estimate')
        # Paired potential-outcome distribution retains the same U in both arms.
        deltas = {}
        for world in self._worlds:
            delta = self._evaluate(world,intervention)[outcome] - self._evaluate(world,reference or {})[outcome]
            deltas[delta] = deltas.get(delta,0) + world.probability
        effect = Distribution(tuple(deltas.items()),'scm_individual_effect_estimate',self.assumptions)
        return {'kind':'scm_effect_estimate','effect':treated.mean-baseline.mean,
                'treated':treated,'reference':baseline,'individual_effects':effect,
                'model_version':self.model_version,'assumptions':self.assumptions}

    def sample(self, count, seed=0, intervention=None):
        if count < 0:
            raise ValueError('negative sample count')
        rng = random.Random(seed)
        worlds = rng.choices(self._worlds, weights=[w.probability for w in self._worlds], k=count)
        return [self._evaluate(w,intervention or {}) for w in worlds]

    def update_hypothesis(self, edge, *, experimental_support, provenance):
        if edge not in self.edge_status or not provenance:
            raise ValueError('known edge and provenance required')
        # Records externally supplied evidence; never fits/replaces mechanisms.
        self.edge_status[edge] = 'EXPERIMENTALLY_SUPPORTED' if experimental_support else 'REJECTED'
        self.evidence_history.append({'edge':edge,'status':self.edge_status[edge],
            'provenance':copy.deepcopy(provenance),'model_version':self.model_version})
