"""M1 in-memory proposal simulator (no deployment authority).

Use promotion.Authority and approval_service for authenticated M5 deployments.
The boolean approval API below is retained only for original offline examples.
"""
from dataclasses import dataclass
import copy


@dataclass(frozen=True)
class Governance:
    max_iterations: int = 3
    experiment_budget: float = 10
    allowed_fields: frozenset = frozenset({'planning_strategy', 'prompt_template', 'skill_selection'})


class Controller:
    def __init__(self, governance=Governance()):
        self.governance = governance
        self.iterations, self.spent = 0, 0
        self.stopped = False
        self.active = {}
        self.versions = [{}]
        self.candidates = {}
        self.audit = []

    def propose(self, changes, cost):
        if self.stopped or not set(changes) <= self.governance.allowed_fields:
            raise PermissionError('governance boundary')
        if cost < 0 or self.iterations >= self.governance.max_iterations or self.spent + cost > self.governance.experiment_budget:
            raise ValueError('improvement budget exhausted')
        self.iterations += 1
        self.spent += cost
        self.candidates[self.iterations] = copy.deepcopy(changes)
        self.audit.append(('proposed', self.iterations))
        return self.iterations

    def promote(self, candidate, *, human_approved, development_ids, heldout_ids, before, after, regressions):
        if self.stopped or not human_approved:
            raise PermissionError('human approval required')
        if not heldout_ids or set(development_ids) & set(heldout_ids):
            raise ValueError('evaluation leakage')
        if regressions or after <= before:
            raise ValueError('held-out regression or no improvement')
        self.active = {**self.active, **copy.deepcopy(self.candidates[candidate])}
        self.versions.append(copy.deepcopy(self.active))
        self.audit.append(('promoted', len(self.versions)-1))

    def rollback(self):
        if len(self.versions) < 2:
            raise ValueError('no prior policy')
        self.versions.pop()
        self.active = copy.deepcopy(self.versions[-1])
        self.audit.append(('rollback', len(self.versions)-1))

    def emergency_stop(self):
        self.stopped = True
        self.audit.append(('emergency_stop', True))
