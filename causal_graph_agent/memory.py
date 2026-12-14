import copy
from dataclasses import dataclass, field
from .causal import Evidence


@dataclass
class Experience:
    context: dict
    initial_state: dict
    action: dict
    observed_outcome: dict
    candidate_causal_mechanism: str
    intervention_evidence: list[Evidence]
    counterfactual_estimate: dict
    confidence: float
    applicability_conditions: dict
    environment_version: str
    model_version: str = 'deterministic-v1'
    verification_status: str = 'CANDIDATE'
    version: int = 1
    history: list[str] = field(default_factory=lambda: ['CANDIDATE'])


class Memory:
    def __init__(self):
        self.episodic, self.reflections, self.causal, self.skills = [], [], [], []

    def activate(self, record):
        evidence = record.intervention_evidence
        if not evidence or any(e.kind != 'sandbox_intervention' or e.environment_version != record.environment_version
            or e.intervention != record.action or e.success_lower_bound < .8 or e.effectiveness <= 0 for e in evidence):
            raise ValueError('insufficient controlled evidence')
        record = copy.deepcopy(record)
        if any(r.applicability_conditions == record.applicability_conditions and r.action == record.action
               and r.observed_outcome != record.observed_outcome and r.verification_status == 'ACTIVE' for r in self.causal):
            raise ValueError('contradictory memory')
        record.history.extend(['EXPERIMENTALLY_SUPPORTED', 'VALIDATED', 'ACTIVE'])
        record.verification_status = 'ACTIVE'
        self.causal.append(record)
        return record

    def retrieve(self, context):
        return [copy.deepcopy(r) for r in self.causal if r.verification_status == 'ACTIVE' and
                all(context.get(k) == v for k,v in r.applicability_conditions.items()) and
                context.get('environment_version') == r.environment_version]

    def revoke(self, index):
        record = self.causal[index]
        record.verification_status = 'REVOKED'
        record.version += 1
        record.history.append('REVOKED')
