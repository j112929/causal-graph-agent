# Local semantics

M2/M3 extend these original M1 semantics with [transactional durability](adr/0002-durable-local-runtime.md)
and [finite distribution inference](adr/0003-finite-causal-inference.md).
The point-mass SCM described below remains the compatible M1 API; use FiniteSCM
for weighted joint P(U), posterior abduction and predictive distributions.
Checkpoint schema 2 is required; M1 demo checkpoints can be regenerated with the
current demo command. Older checkpoint images are rejected rather than guessed.

A graph G=(N,E,v) must be acyclic. A task is runnable when all predecessors
succeeded. Failure blocks transitive dependants. Successful results are reused
only when declared read values match their recorded fingerprint and the task is
marked reusable (no external side effects). A write can invalidate a previously
successful reader even if it is not a causal descendant. Invalidation includes
DAG descendant closure. A patch compares its base version and commits atomically.
The local runtime owns state; callers must not mutate it while a run is active.

The finite deterministic SCM is M=(U,V,F,P(U)) with P(U) a point mass on the
provided context. Interventions replace equations. Evidence checks the supplied U;
this is not general latent-variable abduction. Causal edges start as assumptions;
only isolated controlled interventions support memory promotion. No discovery
algorithm or observational causal identification is supplied.

Governance is immutable data. Allowed policy fields are planning strategy, prompt,
and skill selection. Experiment count and cost are bounded. Held-out evaluations
must be disjoint from development cases, pass regressions, and improve the score.
Emergency stop prevents proposal and promotion. Rollback returns a recorded prior
version. Production enforcement requires independent identities and storage.
