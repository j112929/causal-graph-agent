# CausalGraphAgent

An offline Python 3.11+ research prototype of evidence-driven incremental recovery.
No API key or paid model is required. Cryptography supplies Ed25519 signatures
for independent evaluation receipts; OpenTelemetry exports real execution spans.

```sh
cd /workspace/causal-graph-agent
python -m pip install -r requirements-lock.txt
python -m unittest discover -s tests -v
python -m causal_graph_agent.demo --output results
python -m causal_graph_agent.demo --benchmark --output results
python -m causal_graph_agent.research
python -m causal_graph_agent.evaluation.suite
python -m causal_graph_agent.governance_demo
python -m causal_graph_agent.service_demo
```

The delivery workflow loads configuration, installs dependencies, builds, tests,
and evaluates. An incompatible dependency fails the build. Independent sandbox
branches test dependency repair and cache repair from the same snapshot. The
supported repair invalidates install and its descendants while preserving load.
The result enters scoped causal memory and is rejected for a different compiler
or environment version. Recorded trace replay executes no tools; execution replay
is a separate isolated simulator operation.

The authenticated API/dashboard and remote-worker guide is in [M6/M7 usage](docs/M6-M7.md).
Install requirements-ray.txt to exercise the real Ray adapter.

Implemented modules:

- `runtime.py`: async conflict-aware DAG batches, retry/timeout/budget checks,
  failure blocking, explicit read/write sets, input fingerprints, SQLite event
  log with transactional runtime images, crash recovery, external idempotency
  contracts, per-key versions, cancellation, JSON checkpoints and atomic patches.
- `causal.py`: manually specified deterministic SCM, isolated simulator,
  competing hypotheses, controlled intervention records and Wilson bounds.
- `scm.py`: finite joint exogenous distributions, exact posterior abduction,
  interventions and counterfactual distributions under explicit assumptions.
- `research.py`: confounding controls and seeded uncertainty/calibration evaluation.
- `tools.py`: explicit external provider idempotency adapter contract.
- `replay.py`: trace reconstruction and sandbox execution replay.
- `memory.py`: evidence-gated in-memory causal records, scoped retrieval,
  contradiction rejection and revocation.
- `evolution.py`: immutable configuration, bounded candidate registry,
  held-out/regression checks, explicit approval gate, rollback and emergency stop.
- `evaluation/`: seven reference baselines, four fixtures, disjoint manifests,
  measured uncertainty/ablations and an independent evaluator executable.
- `promotion.py`, `approval_service.py`: durable policy registry, Ed25519 receipt
  verification, authenticated reviewer approval and automatic rollback.
- `policy_runtime.py`: versioned deployed-policy execution and emergency stop.
- `service.py`, `dashboard.html`, `telemetry.py`: authenticated API, graphs,
  timeline, provenance/history views and OpenTelemetry JSONL/OTLP export.
- `durable_memory.py`: transactional lifecycle, versioning, drift and rollback.
- `distributed.py`, `worker.py`, `backends.py`: durable leases, remote process/Ray
  workers, version fences, resource placement, cancellation and experiment quotas.
- `demo.py`: first end-to-end workflow and repeated-seed recovery comparison.

Read [the implementation plan](docs/PLAN.md), [formal local semantics](docs/SPEC.md),
and [architecture decisions](docs/adr/0001-local-semantics.md).
See [M2/M3 acceptance evidence](docs/M2-M3.md), [durability semantics](docs/adr/0002-durable-local-runtime.md),
and [finite causal inference](docs/adr/0003-finite-causal-inference.md).
[M4/M5 acceptance and service usage](docs/M4-M5.md) explain the comparative
benchmark and authenticated promotion flow.

## Measured results

The checked-in `results/demo.json` contains hypotheses, interventions, provenance
and the complete event trace. `results/checkpoint.json` contains runtime state.
`results/benchmark.json` records 10 seeds and both strategies. All runs succeeded;
full rerun used 8 workflow invocations and incremental recovery used 7. Each arm
used an additional 80 sandbox action invocations for experiments. Both use the
same experimentally chosen repair, so this is an ablation of rerun scope, not a
comparison to an independently implemented non-causal agent. The fault and its
repair are deterministic; seeds vary an irrelevant noise variable. Statistical
intervals here quantify no meaningful real-world causal uncertainty.

The M4 report, [results/comparative.json](results/comparative.json), contains 280
held-out episodes across seven reference policies and four fixtures. In this
synthetic suite, ReAct and the causal policies all achieved full success. Full
local-agent evaluation averaged 8.75 total calls per episode versus 23.2 for
causal replanning without frozen skills. Development memory learning separately
cost 550 calls. These results do not establish performance on published LLM
benchmarks or real infrastructure.

[results/governance-validation.json](results/governance-validation.json) records
signed independent evaluation, six observed authorization rejections, test-reviewer
promotion, and automatic rollback after injected context drift. The registry and
credentials were temporary; no production policy or actual human approval was
used. Detailed definitions and limitations are in [M4/M5 acceptance](docs/M4-M5.md).

## Docker demonstration

```sh
docker build -t causal-graph-agent .
docker run --rm -v "$PWD/results:/app/results" causal-graph-agent
docker run --rm -v "$PWD/results:/app/results" causal-graph-agent --benchmark
docker run --rm --entrypoint python -v "$PWD/results:/app/results" causal-graph-agent -m causal_graph_agent.evaluation.suite
docker run --rm --entrypoint python -v "$PWD/results:/app/results" causal-graph-agent -m causal_graph_agent.governance_demo
```

The Docker image runs the offline tests during build. CI repeats tests on Python
3.11–3.13. Docker execution depends on a local Docker installation.

## Scope and boundaries

M1–M7 are implemented for the documented research scope. The approval registry is
durable; the original M1 Controller remains a separate memory-only simulator and
cannot deploy policies to it. The new coordinator, API/UI,
persistent memory and process/Ray adapters extend the trusted local runtime.
Automated causal discovery, real LLM-provider benchmarking, HA coordination and
hard OS sandbox isolation remain outside this research implementation. Distributed
commits are fenced; execution is at-least-once and external effects still require
provider idempotency.

For durable runs, pass `EventLog("run.sqlite")` to Runtime and retain `run_id`.
Resume with `Runtime.resume(graph, log, run_id)`. Graph definitions must match;
bump `action_version` whenever an action or its assumptions change. Use
`runtime.update_state(changes)` for fenced updates and `runtime.patch(...)` for
durable graph updates. Plain Python actions are trusted code; external effects
require an `ExternalAction` with an explicit provider-side atomic deduplication
contract. Cancellation cannot undo an already committed external effect. See the
ADR for the required provider retention and recovery semantics.

M1's point-context SCM remains available. `FiniteSCM` supports exact abduction over
finite weighted joint worlds, including ambiguous evidence and explicit hidden
common causes. It does not discover confounders or identify mechanisms from
observational data. Outcome uncertainty and measured calibration are conditional
on the supplied model; model misspecification remains possible. The research
report includes positive, null-effect and randomized confounding controls plus
20 independent-seed intervention trials. No model estimate automatically becomes
experimentally verified memory.

M5 promotion requires a signed independent evaluation and distinct authenticated
reviewer approval; caller-supplied boolean approval/scores cannot promote the
durable registry. The service is loopback-only. Separate OS identities, protected
evaluator/reviewer credentials and a TLS gateway are required before remote or
non-test deployment. The governance demo uses an ephemeral test reviewer, not an
actual human approval. No autonomous source changes, model-weight updates or
production infrastructure access are performed.
