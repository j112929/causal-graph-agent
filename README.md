# CausalGraphAgent

An offline Python 3.11+ research prototype of evidence-driven incremental recovery.
No API key, paid model, or third-party runtime dependency is required.

```sh
cd /workspace/causal-graph-agent
python -m unittest discover -s tests -v
python -m causal_graph_agent.demo --output results
python -m causal_graph_agent.demo --benchmark --output results
python -m causal_graph_agent.research
```

The delivery workflow loads configuration, installs dependencies, builds, tests,
and evaluates. An incompatible dependency fails the build. Independent sandbox
branches test dependency repair and cache repair from the same snapshot. The
supported repair invalidates install and its descendants while preserving load.
The result enters scoped causal memory and is rejected for a different compiler
or environment version. Recorded trace replay executes no tools; execution replay
is a separate isolated simulator operation.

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
- `demo.py`: first end-to-end workflow and repeated-seed recovery comparison.

Read [the implementation plan](docs/PLAN.md), [formal local semantics](docs/SPEC.md),
and [architecture decisions](docs/adr/0001-local-semantics.md).
See [M2/M3 acceptance evidence](docs/M2-M3.md), [durability semantics](docs/adr/0002-durable-local-runtime.md),
and [finite causal inference](docs/adr/0003-finite-causal-inference.md).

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

## Docker demonstration

```sh
docker build -t causal-graph-agent .
docker run --rm -v "$PWD/results:/app/results" causal-graph-agent
docker run --rm -v "$PWD/results:/app/results" causal-graph-agent --benchmark
```

The Docker image runs the offline tests during build. CI repeats tests on Python
3.11–3.13. Docker execution depends on a local Docker installation.

## Scope and boundaries

M1, M2 and M3 are implemented. Distributed backends, LLM providers, API/UI,
automated causal discovery, production approval services and OpenTelemetry export
remain M4–M7 work. Memory/governance registries are still process-local.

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

Human approval/evaluation values are supplied by a trusted caller; production
use requires authenticated independent services. No autonomous source changes,
model-weight updates or production infrastructure access are performed.
