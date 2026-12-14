# CausalGraphAgent

An offline Python 3.11+ research prototype of evidence-driven incremental recovery.
No API key, paid model, or third-party runtime dependency is required.

```sh
cd /workspace/causal-graph-agent
python -m unittest discover -s tests -v
python -m causal_graph_agent.demo --output results
python -m causal_graph_agent.demo --benchmark --output results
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
  log, JSON checkpoints and atomic versioned graph patches.
- `causal.py`: manually specified deterministic SCM, isolated simulator,
  competing hypotheses, controlled intervention records and Wilson bounds.
- `replay.py`: trace reconstruction and sandbox execution replay.
- `memory.py`: evidence-gated in-memory causal records, scoped retrieval,
  contradiction rejection and revocation.
- `evolution.py`: immutable configuration, bounded candidate registry,
  held-out/regression checks, explicit approval gate, rollback and emergency stop.
- `demo.py`: first end-to-end workflow and repeated-seed recovery comparison.

Read [the implementation plan](docs/PLAN.md), [formal local semantics](docs/SPEC.md),
and [architecture decision](docs/adr/0001-local-semantics.md).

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

This is milestone M1, not the full nine-phase platform. No distributed backend,
LLM provider, API server, UI, automated causal discovery, general latent-variable
abduction, property-based suite, production approval service, or OpenTelemetry
export is implemented. Memory and governance registries are process-local.
Checkpoints require the same supplied task definitions and graph version; action
code is not serialized. External side effects and exactly-once execution are not
supported. Action IDs identify attempts, not an external deduplication guarantee.
Concurrent batches join before the next scheduling round. Declared reads and
writes are trusted adapter contracts, not an operating-system security sandbox.

SCM context is a point-mass distribution with known exogenous variables. Evidence
inconsistent with it causes abstention. Simulator interventions support conclusions
only within this controlled environment. Repeated experiments do not eliminate
model misspecification. Human approval and evaluation values are supplied by the
trusted caller; production use needs authenticated independent services. No
self-modification or production infrastructure access is performed.
