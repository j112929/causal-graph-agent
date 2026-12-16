# Repository analysis and implementation plan

Initial inspection: the workspace contained uploaded attachments and no source,
package manifest, tests, or reusable runtime. Python 3.12 was available; pytest
was absent. There are no architecture conflicts to migrate. Start with standard
library asyncio, dataclasses, SQLite and unittest to keep the experiment offline.

| Milestone | Dependencies | Acceptance |
|---|---|---|
| M1: local vertical slice (complete) | Python 3.11 | delivery failure, competing experiments, local patch, successful recovery, scoped memory retrieval; deterministic offline tests |
| M2: general runtime hardening (complete) | M1 | durable in-flight recovery, external tool idempotency contracts, property-based scheduling tests, per-key versions and cancellation |
| M3: causal research (complete) | M1 | distributions over exogenous variables, abduction with ambiguous evidence, confounding benchmarks, calibrated uncertainty |
| M4: comparative evaluation (complete) | M2/M3 | seven implemented baselines, four environments, held-out partitions, repeated-seed uncertainty and ablations |
| M5: bounded policy evolution (complete) | M4 | independent evaluators and authenticated approval service; monitoring and regression-triggered rollback |
| M6: service and observability (complete) | M2 | API, graph visualization, OpenTelemetry export, persistent memory lifecycle |
| M7: distributed backends (complete) | validated M4 local semantics | leases, stale-worker rejection, isolation, backpressure and Ray adapter |

M1 includes a synchronous manually specified deterministic SCM, isolated in-memory
sandbox branches, trace replay, async DAG execution, versioned atomic invalidation,
SQLite event recording and checkpoint files, structured reflection, evidence-gated
memory, and an explicit human-approval policy registry. No network tools, production
infrastructure changes, LLM calls, model updates, or autonomous source modification.

Acceptance is measured by executed tests and generated benchmark reports. The toy
benchmark compares full rerun and incremental rerun; it does not claim comparisons
to ReAct or measured LLM/token performance. Full requested architecture is a roadmap,
not a completed production platform.

M2 and M3 acceptance evidence and commands: [M2-M3.md](M2-M3.md).
These milestones use standard-library exhaustive and seeded generative property
checks; no optional property-testing package or API is required.

M4/M5 local acceptance and trust boundaries: [M4-M5.md](M4-M5.md).
Seven baselines are explicit deterministic offline reference control flows.
B/D use infrastructure simulations and C executes generated Python fixtures.
M5 provides an independent signed evaluator, loopback authenticated approval
service, durable policy registry, monitoring and automatic rollback. Remote
identity provisioning and TLS remain deployment-owner responsibilities.

M6/M7 acceptance: [M6-M7.md](M6-M7.md). The distributed backend uses a single
durable SQLite coordinator, real process/Ray workers, fenced at-least-once execution
and scheduling/state isolation. HA consensus and hard OS sandbox limits are
deployment infrastructure, not properties inferred from local integration tests.
