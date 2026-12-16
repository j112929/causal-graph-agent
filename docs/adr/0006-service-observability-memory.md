# ADR 0006: authenticated API, inspectable graphs and durable experience

Accepted for M6. A threaded standard-library HTTP service exposes JSON runs,
serialized task graphs, event timelines, graph patches, experiment comparisons,
causal graph metadata, memory provenance and policy history. The dashboard is
bundled HTML/SVG/JavaScript with no external CDN. Credentials stay in the browser's
memory and are never embedded in its source or stored in localStorage. All API
access requires separate reader/operator/worker bearer roles. The general API
cannot promote policies: the M5 authority remains the approval boundary.

The new service executes serializable allowlisted actions, not arbitrary submitted
Python, shell, pickles or code. Trusted Python callables continue to use the M2
local runtime. The default listen address is loopback. Remote workers require an
explicit reachable service address behind TLS/authentication infrastructure; this
is not an internet-hardened multi-tenant service.

DurableMemory stores immutable SQLite revisions and enforces candidate → supported
→ validated → active → deprecated/revoked transitions with optimistic version
checks. Evidence must be controlled, reproducible, environment-matched and pass
the existing confidence/effectiveness checks. Contradictory active experiences
are rejected. Environment-version drift deprecates mismatched active records.
Rollback copies historical content into a new untrusted candidate rather than
silently resurrecting revoked trust. Operator-provided evidence remains a trusted
input; signatures on third-party experiments are not invented here.

Actual OpenTelemetry SDK spans export as JSONL and optionally OTLP/HTTP protobuf.
Task spans retain lease-attempt start/end timing, and audit-event spans carry run,
task, graph/state versions, action, experiment and supplied causal/reflection/policy
identifiers. SQLite commits precede export. Event sequence numbers support collector
deduplication after restart; traces are at-least-once, while the durable event log
is the execution source of truth. EventLog(observer=Telemetry(...)) also supports
tracing the original local runtime without changing its execution semantics.

Policy history is read-only from policies.sqlite in the service directory. Run
M5's approval service against that same registry to inspect actual deployment
history; absent configuration produces an empty view, not fabricated policies.
