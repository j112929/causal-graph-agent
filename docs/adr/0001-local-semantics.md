# ADR 0001: controlled local runtime before distributed execution

Accepted for M1; extended by ADR 0002 and ADR 0003 for M2/M3. Task DAG and causal equations are separate objects. Explicit read/write
sets connect actions to state. Tasks run concurrently only when their state access
sets do not conflict. Each worker gets a private snapshot; only declared writes
commit. A graph version fence rejects late results. Retries remain runtime
transitions, never edges. Patches validate a copy before committing.

SQLite event IDs are unique, giving duplicate-delivery suppression. JSON
checkpoints retain node status, input fingerprints, state, graph version and event
history. Recovery resets RUNNING to PENDING. This provides local reconstruction;
it cannot guarantee exactly-once external side effects. External adapters require
an idempotency contract before they can be safely enabled.

Recorded trace replay never executes a tool. Sandbox execution replay and changed
action experiments use independent restored environments. SCM predictions are
labelled estimates and never constitute experimental evidence. The MVP assumes
known exogenous context and no hidden confounding in its synthetic environment.
Unsupported contexts must abstain. Experiment evidence is valid only in its stated
context. Promotion requires regression evaluation and an explicit human approval
argument; this is a library trust boundary, not authenticated production approval.
