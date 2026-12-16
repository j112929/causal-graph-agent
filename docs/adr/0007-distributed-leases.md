# ADR 0007: fenced remote workers before distributed storage

Accepted for M7. One durable SQLite coordinator schedules authenticated remote
workers. BEGIN IMMEDIATE serializes claims, graph patches and result commits.
Worker registration produces a new session; each attempt has a unique ownership
lease token, graph version, task generation and captured per-key state versions.
A commit must satisfy all fences and the declared output contract. Duplicate
completion deliveries return the previous acknowledgement without a second event
or state update. Worker re-registration fences old sessions.

Workers heartbeat before lease expiry and cannot extend beyond the task deadline.
Abandoned leases are reclaimed when workers claim again; a replacement repeats
the same logical action ID with a new lease token. Retry exhaustion fails the task
and blocks dependants. This is at-least-once execution with fenced commits, not
exactly-once external effects. Built-ins are pure bounded operations. Extending
workers to external side effects requires the M2 provider idempotency contract.

Serialized graphs use one producer per state key and require the producer to be
an ancestor of its reader. This explicit dataflow contract avoids ambiguous result
reuse. Patches validate atomically, version the graph, invalidate the dependency
closure plus affected state readers/writers, and reject late results. Unaffected
completed tasks remain reusable. Removed producers lose their state outputs.
Cancellation clears ownership for the requested descendant closure.

Capacity accounting uses worker-declared CPU/memory reservations, a pending-task
limit, global inflight limit and separate production/experiment slot quotas.
Experiment branches have separate run state, graph, leases and audit IDs. These
are scheduling/state-isolation guarantees, not cgroup/container memory enforcement.
Workers are trusted registered executors; action payloads cannot introduce code.

A common Backend protocol provides asynchronous local drivers, independent Python
process workers and real Ray remote tasks using the same HTTP lease protocol.
Ray owns placement of worker tasks, while the coordinator owns graph semantics.
Local Ray startup keeps token authentication enabled using an owner-only writable
token file. Existing Ray clusters require their owner's authentication configuration
and an API address reachable from every node. Loopback addresses only work on the
same host. No multi-machine throughput or partition-tolerance claims are inferred
from the tested local Ray cluster.

The coordinator remains a single control-plane node with local-disk durability.
There is no claim of high-availability consensus or safe SQLite use over a network
filesystem. The API/Backend boundary permits a future PostgreSQL coordinator.
Clocks used for expiry are exclusively coordinator clocks; workers receive renewal
intervals and do not compare host timestamps. Durable state survives coordinator
restart. An unreachable coordinator cannot accept commits; stale leases fail closed.
