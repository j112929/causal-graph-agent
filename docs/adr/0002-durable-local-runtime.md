# ADR 0002: durable local attempts and provider idempotency

Accepted for M2. SQLite WAL with synchronous FULL persists each event and its
complete runtime image in one transaction. `Runtime.resume(graph, log, run_id)`
loads that image. Task definitions are supplied by trusted application code and
must match the stored graph signature, including explicit `action_version`, sets,
retry/timeout/cost settings and external contract version. Authors must bump
`action_version` for changed actions, preconditions, success predicates or
assumptions. Callables are never loaded from storage.

A dispatch persists its logical execution key before invoking an action. Retries
and interrupted attempts use the same key and declared input request. An input
change or new graph invalidation receives a new key. Provider adapters must
atomically deduplicate the effect and store its request and result server-side,
reject changed requests under the same key, and retain keys for the full recovery
window. A local cache cannot provide that guarantee. `ExternalAction` requires an
explicit provider guarantee; the caller is responsible for its truth. The crash
test kills a child immediately after the SQLite test provider commits an effect,
then verifies resume fetches the same keyed result without another effect.

Every call consumes budget before dispatch. Recovery restores spent cost and the
original limit. Interrupted attempts can resume without consuming another retry
slot, but each resumed call still consumes cost; exhaustion fails the task.
Completed images reuse outputs without calling the provider. An attempt timeout
or cancellation does not prove a remote effect was rolled back.

Per-key monotonic versions reject stale worker writes and ABA changes. Successful
reuse also checks input values, read versions, output versions and `reusable`.
`update_state` is the supported mutation API, especially during a run. Direct
mutation is retained for M1 compatibility but bypasses in-flight fences. Read sets
must include all assumptions and precondition dependencies. External actions see
only declared inputs; pure actions remain trusted Python code.

Use `Runtime.patch`, not direct `Graph.patch`, on a running/durable runtime. It
validates a copy and atomically records the new graph image with its audit event;
recovery requires matching new task definitions. Standalone Graph.patch remains
available for detached graph manipulation. Cancelling a task cancels its pending
and running descendant closure; cancelling the run drains its workers. It cannot
undo already committed side effects. SQLite is local single-controller durability,
not a distributed ownership/lease protocol.
