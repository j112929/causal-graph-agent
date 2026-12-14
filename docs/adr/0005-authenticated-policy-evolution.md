# ADR 0005: independent signed evaluation and authenticated promotion

Accepted for M5. The M1 Controller is a memory-only simulator and has no authority
over the durable M5 deployment registry. The new Authority is the sole local
registry used by PolicyRunner. Its allowed proposal is a planning_strategy from
the seven implemented references. Unsupported fields, including objectives,
permissions, evaluation, audit and budgets, are rejected outside the reasoner.

Authority persists immutable rules, candidates, approval bindings, receipts,
deployment versions, consumed receipt digests, emergency stop and chained audit
records in SQLite FULL-synchronous transactions. All mutations serialize through
BEGIN IMMEDIATE. Active-policy base versions prevent stale promotion. History is
append-only: rollback deploys a new version pointing to a prior policy and revokes
the failed candidate. Hash-chain verification detects accidental/offline audit
mutation; it is not an external cryptographic anchor against a database owner.

The evaluator executable owns an Ed25519 private key. Authority holds its public
key only. Fixed evaluation definitions select disjoint development, candidate-round
held-out and monitoring-window cases. It runs both incumbent and candidate;
receipts bind policy digests, base version, purpose, round/window, code digest,
manifest, expiry, metrics and report digest. Scores cannot be supplied through the
promotion HTTP API. The fixed utility is success minus 0.001 times all episode
tool calls. Negative transfer is lost baseline successes. Any such regression,
permission violation or absent minimum improvement rejects promotion.

The independent worker uses a durable, bounded work ledger (3 promotion rounds,
32 total jobs, 60-second evaluation deadline). Completed jobs return cached signed
results; interrupted reservations fail closed for trusted operator recovery.
The proposing policy cannot reset this ledger. Registered candidates consume the
separate immutable authority iteration/experiment budget.

The loopback HTTP service authenticates distinct bearer credentials for proposer,
evaluator delivery, human reviewer, operator and monitor. Review approval binds
exactly to the latest receipt and cannot come from the proposal identity. A new
receipt clears old approval. Only the operator can promote, after authenticated
review; a boolean flag cannot satisfy this gate. Receipt replay, wrong purposes,
expired evaluations and altered definitions are rejected. Rejections are audited.

Monitoring uses independently signed fresh windows. It compares current results
with both fallback performance and the accepted promotion reference. Lost baseline
successes, unsafe outcomes or degradation beyond tolerance automatically restore
the prior policy. A registered context-drift scenario exercises that path with real
fixture executions. This is a local simulator monitoring integration, not live
production infrastructure telemetry. Emergency stop persists, blocks proposals,
promotion and new PolicyRunner work, and interrupts active local workers on the
runner's polling boundary. External effects already committed cannot be undone.

Security boundary: run the authority, independent evaluator and reviewer under
separate trusted identities/permissions before non-test use. The proposer must
not read evaluator private keys, reviewer tokens or write the authority database.
The local setup/demo intentionally co-locates ephemeral test credentials; that
proves protocol behavior, not OS-level privilege separation. This service binds
loopback only. Remote access requires a TLS/authentication gateway and credential
provisioning by the deployment owner. Tests simulate the reviewer identity and
never claim an actual human or production approval occurred.
