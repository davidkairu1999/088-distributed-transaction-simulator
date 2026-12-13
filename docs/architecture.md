# Architecture and transaction boundaries

Inventory, fulfillment and orchestrator are three independent processes with separate SQLite databases. Each database uses DELETE journaling, synchronous FULL, a 50 ms busy timeout, bounded file size and a lifetime process lock. Paths, sidecars and lock files reject symlinks, hardlinks and unexpected file types. Explicit initialization alone creates a new database and persistent owner marker; it refuses every pre-existing database, marker or SQLite sidecar at that target. Normal connections use SQLite URI `mode=rw`, reject missing/empty storage and verify the original device/inode against that marker on reopen and throughout the owner lifetime. Even initialization refuses a previously used marker path. Reopen verifies the fixed schema, role and domain invariants. Database copying/migration or restoring a renamed file requires a separately designed recovery procedure; the base application does not silently accept it. The local filesystem owner is trusted; these checks do not defend against an owner rewriting code and data together.

## Participant state

A reservation request binds saga ID, participant, kind, quantity and stable step ID. The saga ID derives from the exact client idempotency key; step IDs derive from saga/participant/kind. A successful local transaction changes availability, records the reservation and inserts its immutable receipt together. A rejected reservation also receives a durable receipt. Therefore an exact retry cannot change an old rejected decision after capacity later becomes available.

Release is a distinct stable operation, bound to the original reservation and quantity. Its transaction marks that reservation inactive, restores capacity once and inserts its own receipt. Unknown reservations are not treated as proof that an earlier remote reserve failed. Conflicting reuse of an operation ID is rejected. Every receipt includes a SHA256 over its canonical fields; this is consistency evidence, not a signature or authentication mechanism.

Conservation is independently checkable: available plus quantities of active reservations equals 12 inventory units or 4 fulfillment slots. Reopen cross-checks reservation state against the complete reserve/release receipt set. There is no shared transaction across services.

## Durable orchestrator

The orchestrator persists request binding, four fixed action IDs, attempt counts, received receipts, uncertainty flags, next action, state version and bounded history. Before HTTP, a short transaction claims one action and increments its durable attempt count. HTTP runs after that transaction ends. A second transaction accepts a matching receipt or records an unknown outcome. A stale completion cannot overwrite a newer state version.

Forward actions are inventory reserve then fulfillment reserve. Only two successful durable receipts establish `completed`. A definitive rejection initiates compensation for known successful reservations. Compensation order is fulfillment release then inventory release. The explicit cancellation of a completed synthetic saga demonstrates both reversals; it is a new history event, not a change to existing receipts.

| State | Meaning |
|---|---|
| pending / running | Forward work remains; receipts and unknown flags expose exact progress |
| compensating | Reverse actions remain for known successful reservations |
| completed | Both forward effects are known committed |
| rejected | Initial reservation definitively rejected; no known successful effect requires compensation |
| compensated | All known effects selected for compensation have durable release receipts |
| manual_review | An action exhausted its three persisted attempts with an unresolved outcome |

`manual_review` is terminal for this base implementation. It does not mean all effects were reversed or that an unknown participant operation was absent. No hidden reset or operator reconciliation endpoint resumes it.

## Reconciliation and restart

Each attempt checks the fixed participant's role and current process boot identity, then queries the exact operation receipt. If present, its hash, saga, step, participant, kind and quantity must match. If absent, the worker retries the same exact operation ID. A missing receipt alone is not proof that an in-flight request cannot commit later. Participant idempotency makes that identical retry safe.

On orchestrator restart, a persisted in-flight marker becomes unknown. Its already consumed attempt remains consumed. The next bounded attempt reconciles/retries the same ID; an exhausted interrupted attempt becomes `manual_review`. Known receipts and compensation progress survive restart. One worker serializes progression; clients submit, inspect and request completed-saga cancellation but do not execute arbitrary steps.

## HTTP and fault scope

Only the configured canonical 127.0.0.1 endpoints are contacted. Redirects and proxy environment are disabled. Raw streamed response bytes and the whole request duration are bounded; timeouts are not merely per-read socket limits. HTTP errors, malformed responses and identity mismatches remain unknown remote outcomes. Only a valid bound receipt saying `rejected` establishes business rejection.

Participant endpoints are `GET /health`, `GET /snapshot`, `GET /receipts/{step_id}` and `POST /operations`. Orchestrator endpoints are `GET /health`, `POST /sagas`, `GET /sagas/{saga_id}` and `POST /sagas/{saga_id}/cancel`. Requests reject extra fields, duplicate JSON keys, nonfinite values and invalid identifiers. Configuration cannot register arbitrary endpoint URLs.

The trusted harness may select exact startup-only fault targets: a two-second response delay after a committed operation, one 503 before mutation, persistent 503 for one exact step, and an orchestrator pause after a persisted receipt. These are deliberately injected faults, not natural incident statistics. The pause uses an inherited private pipe and a bounded wait; it is not a public workflow API.

The implementation has bounded lifetime state, a single worker, no parallel saga scheduling, participant replication, distributed consensus or distributed ACID guarantee. Compensation is a business operation that can itself fail. Uncertain held resources are intentionally visible.
