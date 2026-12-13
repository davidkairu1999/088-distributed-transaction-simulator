# 088 — Distributed Transaction Simulator

A durable saga orchestrator coordinates two independent HTTP services: fictional inventory and fulfillment reservations. Each process owns a separate SQLite database. Stable operation IDs and immutable participant receipts make retries repeat-safe; compensation runs in reverse order.

A timeout is an **unknown outcome**, not proof that a reservation failed. The orchestrator queries a participant's durable receipt and, if necessary, retries the same operation ID. Three exhausted ambiguous attempts produce `manual_review`, preserving known effects and uncertainty. This laboratory does not provide an atomic distributed ACID transaction.

## Install

Use Python 3.12 from this independent repository:

```sh
mkdir -p .scratch/build-temp .scratch/manual .cache/pip evidence
python3.12 -m venv .venv
TMPDIR="$PWD/.scratch/build-temp" PIP_CACHE_DIR="$PWD/.cache/pip" .venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
TMPDIR="$PWD/.scratch/build-temp" .venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/python -m pip check
```

## Run independent services

Initialize each new database once, before starting the services:

```sh
for role in inventory fulfillment orchestrator; do
  .venv/bin/sagalab "$role" --initialize --database ".scratch/manual/$role.db" --inventory-port 18088 --fulfillment-port 18089 --orchestrator-port 18090
done
```

Initialization requires unused database and owner-marker paths and exits without starting a server. Do not rerun initialization to resume existing work. Normal startup opens existing storage only; a missing, empty or replaced database fails closed instead of resetting receipts.

Run these in three separate foreground terminals. Ports must be explicitly owned, distinct and unused. No command scans for services or replaces an existing listener.

```sh
.venv/bin/sagalab inventory --database .scratch/manual/inventory.db --inventory-port 18088 --fulfillment-port 18089 --orchestrator-port 18090
```

```sh
.venv/bin/sagalab fulfillment --database .scratch/manual/fulfillment.db --inventory-port 18088 --fulfillment-port 18089 --orchestrator-port 18090
```

```sh
.venv/bin/sagalab orchestrator --database .scratch/manual/orchestrator.db --inventory-port 18088 --fulfillment-port 18089 --orchestrator-port 18090
```

Submit one fictional saga:

```sh
curl --fail-with-body http://127.0.0.1:18090/sagas -H 'content-type: application/json' -d '{"key":"example","quantity":2,"slots":1}'
```

Poll `GET /sagas/{saga_id}` using the returned ID. Identical submissions return the existing saga; changed arguments under the same key return 409. Inspect participant conservation at `GET /snapshot` on ports 18088 and 18089. Stop only your foreground processes with Ctrl-C. Restarting the orchestrator against its same database resumes pending work with the original IDs and remaining attempt budgets.

`POST /sagas/{saga_id}/cancel` is an explicit synthetic cancellation allowed only after completion. It records a new durable compensation request and releases fulfillment before inventory. It does not edit prior receipts and cannot reset `manual_review`.

## Demonstration and checks

```sh
PROJECT100_EVIDENCE_DIR="$PWD/evidence" .venv/bin/python scripts/demo.py
.venv/bin/ruff check sagalab tests scripts
.venv/bin/ruff format --check sagalab tests scripts
.venv/bin/pytest --cov=sagalab --cov-branch --cov-report=term-missing
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip
.venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
```

The harness starts actual independent services and deliberately injects bounded failures through startup-only controls. Its sole stdout JSON equals `evidence/runtime.json`, including partial failures and owned cleanup. Installed-wheel verification retains a distinct runtime receipt. Read [verification](docs/verification.md) for measured observations; protocol fixtures are not substituted for the required real HTTP evidence.

## Limits

Inventory starts with 12 units and fulfillment with 4 slots. There are at most 32 sagas, 32 reservations and 64 participant receipts per service; each saga action has at most 3 durable attempts. HTTP requests are at most 4096 bytes and replies 64000 bytes. Each remote operation has a 0.7-second total deadline. One worker serializes orchestration; no network operation occurs inside a database transaction.

Loopback endpoints, local storage ownership and startup controls are trusted. There are no payments, purchases, consensus, distributed locks, production authentication or automatic repair of unresolved outcomes. See [architecture](docs/architecture.md), [learning guide](docs/learning-guide.md) and [project report](docs/project-report.md).

Personal documentation review, walkthrough and independent implementation remain pending. The reserved operator-approved reconciliation CLI is unimplemented.

## Recorded authoring results

The full local gate passed 66 tests with zero failures, errors or skips, Ruff, dependency consistency and builds. Statement coverage was 721/812 (88.79%), branch coverage 241/314 (76.75%) and combined coverage 85.44%. The hash-locked Python dependency audit checked 53 distributions with zero returned known findings. The isolated installed-wheel demonstration passed all seven scenarios and all six cleanup checks in 8.4819 seconds. This is a synthetic verification duration, not a performance benchmark. See the sealed verification files; exact-commit CI and shared publication are recorded separately in the batch checkpoint.
