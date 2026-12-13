"""Real SQLite tests with independent resource totals and durable crash boundaries."""

import concurrent.futures
import json
import os
import sqlite3

import pytest

from sagalab.models import Operation, SagaError, Submission, canonical, operation, receipt, saga_id
from sagalab.orchestrator import Orchestrator, validate
from sagalab.participant import Participant


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.fixture
def inventory(root):
    store = Participant(root / "inventory.db", "inventory", initialize=True)
    yield store
    store.close()


def op(key="a", role="inventory", kind="reserve", quantity=2):
    return operation(saga_id(key), role, kind, quantity)


def test_reserve_replay_conflict_release_conservation_and_reopen(inventory, root):
    first, created = inventory.apply(op())
    assert created and first["outcome"] == "reserved"
    assert inventory.apply(op()) == (first, False)
    with pytest.raises(SagaError, match="idempotency_conflict"):
        inventory.apply(op(quantity=3))
    released, created = inventory.apply(op(kind="release"))
    assert created and released["outcome"] == "released"
    assert inventory.apply(op(kind="release")) == (released, False)
    assert inventory.snapshot()["available"] == 12
    inventory.close()
    reopened = Participant(root / "inventory.db", "inventory")
    assert reopened.get_receipt(op().step_id) == first
    assert reopened.snapshot()["receipt_count"] == 2
    reopened.close()


def test_rejected_decision_does_not_change_after_stock_freed(inventory):
    inventory.apply(op("full", quantity=12))
    rejected, _ = inventory.apply(op("reject", quantity=1))
    assert rejected["outcome"] == "rejected"
    inventory.apply(op("full", kind="release", quantity=12))
    assert inventory.apply(op("reject", quantity=1)) == (rejected, False)
    assert inventory.snapshot()["available"] == 12


def test_unknown_release_does_not_invent_resource(inventory):
    with pytest.raises(SagaError, match="unknown_reservation"):
        inventory.apply(op(kind="release"))
    assert inventory.snapshot() == {
        "participant": "inventory",
        "capacity": 12,
        "available": 12,
        "reservations": [],
        "receipt_count": 0,
    }


def test_transaction_failure_rolls_back_effect_and_receipt(inventory, monkeypatch):
    original = inventory.validate

    def fail(_):
        raise RuntimeError("injected transaction failure")

    monkeypatch.setattr(inventory, "validate", fail)
    with pytest.raises(RuntimeError):
        inventory.apply(op())
    monkeypatch.setattr(inventory, "validate", original)
    assert inventory.get_receipt(op().step_id) is None
    assert inventory.snapshot()["available"] == 12


def test_concurrent_reserves_never_overdraw(inventory):
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda i: inventory.apply(op(f"c{i}", quantity=2))[0], range(12)))
    assert sum(r["outcome"] == "reserved" for r in results) == 6
    snap = inventory.snapshot()
    assert snap["available"] + sum(r["quantity"] for r in snap["reservations"] if r["active"]) == 12


def test_role_lock_and_corrupt_resource_fail_closed(root, inventory):
    with pytest.raises(SagaError, match="database_unavailable"):
        Participant(root / "inventory.db", "inventory")
    inventory.close()
    with pytest.raises(SagaError, match="role_mismatch"):
        Participant(root / "inventory.db", "fulfillment")
    with sqlite3.connect(root / "inventory.db") as db:
        db.execute("UPDATE metadata SET available=99")
    with pytest.raises(SagaError, match="corrupt_database"):
        Participant(root / "inventory.db", "inventory")


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "sidecar"])
def test_unsafe_storage_rejected(root, kind):
    target = root / "original"
    target.write_text("preserve")
    path = root / "unsafe.db"
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, path)
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        (root / "unsafe.db-journal").symlink_to(target)
    with pytest.raises(SagaError, match="unsafe_path"):
        Participant(path, "inventory")
    assert target.read_text() == "preserve"


@pytest.fixture
def orchestrator(root):
    store = Orchestrator(root / "orchestrator.db", initialize=True)
    yield store
    store.close()


def submit(store, key="normal", quantity=2, slots=1):
    return store.submit(Submission(key=key, quantity=quantity, slots=slots))[0]


def complete_action(store, outcome="reserved", source="submitted"):
    state = store.claim()
    request = Operation.model_validate(state["steps"][state["inflight"]]["request"])
    return store.finish(
        state["saga_id"], state["version"], result=receipt(request, outcome), source=source
    )


def test_success_duplicate_conflict_and_reverse_cancellation(orchestrator):
    first = submit(orchestrator)
    assert submit(orchestrator) == first
    with pytest.raises(SagaError, match="idempotency_conflict"):
        submit(orchestrator, quantity=3)
    complete_action(orchestrator)
    done = complete_action(orchestrator)
    assert done["state"] == "completed"
    cancelled = orchestrator.cancel(done["saga_id"])
    assert cancelled["next_action"] == 2
    released = complete_action(orchestrator, "released")
    assert released["next_action"] == 3
    final = complete_action(orchestrator, "released")
    assert final["state"] == "compensated"
    assert [event["step"] for event in final["history"] if event["event"] == "receipt"] == [
        0,
        1,
        2,
        3,
    ]
    assert orchestrator.cancel(final["saga_id"]) == final


def test_forward_rejection_compensates_known_inventory(orchestrator):
    submit(orchestrator)
    complete_action(orchestrator)
    state = complete_action(orchestrator, "rejected")
    assert state["state"] == "compensating" and state["next_action"] == 3
    assert complete_action(orchestrator, "released")["state"] == "compensated"


def test_initial_rejection_has_no_compensation(orchestrator):
    submit(orchestrator)
    state = complete_action(orchestrator, "rejected")
    assert state["state"] == "rejected" and orchestrator.claim() is None


def test_unknown_outcome_retries_same_id_then_manual_review(orchestrator):
    first = submit(orchestrator)
    keys = []
    for attempt in range(1, 4):
        claimed = orchestrator.claim()
        step = claimed["steps"][claimed["inflight"]]
        keys.append(step["request"]["step_id"])
        assert step["attempts"] == attempt
        state = orchestrator.finish(
            claimed["saga_id"], claimed["version"], error="unknown_transport_outcome"
        )
    assert len(set(keys)) == 1 and state["state"] == "manual_review"
    assert state["steps"][0]["receipt"] is None and state["steps"][0]["unknown"]
    assert orchestrator.claim() is None
    with pytest.raises(SagaError, match="cancellation_requires_completed"):
        orchestrator.cancel(first["saga_id"])


def test_restart_preserves_attempt_and_reconciles_same_step(root, orchestrator):
    first = submit(orchestrator)
    claimed = orchestrator.claim()
    identifier = claimed["steps"][0]["request"]["step_id"]
    orchestrator.close()
    reopened = Orchestrator(root / "orchestrator.db")
    recovered = reopened.get(first["saga_id"])
    assert recovered["steps"][0]["attempts"] == 1 and recovered["steps"][0]["unknown"]
    retry = reopened.claim()
    assert (
        retry["steps"][0]["attempts"] == 2 and retry["steps"][0]["request"]["step_id"] == identifier
    )
    result = receipt(Operation.model_validate(retry["steps"][0]["request"]), "reserved")
    state = reopened.finish(first["saga_id"], retry["version"], result=result, source="reconciled")
    assert state["next_action"] == 1 and state["history"][-1]["source"] == "reconciled"
    reopened.close()


def test_restart_cannot_reset_exhausted_inflight_budget(root, orchestrator):
    first = submit(orchestrator)
    for _ in range(2):
        claimed = orchestrator.claim()
        orchestrator.finish(first["saga_id"], claimed["version"], error="timeout")
    orchestrator.claim()
    orchestrator.close()
    reopened = Orchestrator(root / "orchestrator.db")
    assert reopened.get(first["saga_id"])["state"] == "manual_review" and reopened.claim() is None
    reopened.close()


def test_stale_completion_cannot_overwrite_current_state(orchestrator):
    submit(orchestrator)
    claimed = orchestrator.claim()
    result = receipt(Operation.model_validate(claimed["steps"][0]["request"]), "reserved")
    state = orchestrator.finish(claimed["saga_id"], claimed["version"], result=result)
    with pytest.raises(SagaError, match="stale_transition"):
        orchestrator.finish(claimed["saga_id"], claimed["version"], result=result)
    assert orchestrator.get(state["saga_id"]) == state


def test_compensation_unknown_then_recovery(orchestrator):
    submit(orchestrator)
    complete_action(orchestrator)
    done = complete_action(orchestrator)
    orchestrator.cancel(done["saga_id"])
    complete_action(orchestrator, "released")
    claimed = orchestrator.claim()
    state = orchestrator.finish(
        claimed["saga_id"], claimed["version"], error="injected_unavailable"
    )
    assert state["state"] == "compensating" and state["steps"][3]["unknown"]
    final = complete_action(orchestrator, "released")
    assert final["state"] == "compensated" and final["steps"][3]["attempts"] == 2


def test_durable_capacity_and_corrupt_saga_reopen(root, orchestrator):
    for index in range(32):
        submit(orchestrator, key=f"item-{index}")
    with pytest.raises(SagaError, match="saga_capacity"):
        submit(orchestrator, key="overflow")
    target = orchestrator.get(saga_id("item-0"))
    orchestrator.close()
    target["steps"][1]["attempts"] = 1
    with sqlite3.connect(root / "orchestrator.db") as db:
        db.execute(
            "UPDATE sagas SET body=? WHERE saga_id=?", (canonical(target), target["saga_id"])
        )
    with pytest.raises(SagaError, match="corrupt_saga"):
        Orchestrator(root / "orchestrator.db")


def test_receipt_hash_and_forward_binding_are_validated(orchestrator):
    submit(orchestrator)
    claimed = orchestrator.claim()
    wrong = receipt(op("another"), "reserved")
    with pytest.raises(SagaError, match="receipt_mismatch"):
        orchestrator.finish(claimed["saga_id"], claimed["version"], result=wrong)
    assert orchestrator.get(claimed["saga_id"])["inflight"] == 0
    changed = json.loads(canonical(claimed))
    changed["version"] += 1
    with pytest.raises(SagaError, match="corrupt_saga"):
        validate(changed)


@pytest.mark.parametrize("role", ["inventory", "orchestrator"])
@pytest.mark.parametrize("damage", ["delete", "truncate", "replace"])
def test_lost_database_never_silently_reinitializes(root, role, damage):
    path = root / (role + ".db")

    def open_store(initialize=False):
        return (
            Orchestrator(path, initialize=initialize)
            if role == "orchestrator"
            else Participant(path, role, initialize=initialize)
        )

    store = open_store(True)
    if role == "orchestrator":
        submit(store)
    else:
        store.apply(op())
    original = path.read_bytes()
    if damage == "delete":
        path.unlink()
    elif damage == "truncate":
        path.write_bytes(b"")
    else:
        replacement = root / "replacement.db"
        replacement.write_bytes(original)
        os.replace(replacement, path)
    with pytest.raises(SagaError, match="missing_or_empty_database|database_identity_changed"):
        if role == "orchestrator":
            submit(store, key="after-loss")
        else:
            store.apply(op("after-loss"))
    store.close()
    with pytest.raises(SagaError, match="missing_or_empty_database|database_identity_changed"):
        open_store()
    # Even explicit initialization refuses a previously used owner-marker path.
    with pytest.raises(SagaError, match="initialization_requires_unused_path"):
        open_store(True)
    if damage == "delete":
        assert not path.exists()
    elif damage == "truncate":
        assert path.read_bytes() == b""
    else:
        assert path.read_bytes() == original


def test_new_database_requires_explicit_initialization(root):
    path = root / "new.db"
    with pytest.raises(SagaError, match="missing_or_empty_database"):
        Participant(path, "inventory")
    assert not path.exists() and not (root / "new.db.lock").exists()
    store = Participant(path, "inventory", initialize=True)
    store.close()
    assert path.stat().st_size > 0
    with pytest.raises(SagaError, match="initialization_requires_unused_path"):
        Participant(path, "inventory", initialize=True)


def test_empty_existing_database_is_not_first_initialization(root):
    path = root / "empty.db"
    path.touch()
    with pytest.raises(SagaError, match="missing_or_empty_database"):
        Orchestrator(path)
    with pytest.raises(SagaError, match="initialization_requires_unused_path"):
        Orchestrator(path, initialize=True)
    assert path.stat().st_size == 0


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_initialization_refuses_any_existing_sidecar_without_touching_it(root, suffix):
    path = root / "fresh.db"
    sidecar = root / ("fresh.db" + suffix)
    sidecar.write_bytes(b"prior owned state must remain untouched")
    with pytest.raises(SagaError, match="initialization_requires_unused_path"):
        Participant(path, "inventory", initialize=True)
    assert sidecar.read_bytes() == b"prior owned state must remain untouched"
    assert not path.exists() and not (root / "fresh.db.lock").exists()
