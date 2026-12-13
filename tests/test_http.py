"""HTTP and orchestration protocol tests; all fake transports are labeled."""

import asyncio
import json
import os
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from sagalab.api import Worker
from sagalab.api import participant_app as raw_participant_app
from sagalab.models import (
    Configuration,
    Operation,
    Receipt,
    SagaError,
    Submission,
    decode,
    operation,
    receipt,
    saga_id,
)
from sagalab.orchestrator import Orchestrator
from sagalab.participant import Participant
from sagalab.transport import Remote

CONFIG = Configuration(22088, 22089, 22090)


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    return tmp_path


def participant_app(path, role, **kwargs):
    Participant(path, role, initialize=True).close()
    return raw_participant_app(path, role, **kwargs)


def op(kind="reserve", quantity=2):
    return operation(saga_id("test"), "inventory", kind, quantity)


class Stream(httpx.AsyncByteStream):
    def __init__(self, chunks, delay=0):
        self.chunks, self.delay, self.closed = chunks, delay, False

    async def __aiter__(self):
        for chunk in self.chunks:
            await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self):
        self.closed = True


def response(value, status=200):
    return httpx.Response(status, stream=Stream([json.dumps(value).encode()]))


def test_participant_actual_sql_http_receipts(root):
    with TestClient(participant_app(root / "inventory.db", "inventory")) as client:
        health = client.get("/health").json()
        first = client.post("/operations", json=op().model_dump())
        assert first.status_code == 200
        assert first.json()["boot_id"] == health["boot_id"]
        assert client.post("/operations", json=op().model_dump()).json() == first.json()
        assert client.get("/receipts/" + op().step_id).json() == first.json()
        assert client.get("/snapshot").json()["available"] == 10
        assert client.post("/operations", json=op(quantity=3).model_dump()).status_code == 409
        assert client.post("/operations", json=op("release").model_dump()).status_code == 200
        assert client.get("/snapshot").json()["available"] == 12


@pytest.mark.parametrize(
    "raw,status",
    [
        (b"{}", 422),
        (b'{"x":1,"x":2}', 422),
        (b'{"x":1e999}', 422),
        (b"x" * 4097, 413),
        (b"[]", 422),
    ],
)
def test_request_validation(root, raw, status):
    with TestClient(participant_app(root / "inventory.db", "inventory")) as client:
        assert client.post("/operations", content=raw).status_code == status
        assert client.get("/snapshot").json()["receipt_count"] == 0


def test_explicit_fault_before_mutation_once_then_recovery(root):
    with TestClient(
        participant_app(root / "inventory.db", "inventory", fail_once_step=op().step_id)
    ) as client:
        assert client.post("/operations", json=op().model_dump()).status_code == 503
        assert client.get("/snapshot").json()["available"] == 12
        assert client.post("/operations", json=op().model_dump()).status_code == 200
        assert client.get("/snapshot").json()["available"] == 10


def test_reconcile_existing_receipt_does_not_post_again():
    boot = uuid.uuid4().hex
    calls = []
    result = receipt(op(), "reserved")

    def handler(request):
        calls.append((request.method, request.url.path))
        if request.url.path == "/health":
            return response({"role": "inventory", "boot_id": boot, "pid": 1, "status": "ready"})
        return response({"role": "inventory", "boot_id": boot, "receipt": result})

    async def run():
        async with Remote(CONFIG, httpx.MockTransport(handler)) as remote:
            assert await remote.execute(op()) == (result, "reconciled")
        assert remote.client is None

    asyncio.run(run())
    assert [method for method, _ in calls] == ["GET", "GET"]


def test_missing_receipt_retries_same_bound_operation():
    boot = uuid.uuid4().hex
    seen = []

    def handler(request):
        if request.url.path == "/health":
            return response({"role": "inventory", "boot_id": boot, "pid": 1, "status": "ready"})
        if request.method == "GET":
            return response({"role": "inventory", "boot_id": boot, "receipt": None})
        seen.append(json.loads(request.content))
        return response(
            {"role": "inventory", "boot_id": boot, "receipt": receipt(op(), "reserved")}
        )

    async def run():
        async with Remote(CONFIG, httpx.MockTransport(handler)) as remote:
            result, source = await remote.execute(op())
            assert source == "submitted" and result["outcome"] == "reserved"

    asyncio.run(run())
    assert seen == [op().model_dump()]


@pytest.mark.parametrize(
    "corruption", ["wrong_boot", "wrong_step", "wrong_hash", "generic_success", "wrong_role"]
)
def test_remote_rejects_unbound_receipt(corruption):
    boot = uuid.uuid4().hex
    result = receipt(op(), "reserved")
    body = {"role": "inventory", "boot_id": boot, "receipt": result}
    if corruption == "wrong_boot":
        body["boot_id"] = "0" * 32
    if corruption == "wrong_role":
        body["role"] = "fulfillment"
    if corruption == "wrong_step":
        body["receipt"] = receipt(
            operation(saga_id("other"), "inventory", "reserve", 2), "reserved"
        )
    if corruption == "wrong_hash":
        body["receipt"]["receipt_sha256"] = "0" * 64
    if corruption == "generic_success":
        body = {"success": True}

    def handler(request):
        if request.url.path == "/health":
            return response({"role": "inventory", "boot_id": boot, "pid": 1, "status": "ready"})
        return response(body)

    async def run():
        async with Remote(CONFIG, httpx.MockTransport(handler)) as remote:
            with pytest.raises(SagaError, match="invalid_peer"):
                await remote.execute(op())

    asyncio.run(run())


@pytest.mark.parametrize(
    "value,status",
    [
        ({"error": "private text"}, 503),
        ({"error": "injected_unavailable"}, 302),
        ({"error": "injected_unavailable", "extra": 1}, 503),
    ],
)
def test_unknown_remote_error_is_sanitized(value, status):
    async def run():
        async with Remote(CONFIG, httpx.MockTransport(lambda _: response(value, status))) as remote:
            with pytest.raises(SagaError) as captured:
                await remote.request("inventory", "GET", "/health")
            assert captured.value.code == "invalid_peer_response" and captured.value.status == 502

    asyncio.run(run())


def test_whole_deadline_and_raw_size_close_stream():
    async def run():
        stream = Stream([b"{" for _ in range(100)], 0.02)
        async with Remote(
            CONFIG, httpx.MockTransport(lambda _: httpx.Response(200, stream=stream)), 0.08
        ) as remote:
            with pytest.raises(SagaError, match="unknown_transport_outcome"):
                await remote.request("inventory", "GET", "/health")
        assert stream.closed and remote.client is None
        huge = Stream([b"x" * 64000, b"x"])
        async with Remote(
            CONFIG, httpx.MockTransport(lambda _: httpx.Response(200, stream=huge))
        ) as remote:
            with pytest.raises(SagaError, match="invalid_peer_response"):
                await remote.request("inventory", "GET", "/health")
        assert huge.closed

    asyncio.run(run())


def test_worker_unknown_then_exact_receipt(root):
    store = Orchestrator(root / "orch.db", initialize=True)
    state, _ = store.submit(Submission(key="test", quantity=2, slots=1))
    worker = Worker(store, CONFIG)

    class Peer:
        failed = False

        async def execute(self, request):
            if not self.failed:
                self.failed = True
                raise SagaError("unknown_transport_outcome", 503)
            return receipt(request, "reserved"), "reconciled"

    async def run():
        peer = Peer()
        assert await worker.once(peer)
        unknown = store.get(state["saga_id"])
        assert unknown["steps"][0]["unknown"]
        await worker.once(peer)
        await worker.once(peer)
        final = store.get(state["saga_id"])
        assert final["state"] == "completed"
        assert final["steps"][0]["attempts"] == 2
        assert final["history"][-1]["source"] == "reconciled"
        assert await worker.once(peer) is False

    try:
        asyncio.run(run())
    finally:
        store.close()


@pytest.mark.parametrize("field,value", [("quantity", True), ("slots", 0), ("key", "BAD KEY")])
def test_strict_submission(field, value):
    data = {"key": "a", "quantity": 1, "slots": 1}
    data[field] = value
    with pytest.raises(ValidationError):
        Submission(**data)


def test_receipt_hash_and_kind_semantics():
    result = receipt(op(), "reserved")
    assert Receipt(**result).outcome == "reserved"
    result["quantity"] = 4
    with pytest.raises(ValidationError):
        Receipt(**result)
    with pytest.raises(ValidationError):
        Operation(**(op().model_dump() | {"step_id": "0" * 64}))
    with pytest.raises(SagaError):
        decode(b'{"x":NaN}')
    with pytest.raises(SagaError):
        Configuration(1, 1, 2)


def test_owned_pause_descriptor_validation(root):
    store = Orchestrator(root / "orch.db", initialize=True)
    try:
        with (root / "regular").open("wb") as file:
            with pytest.raises(SagaError):
                Worker(store, CONFIG, pause_saga=saga_id("pause"), pause_fd=file.fileno())
    finally:
        store.close()


def test_orchestrator_http_lifecycle_and_shutdown_releases_database(root, monkeypatch):
    from sagalab.api import orchestrator_app

    async def idle(self):
        self.status = "running"
        await asyncio.sleep(100)

    monkeypatch.setattr(Worker, "run", idle)
    path = root / "orchestrator.db"
    Orchestrator(path, initialize=True).close()
    with TestClient(orchestrator_app(path, CONFIG)) as client:
        body = {"key": "http-case", "quantity": 2, "slots": 1}
        first = client.post("/sagas", json=body)
        assert first.status_code == 201 and first.json()["state"] == "pending"
        assert client.post("/sagas", json=body).status_code == 200
        assert client.post("/sagas", json=body | {"slots": 2}).status_code == 409
        identifier = first.json()["saga_id"]
        assert client.get("/sagas/" + identifier).json() == first.json()
        assert client.post("/sagas/" + identifier + "/cancel").status_code == 409
        assert client.get("/health").json()["status"] == "running"
        assert client.get("/sagas/invalid").status_code == 422
    reopened = Orchestrator(path)
    assert reopened.get(identifier)["state"] == "pending"
    reopened.close()


def test_pause_occurs_after_persisted_receipt_and_closes_descriptor(root, monkeypatch):
    store = Orchestrator(root / "pause.db", initialize=True)
    state, _ = store.submit(Submission(key="pause", quantity=1, slots=1))
    read, write = os.pipe()
    worker = Worker(store, CONFIG, pause_saga=state["saga_id"], pause_fd=write)
    waits = []

    async def no_wait(seconds):
        waits.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", no_wait)

    class Peer:
        async def execute(self, request):
            return receipt(request, "reserved"), "submitted"

    try:
        asyncio.run(worker.once(Peer()))
        value = json.loads(os.read(read, 2000))
        assert value == {"boundary": "inventory_receipt_persisted", "saga_id": state["saga_id"]}
        assert store.get(state["saga_id"])["steps"][0]["receipt"]["outcome"] == "reserved"
        assert worker.pause_fd is None and waits == [5]
        with pytest.raises(OSError):
            os.fstat(write)
    finally:
        os.close(read)
        store.close()
