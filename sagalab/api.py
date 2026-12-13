"""Independent HTTP services with explicit, startup-only test fault controls."""

import asyncio
import json
import os
import re
import stat
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from .models import MAX_BODY, Operation, SagaError, Submission, decode
from .orchestrator import Orchestrator
from .participant import Participant
from .transport import Remote


async def parsed(request, model):
    raw = bytearray()
    if request.headers.get("content-encoding", "identity") != "identity":
        raise SagaError("encoded_request", 415)
    try:
        async with asyncio.timeout(2):
            async for chunk in request.stream():
                if len(raw) + len(chunk) > MAX_BODY:
                    raise SagaError("body_size", 413)
                raw.extend(chunk)
        return model.model_validate(decode(bytes(raw)))
    except TimeoutError as error:
        raise SagaError("upload_timeout", 408) from error
    except ValidationError as error:
        raise SagaError("invalid_request", 422) from error


def identifier(value):
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise SagaError("invalid_identifier", 422)
    return value


def app_base(lifespan):
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(SagaError)
    async def failed(_request, error):
        return JSONResponse({"error": error.code}, status_code=error.status)

    return app


def participant_app(path, role, *, delay_step=None, fail_once_step=None, unavailable_step=None):
    for value in (delay_step, fail_once_step, unavailable_step):
        if value is not None:
            identifier(value)
    boot = uuid.uuid4().hex
    used = set()

    @asynccontextmanager
    async def lifespan(app):
        app.state.store = Participant(path, role)
        try:
            yield
        finally:
            app.state.store.close()

    app = app_base(lifespan)

    @app.get("/health")
    async def health():
        return {"role": role, "boot_id": boot, "pid": os.getpid(), "status": "ready"}

    @app.get("/snapshot")
    async def snapshot():
        return app.state.store.snapshot()

    @app.get("/receipts/{step}")
    async def status(step: str):
        return {
            "role": role,
            "boot_id": boot,
            "receipt": app.state.store.get_receipt(identifier(step)),
        }

    @app.post("/operations")
    async def apply(request: Request):
        operation = await parsed(request, Operation)
        if operation.step_id == unavailable_step:
            raise SagaError("injected_unavailable", 503)
        if operation.step_id == fail_once_step and "fail_once" not in used:
            used.add("fail_once")
            raise SagaError("injected_unavailable", 503)
        result, _created = app.state.store.apply(operation)
        if operation.step_id == delay_step and "delay" not in used:
            used.add("delay")
            await asyncio.sleep(2)
        return {"role": role, "boot_id": boot, "receipt": result}

    return app


class Worker:
    def __init__(self, store, configuration, *, pause_saga=None, pause_fd=None):
        self.store, self.configuration = store, configuration
        self.pause_saga, self.pause_fd = pause_saga, pause_fd
        self.paused = False
        self.status = "starting"
        if pause_fd is not None:
            if pause_saga is None or pause_fd < 3 or not stat.S_ISFIFO(os.fstat(pause_fd).st_mode):
                raise SagaError("invalid_pause_descriptor", 422)
            os.set_blocking(pause_fd, False)
        if pause_saga is not None:
            identifier(pause_saga)

    async def once(self, remote):
        state = self.store.claim()
        if state is None:
            return False
        index = state["inflight"]
        operation = Operation.model_validate(state["steps"][index]["request"])
        try:
            result, source = await remote.execute(operation)
        except SagaError as error:
            self.store.finish(state["saga_id"], state["version"], error=error.code)
        else:
            state = self.store.finish(
                state["saga_id"], state["version"], result=result, source=source
            )
            # The durable history records how an already-committed receipt was obtained.
            self.last_observation = {"saga_id": state["saga_id"], "step": index, "source": source}
            if state["saga_id"] == self.pause_saga and index == 0 and not self.paused:
                self.paused = True
                if self.pause_fd is not None:
                    raw = (
                        json.dumps(
                            {"boundary": "inventory_receipt_persisted", "saga_id": state["saga_id"]}
                        ).encode()
                        + b"\n"
                    )
                    try:
                        if os.write(self.pause_fd, raw) != len(raw):
                            raise SagaError("pause_report_failed", 503)
                    finally:
                        os.close(self.pause_fd)
                        self.pause_fd = None
                await asyncio.sleep(5)
        return True

    async def run(self):
        try:
            async with Remote(self.configuration) as remote:
                self.status = "running"
                while True:
                    await self.once(remote)
                    await asyncio.sleep(0.15)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.status = "worker_error"
        finally:
            if self.pause_fd is not None:
                os.close(self.pause_fd)
                self.pause_fd = None


def orchestrator_app(path, configuration, *, pause_saga=None, pause_fd=None):
    boot = uuid.uuid4().hex

    @asynccontextmanager
    async def lifespan(app):
        store = Orchestrator(path)
        try:
            worker = Worker(store, configuration, pause_saga=pause_saga, pause_fd=pause_fd)
            app.state.store, app.state.worker = store, worker
            task = asyncio.create_task(worker.run())
            try:
                yield
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        finally:
            store.close()

    app = app_base(lifespan)

    @app.get("/health")
    async def health():
        return {
            "role": "orchestrator",
            "boot_id": boot,
            "pid": os.getpid(),
            "status": app.state.worker.status,
        }

    @app.post("/sagas")
    async def submit(request: Request):
        state, created = app.state.store.submit(await parsed(request, Submission))
        return JSONResponse(state, status_code=201 if created else 200)

    @app.get("/sagas/{saga}")
    async def status(saga: str):
        return app.state.store.get(identifier(saga))

    @app.post("/sagas/{saga}/cancel")
    async def cancel(saga: str):
        return app.state.store.cancel(identifier(saga))

    return app
