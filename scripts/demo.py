"""Genuine three-process saga observations with retained unknown outcomes and cleanup."""

import asyncio
import hashlib
import json
import os
import platform
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from sagalab.models import Configuration, SagaError, saga_id, step_id
from sagalab.orchestrator import Orchestrator
from sagalab.participant import Participant
from sagalab.transport import Remote

REQUESTS = {
    "cancel-two": {"key": "cancel-two", "quantity": 2, "slots": 1},
    "reject-stock": {"key": "reject-stock", "quantity": 20, "slots": 1},
    "reject-slot": {"key": "reject-slot", "quantity": 2, "slots": 20},
    "lost-reply": {"key": "lost-reply", "quantity": 2, "slots": 1},
    "restart": {"key": "restart", "quantity": 1, "slots": 1},
    "manual": {"key": "manual", "quantity": 1, "slots": 1},
}


def guarded(path, root, directory=False):
    path = Path(path)
    if path.resolve() != path or path.is_symlink() or not path.is_relative_to(root):
        raise ValueError("redirected output")
    if path.exists():
        info = path.stat()
        if (directory and not stat.S_ISDIR(info.st_mode)) or (
            not directory and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1)
        ):
            raise ValueError("unsafe output type")
    return path


def save(path, root, value):
    raw = json.dumps(value, indent=2, allow_nan=False).encode() + b"\n"
    if len(raw) > 180000:
        raise ValueError("receipt bound exceeded")
    guarded(path, root)
    descriptor, name = tempfile.mkstemp(prefix=".receipt-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        guarded(path, root)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


class Lab:
    def __init__(self, work, receipt, checkpoint):
        self.work, self.receipt, self.checkpoint = work, receipt, checkpoint
        self.children, self.logs, self.clients = [], [], []
        self.current, self.sockets, self.ports = {}, {}, {}
        self.initialized = set()
        self.pause_read = None
        self.pipes = []
        try:
            for role in ("inventory", "fulfillment", "orchestrator"):
                listener = socket.socket()
                self.sockets[role] = listener
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind(("127.0.0.1", 0))
                listener.listen(32)
                self.ports[role] = listener.getsockname()[1]
        except BaseException:
            for listener in self.sockets.values():
                listener.close()
            raise
        self.configuration = Configuration(
            self.ports["inventory"], self.ports["fulfillment"], self.ports["orchestrator"]
        )

    async def start(self, role, *, pause=False):
        if role not in self.initialized:
            path = self.work / (role + ".db")
            store = (
                Orchestrator(path, initialize=True)
                if role == "orchestrator"
                else Participant(path, role, initialize=True)
            )
            store.close()
            self.initialized.add(role)
        if role not in self.sockets:
            listener = socket.socket()
            self.sockets[role] = listener
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.ports[role]))
            listener.listen(32)
        listener = self.sockets[role]
        args = [
            sys.executable,
            "-I",
            "-m",
            "sagalab",
            role,
            "--database",
            str(self.work / (role + ".db")),
            "--inventory-port",
            str(self.ports["inventory"]),
            "--fulfillment-port",
            str(self.ports["fulfillment"]),
            "--orchestrator-port",
            str(self.ports["orchestrator"]),
            "--fd",
            str(listener.fileno()),
        ]
        inherited = [listener.fileno()]
        write = None
        if role == "inventory":
            args += [
                "--delay-step",
                step_id(saga_id("lost-reply"), "inventory", "reserve"),
                "--fail-once-step",
                step_id(saga_id("cancel-two"), "inventory", "release"),
            ]
        if role == "fulfillment":
            args += ["--unavailable-step", step_id(saga_id("manual"), "fulfillment", "reserve")]
        if pause:
            read, write = os.pipe()
            self.pipes.extend((read, write))
            self.pause_read = read
            os.set_blocking(read, False)
            inherited.append(write)
            args += ["--pause-saga", saga_id("restart"), "--pause-fd", str(write)]
        name = f"{self.work.name}-{role}-{len(self.children)}"
        log = guarded(self.work / (name + ".log"), self.work).open("wb")
        self.logs.append(log)
        try:
            process = subprocess.Popen(
                args, cwd=self.work, stdout=log, stderr=log, pass_fds=tuple(inherited)
            )
            self.children.append(process)
            self.current[role] = process
        finally:
            listener.close()
            del self.sockets[role]
            if write is not None:
                os.close(write)
                self.pipes.remove(write)
        observation = {"role": role, "pid": process.pid, "port": self.ports[role]}
        self.receipt.setdefault("processes", []).append(observation)
        self.checkpoint()
        async with Remote(self.configuration, deadline=0.5) as remote:
            self.clients.append(remote)
            async with asyncio.timeout(12):
                while True:
                    if process.poll() is not None:
                        raise RuntimeError("owned child exited before readiness")
                    try:
                        health = await remote.request(role, "GET", "/health")
                        if (
                            health["role"] == role
                            and health["pid"] == process.pid
                            and health["status"] in ("ready", "running")
                        ):
                            observation["boot_id"] = health["boot_id"]
                            observation["ready"] = True
                            self.checkpoint()
                            return health
                    except SagaError:
                        pass
                    await asyncio.sleep(0.04)

    def stop(self, role, abrupt=False):
        process = self.current[role]
        if process.poll() is None:
            (process.kill if abrupt else process.terminate)()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        return {"role": role, "pid": process.pid, "exit_code": process.returncode, "abrupt": abrupt}

    async def boundary(self):
        raw = bytearray()
        async with asyncio.timeout(12):
            while b"\n" not in raw:
                try:
                    chunk = os.read(self.pause_read, 2001)
                    if not chunk:
                        raise RuntimeError("pause descriptor closed before boundary")
                    raw.extend(chunk)
                except BlockingIOError:
                    pass
                if len(raw) > 2000:
                    raise RuntimeError("pause descriptor oversized")
                await asyncio.sleep(0.03)
        os.close(self.pause_read)
        self.pipes.remove(self.pause_read)
        self.pause_read = None
        value = json.loads(raw)
        assert value == {"boundary": "inventory_receipt_persisted", "saga_id": saga_id("restart")}
        return value

    def close(self):
        errors = []
        for role in reversed(list(self.current)):
            try:
                self.stop(role)
            except Exception as error:
                errors.append(type(error).__name__)
        for listener in self.sockets.values():
            listener.close()
        for descriptor in list(self.pipes):
            try:
                os.close(descriptor)
                self.pipes.remove(descriptor)
            except OSError as error:
                errors.append(type(error).__name__)
        for log in self.logs:
            log.close()
        closed = True
        for port in self.ports.values():
            with socket.socket() as probe:
                probe.settimeout(0.2)
                closed &= probe.connect_ex(("127.0.0.1", port)) != 0
        return {
            "owned_processes_exited": all(p.poll() is not None for p in self.children),
            "owned_listeners_closed": closed,
            "owned_descriptors_closed": not self.pipes
            and all(log.closed for log in self.logs)
            and all(s.fileno() == -1 for s in self.sockets.values()),
            "owned_http_clients_closed": all(client.client is None for client in self.clients),
            "all_cleanup_attempts_succeeded": not errors,
        }


async def wait_state(remote, key, states, timeout=12):
    async with asyncio.timeout(timeout):
        while True:
            value = await remote.request("orchestrator", "GET", "/sagas/" + saga_id(key))
            if value["state"] in states:
                return value
            await asyncio.sleep(0.05)


async def exercise(lab, record, checkpoint):
    await lab.start("inventory")
    await lab.start("fulfillment")
    await lab.start("orchestrator", pause=True)
    async with Remote(lab.configuration) as remote:
        lab.clients.append(remote)

        async def submit(key):
            return await remote.request("orchestrator", "POST", "/sagas", REQUESTS[key])

        async def snapshot():
            return {
                role: await remote.request(role, "GET", "/snapshot")
                for role in ("inventory", "fulfillment")
            }

        record["initial_resources"] = await snapshot()
        await submit("cancel-two")
        done = await wait_state(remote, "cancel-two", {"completed"})
        assert all(done["steps"][i]["receipt"]["outcome"] == "reserved" for i in (0, 1))
        record["completed_before_cancel"] = done
        duplicate = await submit("cancel-two")
        assert duplicate == done
        try:
            await remote.request(
                "orchestrator", "POST", "/sagas", REQUESTS["cancel-two"] | {"quantity": 3}
            )
        except SagaError as error:
            assert error.code == "idempotency_conflict"
            record["conflicting_retry"] = {"code": error.code, "status": error.status}
        else:
            raise AssertionError("conflicting retry accepted")
        record["checks"]["successful_saga_and_exact_conflicting_retries"] = True
        checkpoint()
        await remote.request("orchestrator", "POST", "/sagas/" + saga_id("cancel-two") + "/cancel")
        cancelled = await wait_state(remote, "cancel-two", {"compensated"})
        assert [e["step"] for e in cancelled["history"] if e["event"] == "receipt"] == [0, 1, 2, 3]
        assert cancelled["steps"][3]["attempts"] == 2
        assert any(e["event"] == "unknown" and e["step"] == 3 for e in cancelled["history"])
        record["cancelled_with_reverse_compensation"] = cancelled
        assert all(s["available"] == s["capacity"] for s in (await snapshot()).values())
        record["checks"]["reverse_compensation_and_transient_failure_recovery"] = True
        checkpoint()
        await submit("reject-stock")
        rejected = await wait_state(remote, "reject-stock", {"rejected"})
        assert (
            rejected["steps"][0]["receipt"]["outcome"] == "rejected"
            and rejected["steps"][1]["attempts"] == 0
        )
        record["inventory_rejection"] = rejected
        await submit("reject-slot")
        compensated = await wait_state(remote, "reject-slot", {"compensated"})
        assert (
            compensated["steps"][1]["receipt"]["outcome"] == "rejected"
            and compensated["steps"][3]["receipt"]["outcome"] == "released"
        )
        record["fulfillment_rejection_compensated"] = compensated
        record["checks"]["definitive_rejection_and_known_effect_compensation"] = True
        checkpoint()
        await submit("lost-reply")
        lost = await wait_state(remote, "lost-reply", {"completed"})
        assert lost["steps"][0]["attempts"] == 2
        assert any(
            e["event"] == "unknown" and e["step"] == 0 and e["error"] == "unknown_transport_outcome"
            for e in lost["history"]
        )
        assert any(
            e["event"] == "receipt" and e["step"] == 0 and e["source"] == "reconciled"
            for e in lost["history"]
        )
        independent = await remote.request(
            "inventory",
            "GET",
            "/receipts/" + step_id(saga_id("lost-reply"), "inventory", "reserve"),
        )
        assert independent["receipt"] == lost["steps"][0]["receipt"]
        record["lost_committed_reply"] = {"saga": lost, "independent_http_receipt": independent}
        record["checks"]["actual_timeout_after_commit_reconciled_without_duplicate_effect"] = True
        checkpoint()
        await submit("restart")
        boundary = await lab.boundary()
        before = await remote.request("orchestrator", "GET", "/sagas/" + saga_id("restart"))
        assert (
            before["steps"][0]["receipt"]["outcome"] == "reserved"
            and before["steps"][1]["attempts"] == 0
        )
        stopped = lab.stop("orchestrator", abrupt=True)
        fresh = await lab.start("orchestrator")
        restarted = await wait_state(remote, "restart", {"completed"})
        assert restarted["steps"][0]["attempts"] == 1
        record["restart"] = {
            "controlled_boundary": boundary,
            "before": before,
            "stopped": stopped,
            "fresh_process": fresh,
            "after": restarted,
        }
        record["checks"]["durable_orchestrator_restart_resume"] = True
        checkpoint()
        await submit("manual")
        manual = await wait_state(remote, "manual", {"manual_review"})
        assert (
            manual["steps"][0]["receipt"]["outcome"] == "reserved"
            and manual["steps"][1]["receipt"] is None
        )
        assert manual["steps"][1]["unknown"] and manual["steps"][1]["attempts"] == 3
        assert all(manual["steps"][i]["attempts"] == 0 for i in (2, 3))
        record["manual_review"] = manual
        record["checks"]["unresolved_outcome_retained_as_manual_review"] = True
        checkpoint()
        final = await snapshot()
        expected = {
            "inventory": {saga_id("lost-reply"): 2, saga_id("restart"): 1, saga_id("manual"): 1},
            "fulfillment": {saga_id("lost-reply"): 1, saga_id("restart"): 1},
        }
        for role, value in final.items():
            active = {
                r["saga_id"]: r["quantity"] for r in value["reservations"] if r["active"] == 1
            }
            assert active == expected[role]
            assert value["available"] + sum(active.values()) == value["capacity"]
        record["final_resources"] = final
        record["independent_expected_active_reservations"] = expected
        record["checks"]["independent_http_resource_conservation"] = True
        checkpoint()


def interrupted(signum, _frame):
    raise InterruptedError(f"owned demo interrupted by signal {signum}")


def main():
    root = Path.cwd().resolve()
    scratch = guarded(root / ".scratch", root, True)
    scratch.mkdir(exist_ok=True)
    evidence = Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(root / "evidence")))
    guarded(evidence, root, True).mkdir(exist_ok=True)
    destination = guarded(evidence / "runtime.json", root)
    record = {
        "status": "PENDING",
        "runtime_kind": "independent inventory, fulfillment and durable orchestrator processes",
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "checks": {},
        "controlled_faults": [
            "inventory reply delayed two seconds after commit",
            "one inventory release 503 before mutation",
            "orchestrator paused after persisted inventory receipt then killed",
            "persistent fulfillment 503 for one exact synthetic step",
        ],
    }
    save(destination, root, record)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    started = time.monotonic()
    work = None
    failure = None
    try:
        with tempfile.TemporaryDirectory(prefix="saga-", dir=scratch) as temporary:
            work = Path(temporary)
            lab = Lab(work, record, lambda: save(destination, root, record))
            try:

                async def bounded():
                    async with asyncio.timeout(90):
                        await exercise(lab, record, lab.checkpoint)

                asyncio.run(bounded())
                record["status"] = "PASS"
            finally:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(sig, signal.SIG_IGN)
                record["cleanup"] = lab.close()
                record["retained_child_logs"] = []
                record["database_files"] = []
                for log in lab.logs:
                    source = Path(log.name)
                    with source.open("rb") as stream:
                        raw = stream.read(50000)
                    guarded(evidence / source.name, root).write_bytes(raw)
                    record["retained_child_logs"].append(
                        {
                            "name": source.name,
                            "bytes": len(raw),
                            "sha256": hashlib.sha256(raw).hexdigest(),
                            "truncated": source.stat().st_size > len(raw),
                        }
                    )
                for database in sorted(work.glob("*.db")):
                    guarded(database, work)
                    raw = database.read_bytes()
                    record["database_files"].append(
                        {
                            "name": database.name,
                            "bytes": len(raw),
                            "sha256": hashlib.sha256(raw).hexdigest(),
                        }
                    )
                save(destination, root, record)
    except BaseException as error:
        failure = error
        record["status"] = "FAIL"
        record["error"] = {
            "type": type(error).__name__,
            "message": getattr(error, "code", type(error).__name__),
        }
    finally:
        record.setdefault("cleanup", {})["owned_temporary_state_removed"] = (
            work is None or not work.exists()
        )
        if not all(record["cleanup"].values()):
            record["status"] = "FAIL"
        record["elapsed_seconds"] = round(time.monotonic() - started, 4)
        save(destination, root, record)
        print(destination.read_text(), end="")
    if failure is not None or record["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
