"""Lifecycle fixtures test cleanup without launching a real saga stack."""

import importlib.util
import json
import os
import socket
import sys
from pathlib import Path

import pytest
import uvicorn

from sagalab.__main__ import main, validate_listener
from sagalab.models import SagaError


def module():
    path = Path(__file__).resolve().parents[1] / "scripts/demo.py"
    spec = importlib.util.spec_from_file_location("saga_demo", path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def test_partial_failure_retained_and_owned_sockets_closed(tmp_path, monkeypatch, capsys):
    demo = module()

    async def fail(lab, record, checkpoint):
        record["checks"]["fixture_marker"] = True
        checkpoint()
        raise RuntimeError("controlled fixture")

    monkeypatch.setattr(demo, "exercise", fail)
    monkeypatch.setattr(demo.signal, "signal", lambda *_: None)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PROJECT100_EVIDENCE_DIR", raising=False)
    with pytest.raises(SystemExit) as captured:
        demo.main()
    assert captured.value.code == 1
    actual = json.loads((tmp_path / "evidence/runtime.json").read_text())
    assert actual == json.loads(capsys.readouterr().out)
    assert actual["status"] == "FAIL" and actual["checks"]["fixture_marker"]
    assert all(actual["cleanup"].values()) and list((tmp_path / ".scratch").iterdir()) == []


@pytest.mark.parametrize("kind", ["symlink", "hardlink"])
def test_demo_output_redirection_rejected(tmp_path, kind):
    demo = module()
    target = tmp_path / "target"
    target.write_text("preserve")
    destination = tmp_path / "runtime.json"
    if kind == "symlink":
        destination.symlink_to(target)
    else:
        os.link(target, destination)
    with pytest.raises(ValueError):
        demo.save(destination, tmp_path, {"status": "PASS"})
    assert target.read_text() == "preserve"


def test_listener_descriptor_validation_preserves_owner():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        validate_listener(listener.fileno(), port)
        assert listener.fileno() >= 0
        with pytest.raises(SagaError):
            validate_listener(listener.fileno(), port + 1)
    read, write = os.pipe()
    try:
        with pytest.raises(SagaError):
            validate_listener(read, 23088)
    finally:
        os.close(read)
        os.close(write)


@pytest.mark.parametrize("role", ["inventory", "fulfillment", "orchestrator"])
def test_cli_uses_single_owned_loopback_server(monkeypatch, role):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "sagalab",
            role,
            "--database",
            "fixture.db",
            "--inventory-port",
            "23088",
            "--fulfillment-port",
            "23089",
            "--orchestrator-port",
            "23090",
        ],
    )
    captured = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: captured.update(kwargs))
    main()
    assert (
        captured["host"] == "127.0.0.1"
        and captured["workers"] == 1
        and captured["access_log"] is False
    )


def test_cli_rejects_wrong_fault_role(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "sagalab",
            "orchestrator",
            "--database",
            "fixture.db",
            "--inventory-port",
            "23088",
            "--fulfillment-port",
            "23089",
            "--orchestrator-port",
            "23090",
            "--delay-step",
            "a" * 64,
        ],
    )
    with pytest.raises(SystemExit) as captured:
        main()
    assert captured.value.code == 1 and "invalid_fault_role" in capsys.readouterr().err


def test_cli_initializes_once_without_starting_server(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    args = [
        "sagalab",
        "inventory",
        "--initialize",
        "--database",
        "inventory.db",
        "--inventory-port",
        "23088",
        "--fulfillment-port",
        "23089",
        "--orchestrator-port",
        "23090",
    ]
    monkeypatch.setattr(sys, "argv", args)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("initialization must not start HTTP")

    monkeypatch.setattr(uvicorn, "run", forbidden)
    main()
    assert json.loads(capsys.readouterr().out) == {"status": "initialized", "role": "inventory"}
    assert (tmp_path / "inventory.db").is_file() and (tmp_path / "inventory.db.lock").is_file()
    with pytest.raises(SystemExit) as result:
        main()
    assert (
        result.value.code == 1 and "initialization_requires_unused_path" in capsys.readouterr().err
    )
