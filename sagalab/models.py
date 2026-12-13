"""Fixed saga identifiers and hash-bound participant receipts."""

import hashlib
import json
from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

ROLES = ("inventory", "fulfillment")
CAPACITY = {"inventory": 12, "fulfillment": 4}
MAX_SAGAS = 32
MAX_ATTEMPTS = 3
MAX_BODY = 4096
MAX_RESPONSE = 64000
Identifier = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Quantity = Annotated[int, Field(strict=True, ge=1, le=20)]


class SagaError(Exception):
    def __init__(self, code, status=409):
        self.code, self.status = code, status
        super().__init__(code)


class Strict(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class Submission(Strict):
    key: Annotated[str, Field(pattern=r"^[a-z][a-z0-9-]{0,39}$")]
    quantity: Quantity
    slots: Quantity


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def saga_id(key):
    return hashlib.sha256(("saga:" + key).encode()).hexdigest()


def step_id(saga, role, kind):
    return hashlib.sha256(f"{saga}:{role}:{kind}".encode()).hexdigest()


class Operation(Strict):
    saga_id: Identifier
    step_id: Identifier
    participant: Literal["inventory", "fulfillment"]
    kind: Literal["reserve", "release"]
    quantity: Quantity

    @model_validator(mode="after")
    def identity(self):
        if self.step_id != step_id(self.saga_id, self.participant, self.kind):
            raise ValueError("step identity mismatch")
        return self


class Receipt(Operation):
    outcome: Literal["reserved", "released", "rejected"]
    reason: Literal["insufficient_resource"] | None
    receipt_sha256: Identifier

    @model_validator(mode="after")
    def coherence(self):
        data = self.model_dump(exclude={"receipt_sha256"})
        if self.receipt_sha256 != digest(data):
            raise ValueError("receipt hash mismatch")
        if self.kind == "release" and self.outcome != "released":
            raise ValueError("release outcome mismatch")
        if self.kind == "reserve" and self.outcome == "released":
            raise ValueError("reserve outcome mismatch")
        if (self.outcome == "rejected") != (self.reason == "insufficient_resource"):
            raise ValueError("receipt reason mismatch")
        return self


def receipt(operation, outcome):
    data = operation.model_dump() | {
        "outcome": outcome,
        "reason": "insufficient_resource" if outcome == "rejected" else None,
    }
    return Receipt(**data, receipt_sha256=digest(data)).model_dump()


def operation(identifier, role, kind, quantity):
    return Operation(
        saga_id=identifier,
        step_id=step_id(identifier, role, kind),
        participant=role,
        kind=kind,
        quantity=quantity,
    )


def decode(raw, limit=MAX_BODY):
    def pairs(values):
        result = {}
        for key, value in values:
            if key in result:
                raise ValueError("duplicate key")
            result[key] = value
        return result

    def reject(_):
        raise ValueError("nonfinite")

    if not isinstance(raw, bytes) or not 0 < len(raw) <= limit:
        raise SagaError("body_size", 413)
    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=reject)
        canonical(value)
        if not isinstance(value, dict):
            raise ValueError("object required")
        return value
    except (ValueError, UnicodeError, RecursionError) as error:
        raise SagaError("invalid_json", 422) from error


@dataclass(frozen=True)
class Configuration:
    inventory_port: int
    fulfillment_port: int
    orchestrator_port: int

    def __post_init__(self):
        ports = (self.inventory_port, self.fulfillment_port, self.orchestrator_port)
        if any(type(p) is not int or not 1 <= p <= 65535 for p in ports) or len(set(ports)) != 3:
            raise SagaError("invalid_owned_ports", 422)

    def url(self, role):
        if role not in (*ROLES, "orchestrator"):
            raise SagaError("unknown_role", 422)
        return f"http://127.0.0.1:{getattr(self, role + '_port')}"
