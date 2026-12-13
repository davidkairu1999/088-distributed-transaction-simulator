"""Fixed loopback peers, whole-operation deadlines and receipt reconciliation."""

import asyncio
import re

import httpx
from pydantic import ValidationError

from .models import MAX_RESPONSE, Receipt, SagaError, decode


class Remote:
    def __init__(self, configuration, transport=None, deadline=0.7):
        self.configuration, self.transport, self.deadline = configuration, transport, deadline
        self.client = None
        if type(deadline) not in (float, int) or not 0 < deadline <= 2:
            raise ValueError("invalid deadline")

    async def __aenter__(self):
        self.client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            timeout=self.deadline,
            headers={"Accept-Encoding": "identity"},
            transport=self.transport,
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=0),
        )
        return self

    async def __aexit__(self, *_):
        await self.client.aclose()
        self.client = None

    async def request(self, role, method, path, body=None):
        if self.client is None:
            raise SagaError("client_closed", 503)
        if not (
            path in ("/health", "/snapshot", "/operations", "/sagas")
            or re.fullmatch(r"/(?:receipts|sagas)/[0-9a-f]{64}(?:/cancel)?", path)
        ):
            raise SagaError("endpoint_not_allowed", 422)
        try:
            async with asyncio.timeout(self.deadline):
                async with self.client.stream(
                    method, self.configuration.url(role) + path, json=body
                ) as response:
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise SagaError("invalid_peer_response", 502)
                    raw = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(raw) + len(chunk) > MAX_RESPONSE:
                            raise SagaError("invalid_peer_response", 502)
                        raw.extend(chunk)
                    try:
                        value = decode(bytes(raw), MAX_RESPONSE)
                    except SagaError as error:
                        raise SagaError("invalid_peer_response", 502) from error
                    if response.status_code not in (200, 201):
                        known = {
                            "injected_unavailable": 503,
                            "idempotency_conflict": 409,
                            "unknown_reservation": 409,
                            "saga_not_found": 404,
                            "participant_capacity": 429,
                            "saga_capacity": 429,
                            "cancellation_requires_completed": 409,
                            "database_unavailable": 503,
                        }
                        code = value.get("error")
                        if (
                            set(value) != {"error"}
                            or not isinstance(code, str)
                            or known.get(code) != response.status_code
                        ):
                            raise SagaError("invalid_peer_response", 502)
                        raise SagaError(code, response.status_code)
                    return value
        except (httpx.HTTPError, TimeoutError) as error:
            raise SagaError("unknown_transport_outcome", 503) from error

    async def execute(self, operation):
        role = operation.participant
        health = await self.request(role, "GET", "/health")
        if (
            set(health) != {"role", "boot_id", "pid", "status"}
            or health["role"] != role
            or health["status"] != "ready"
            or not isinstance(health["boot_id"], str)
            or not re.fullmatch("[0-9a-f]{32}", health["boot_id"])
            or type(health["pid"]) is not int
            or health["pid"] <= 0
        ):
            raise SagaError("invalid_peer_identity", 502)
        value = await self.request(role, "GET", "/receipts/" + operation.step_id)
        result = self.bound_receipt(value, health, operation, allow_none=True)
        if result is not None:
            return result, "reconciled"
        # Absence is not proof of failure. Retry the identical durable operation ID.
        value = await self.request(role, "POST", "/operations", operation.model_dump())
        return self.bound_receipt(value, health, operation, allow_none=False), "submitted"

    @staticmethod
    def bound_receipt(value, health, operation, allow_none):
        if (
            set(value) != {"role", "boot_id", "receipt"}
            or value["role"] != health["role"]
            or value["boot_id"] != health["boot_id"]
        ):
            raise SagaError("invalid_peer_identity", 502)
        if value["receipt"] is None and allow_none:
            return None
        try:
            result = Receipt.model_validate(value["receipt"])
        except (ValidationError, TypeError) as error:
            raise SagaError("invalid_peer_receipt", 502) from error
        if any(getattr(result, key) != v for key, v in operation.model_dump().items()):
            raise SagaError("invalid_peer_receipt", 502)
        return result.model_dump()
