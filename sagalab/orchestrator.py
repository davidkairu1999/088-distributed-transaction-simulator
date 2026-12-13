"""Durable intent before network I/O; ambiguous outcomes never mean failure."""

import json

from .database import Database
from .models import (
    MAX_ATTEMPTS,
    MAX_SAGAS,
    Receipt,
    SagaError,
    Submission,
    canonical,
    operation,
    saga_id,
)

TERMINAL = {"completed", "rejected", "compensated", "manual_review"}
FIELDS = {
    "saga_id",
    "request",
    "state",
    "version",
    "cancel_requested",
    "inflight",
    "next_action",
    "steps",
    "history",
    "review_reason",
}


def fresh(request):
    identifier = saga_id(request.key)
    steps = [
        operation(identifier, "inventory", "reserve", request.quantity),
        operation(identifier, "fulfillment", "reserve", request.slots),
        operation(identifier, "fulfillment", "release", request.slots),
        operation(identifier, "inventory", "release", request.quantity),
    ]
    return {
        "saga_id": identifier,
        "request": request.model_dump(),
        "state": "pending",
        "version": 0,
        "cancel_requested": False,
        "inflight": None,
        "next_action": 0,
        "review_reason": None,
        "steps": [
            {"request": s.model_dump(), "attempts": 0, "receipt": None, "unknown": False}
            for s in steps
        ],
        "history": [{"event": "submitted"}],
    }


def advance(state):
    if state["review_reason"] is not None:
        state["state"], state["next_action"] = "manual_review", None
        return
    receipts = [step["receipt"] for step in state["steps"]]
    rejected = any(r and r["outcome"] == "rejected" for r in receipts[:2])
    compensating = state["cancel_requested"] or rejected
    if compensating:
        for forward, reverse in ((1, 2), (0, 3)):
            if (
                receipts[forward]
                and receipts[forward]["outcome"] == "reserved"
                and not receipts[reverse]
            ):
                state["state"], state["next_action"] = "compensating", reverse
                return
        state["state"] = (
            "compensated"
            if any(r and r["outcome"] == "reserved" for r in receipts[:2])
            else "rejected"
        )
        state["next_action"] = None
        return
    for index in (0, 1):
        if receipts[index] is None:
            state["state"], state["next_action"] = "running", index
            return
    state["state"], state["next_action"] = "completed", None


def validate(state):
    try:
        if set(state) != FIELDS:
            raise ValueError("state keys")
        request = Submission.model_validate(state["request"])
        expected = fresh(request)
        if (
            state["saga_id"] != expected["saga_id"]
            or type(state["version"]) is not int
            or not 0 <= state["version"] <= 64
        ):
            raise ValueError("identity/version")
        if type(state["cancel_requested"]) is not bool or len(state["steps"]) != 4:
            raise ValueError("state types")
        if not isinstance(state["history"], list) or not 1 <= len(state["history"]) <= 64:
            raise ValueError("history bound")
        for index, step in enumerate(state["steps"]):
            if (
                set(step) != {"request", "attempts", "receipt", "unknown"}
                or step["request"] != expected["steps"][index]["request"]
            ):
                raise ValueError("step identity")
            if (
                type(step["attempts"]) is not int
                or not 0 <= step["attempts"] <= MAX_ATTEMPTS
                or type(step["unknown"]) is not bool
            ):
                raise ValueError("attempt bound")
            if step["receipt"] is not None:
                result = Receipt.model_validate(step["receipt"])
                if (
                    any(getattr(result, k) != v for k, v in step["request"].items())
                    or not step["attempts"]
                    or step["unknown"]
                ):
                    raise ValueError("receipt identity")
        if state["version"] != len(state["history"]) - 1:
            raise ValueError("version/history mismatch")
        if state["history"][0] != {"event": "submitted"}:
            raise ValueError("initial event")
        if state["review_reason"] not in (
            None,
            "attempt_budget_exhausted",
            "interrupted_attempt_budget_exhausted",
        ):
            raise ValueError("review reason")
        forward = [s["receipt"] for s in state["steps"][:2]]
        if state["steps"][1]["attempts"] and (
            not forward[0] or forward[0]["outcome"] != "reserved"
        ):
            raise ValueError("fulfillment without known inventory")
        if state["cancel_requested"] and not all(r and r["outcome"] == "reserved" for r in forward):
            raise ValueError("cancel without completed forward work")
        if any(s["attempts"] for s in state["steps"][2:]) and not (
            state["cancel_requested"] or any(r and r["outcome"] == "rejected" for r in forward)
        ):
            raise ValueError("compensation without rejection or cancellation")
        if state["inflight"] is not None:
            if type(state["inflight"]) is not int or state["inflight"] not in range(4):
                raise ValueError("inflight")
            step = state["steps"][state["inflight"]]
            if (
                step["attempts"] == 0
                or step["receipt"] is not None
                or state["next_action"] != state["inflight"]
            ):
                raise ValueError("inflight binding")
        if state["review_reason"] is not None and not any(
            s["unknown"] and s["attempts"] == MAX_ATTEMPTS for s in state["steps"]
        ):
            raise ValueError("review without exhausted unknown")
        computed = json.loads(canonical(state))
        advance(computed)
        if state["state"] == "pending" and state == expected:
            return
        if (computed["state"], computed["next_action"]) != (state["state"], state["next_action"]):
            raise ValueError("state transition mismatch")
        # Releasing a participant requires its successful reserve, in reverse order.
        for forward, reverse in ((1, 2), (0, 3)):
            if state["steps"][reverse]["attempts"] and (
                not state["steps"][forward]["receipt"]
                or state["steps"][forward]["receipt"]["outcome"] != "reserved"
            ):
                raise ValueError("release without known effect")
        if (
            state["steps"][3]["attempts"]
            and state["steps"][1]["receipt"]
            and state["steps"][1]["receipt"]["outcome"] == "reserved"
            and not state["steps"][2]["receipt"]
        ):
            raise ValueError("reverse order violated")
    except (ValueError, TypeError, KeyError, IndexError) as error:
        raise SagaError("corrupt_saga", 503) from error


class Orchestrator(Database):
    def __init__(self, path, *, initialize=False):
        super().__init__(path, "orchestrator", initialize=initialize)
        try:
            with self.transaction(True) as connection:
                if (
                    connection.execute("SELECT count(*) FROM operations").fetchone()[0]
                    or connection.execute("SELECT count(*) FROM reservations").fetchone()[0]
                ):
                    raise SagaError("corrupt_database", 503)
                rows = list(connection.execute("SELECT * FROM sagas"))
                if (
                    len(rows) > MAX_SAGAS
                    or connection.execute("SELECT available FROM metadata").fetchone()[0] != 0
                ):
                    raise SagaError("corrupt_database", 503)
                for row in rows:
                    state = json.loads(row["body"])
                    validate(state)
                    if (
                        row["saga_id"] != state["saga_id"]
                        or row["request_key"] != state["request"]["key"]
                        or row["body"] != canonical(state)
                    ):
                        raise SagaError("corrupt_saga", 503)
                    if state["inflight"] is not None:
                        index = state["inflight"]
                        state["inflight"] = None
                        state["steps"][index]["unknown"] = True
                        if state["steps"][index]["attempts"] >= MAX_ATTEMPTS:
                            state["review_reason"] = "interrupted_attempt_budget_exhausted"
                        advance(state)
                        self._save(connection, state, {"event": "restart_unknown", "step": index})
        except BaseException:
            self.close()
            raise

    def _save(self, connection, state, event):
        state["version"] += 1
        state["history"].append(event)
        validate(state)
        connection.execute(
            "UPDATE sagas SET body=? WHERE saga_id=?", (canonical(state), state["saga_id"])
        )

    def submit(self, request):
        with self.transaction(True) as connection:
            row = connection.execute(
                "SELECT body FROM sagas WHERE request_key=?", (request.key,)
            ).fetchone()
            if row:
                state = json.loads(row[0])
                if state["request"] != request.model_dump():
                    raise SagaError("idempotency_conflict")
                return state, False
            if connection.execute("SELECT count(*) FROM sagas").fetchone()[0] >= MAX_SAGAS:
                raise SagaError("saga_capacity", 429)
            state = fresh(request)
            connection.execute(
                "INSERT INTO sagas VALUES (?,?,?)",
                (state["saga_id"], request.key, canonical(state)),
            )
            return state, True

    def get(self, identifier):
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT body FROM sagas WHERE saga_id=?", (identifier,)
            ).fetchone()
            if not row:
                raise SagaError("saga_not_found", 404)
            return json.loads(row[0])

    def claim(self):
        with self.transaction(True) as connection:
            for row in connection.execute("SELECT body FROM sagas ORDER BY request_key"):
                state = json.loads(row[0])
                if state["state"] in TERMINAL or state["inflight"] is not None:
                    continue
                index = state["next_action"]
                step = state["steps"][index]
                if step["attempts"] >= MAX_ATTEMPTS:
                    raise SagaError("corrupt_saga", 503)
                step["attempts"] += 1
                state["inflight"] = index
                advance(state)
                self._save(
                    connection,
                    state,
                    {"event": "attempt", "step": index, "attempt": step["attempts"]},
                )
                return state
            return None

    def finish(self, identifier, version, *, result=None, error=None, source="submitted"):
        with self.transaction(True) as connection:
            row = connection.execute(
                "SELECT body FROM sagas WHERE saga_id=?", (identifier,)
            ).fetchone()
            if not row:
                raise SagaError("saga_not_found", 404)
            state = json.loads(row[0])
            index = state["inflight"]
            if index is None or state["version"] != version:
                raise SagaError("stale_transition")
            step = state["steps"][index]
            if result is not None:
                parsed = Receipt.model_validate(result)
                if any(getattr(parsed, k) != v for k, v in step["request"].items()):
                    raise SagaError("receipt_mismatch", 502)
                step["receipt"] = parsed.model_dump()
                step["unknown"] = False
                if source not in ("submitted", "reconciled"):
                    raise SagaError("invalid_receipt_source", 422)
                event = {
                    "event": "receipt",
                    "step": index,
                    "outcome": parsed.outcome,
                    "source": source,
                }
            else:
                step["unknown"] = True
                event = {"event": "unknown", "step": index, "error": error or "unknown_outcome"}
                if step["attempts"] >= MAX_ATTEMPTS:
                    state["review_reason"] = "attempt_budget_exhausted"
            state["inflight"] = None
            advance(state)
            self._save(connection, state, event)
            return state

    def cancel(self, identifier):
        with self.transaction(True) as connection:
            row = connection.execute(
                "SELECT body FROM sagas WHERE saga_id=?", (identifier,)
            ).fetchone()
            if not row:
                raise SagaError("saga_not_found", 404)
            state = json.loads(row[0])
            if state["cancel_requested"]:
                return state
            if state["state"] != "completed":
                raise SagaError("cancellation_requires_completed")
            state["cancel_requested"] = True
            advance(state)
            self._save(connection, state, {"event": "cancellation_requested"})
            return state
