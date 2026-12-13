"""Immutable idempotent decisions and exact local resource conservation."""

import json

from .database import Database
from .models import CAPACITY, MAX_SAGAS, Operation, Receipt, SagaError, canonical, receipt, step_id


class Participant(Database):
    def __init__(self, path, role, *, initialize=False):
        super().__init__(path, role, initialize=initialize)
        try:
            with self.transaction() as connection:
                self.validate(connection)
        except BaseException:
            self.close()
            raise

    def validate(self, connection):
        if (
            self.role not in CAPACITY
            or connection.execute("SELECT count(*) FROM sagas").fetchone()[0]
        ):
            raise SagaError("corrupt_database", 503)
        rows = list(connection.execute("SELECT * FROM operations"))
        reservations = list(connection.execute("SELECT * FROM reservations"))
        if len(rows) > MAX_SAGAS * 2 or len(reservations) > MAX_SAGAS:
            raise SagaError("corrupt_database", 503)
        expected = {}
        try:
            decisions = {}
            for row in rows:
                request = Operation.model_validate_json(row["request"])
                result = Receipt.model_validate_json(row["receipt"])
                if row["step_id"] != request.step_id or request.participant != self.role:
                    raise ValueError("identity")
                if any(getattr(result, k) != v for k, v in request.model_dump().items()):
                    raise ValueError("receipt binding")
                if row["request"] != canonical(request.model_dump()) or row["receipt"] != canonical(
                    result.model_dump()
                ):
                    raise ValueError("noncanonical")
                decisions[request.step_id] = result
            for result in decisions.values():
                if result.kind == "reserve" and result.outcome == "reserved":
                    release = decisions.get(step_id(result.saga_id, self.role, "release"))
                    if release is not None and release.quantity != result.quantity:
                        raise ValueError("release quantity")
                    expected[result.saga_id] = (result.quantity, 0 if release else 1)
                if result.kind == "release":
                    reserve = decisions.get(step_id(result.saga_id, self.role, "reserve"))
                    if not reserve or reserve.outcome != "reserved":
                        raise ValueError("release without reserve")
            actual = {row["saga_id"]: (row["quantity"], row["active"]) for row in reservations}
            if actual != expected:
                raise ValueError("reservation mismatch")
            available = connection.execute("SELECT available FROM metadata").fetchone()[0]
            if (
                type(available) is not int
                or available < 0
                or available + sum(q for q, a in actual.values() if a) != CAPACITY[self.role]
            ):
                raise ValueError("conservation")
        except (ValueError, TypeError, KeyError) as error:
            raise SagaError("corrupt_database", 503) from error

    def apply(self, request):
        if request.participant != self.role:
            raise SagaError("participant_mismatch", 422)
        with self.transaction(True) as connection:
            existing = connection.execute(
                "SELECT * FROM operations WHERE step_id=?", (request.step_id,)
            ).fetchone()
            if existing:
                if existing["request"] != canonical(request.model_dump()):
                    raise SagaError("idempotency_conflict")
                return json.loads(existing["receipt"]), False
            if connection.execute("SELECT count(*) FROM operations").fetchone()[0] >= MAX_SAGAS * 2:
                raise SagaError("participant_capacity", 429)
            available = connection.execute("SELECT available FROM metadata").fetchone()[0]
            if request.kind == "reserve":
                if (
                    connection.execute("SELECT count(*) FROM reservations").fetchone()[0]
                    >= MAX_SAGAS
                ):
                    raise SagaError("participant_capacity", 429)
                outcome = "reserved" if available >= request.quantity else "rejected"
                if outcome == "reserved":
                    connection.execute(
                        "INSERT INTO reservations VALUES (?,?,1)",
                        (request.saga_id, request.quantity),
                    )
                    connection.execute(
                        "UPDATE metadata SET available=available-?", (request.quantity,)
                    )
            else:
                reservation = connection.execute(
                    "SELECT * FROM reservations WHERE saga_id=?", (request.saga_id,)
                ).fetchone()
                if (
                    not reservation
                    or reservation["quantity"] != request.quantity
                    or reservation["active"] != 1
                ):
                    raise SagaError("unknown_reservation")
                connection.execute(
                    "UPDATE reservations SET active=0 WHERE saga_id=?", (request.saga_id,)
                )
                connection.execute("UPDATE metadata SET available=available+?", (request.quantity,))
                outcome = "released"
            result = receipt(request, outcome)
            connection.execute(
                "INSERT INTO operations VALUES (?,?,?)",
                (request.step_id, canonical(request.model_dump()), canonical(result)),
            )
            self.validate(connection)
            return result, True

    def get_receipt(self, identifier):
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT receipt FROM operations WHERE step_id=?", (identifier,)
            ).fetchone()
            return json.loads(row[0]) if row else None

    def snapshot(self):
        with self.transaction() as connection:
            self.validate(connection)
            reservations = [
                dict(row)
                for row in connection.execute("SELECT * FROM reservations ORDER BY saga_id")
            ]
            return {
                "participant": self.role,
                "capacity": CAPACITY[self.role],
                "available": connection.execute("SELECT available FROM metadata").fetchone()[0],
                "reservations": reservations,
                "receipt_count": connection.execute("SELECT count(*) FROM operations").fetchone()[
                    0
                ],
            }
