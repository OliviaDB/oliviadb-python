# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#556: conditions stated in the write and typed refusals, as the docs of 0.6.0
describe them (typed-clients.md, "Version 2 writes and reads"). Expected values follow the spec:
``native-protocol.md`` 4.11 (the members ``where``, ``after``, ``if_version``, ``scope``,
``returning``; the operands ``field``, ``neg``, ``plus``, ``minus``, ``coalesce``; the refusals'
members and problem types) and the OpenAPI document's problem types. The last class runs against a
live server (OLIVIADB_SERVER_URL, the schema of tools/sdk.olv) and checks the answers the server
gives to the request this client builds."""

from __future__ import annotations

import os
import sys
import unittest
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import oliviadb
from oliviadb import (
    ConditionFailedError,
    ConflictError,
    DuplicateKeyError,
    GoneError,
    IdempotencyConflictError,
    IntegrityError,
    NotYetVisibleError,
    OliviaDbClient,
    OliviaDbError,
    PreconditionFailedError,
    ReferencedError,
    StaleRecordError,
    UniqueViolationError,
)
from oliviadb.dsl import (
    Cmp,
    Db,
    Deletable,
    F,
    ModelType,
    Named,
    Patch,
    Path,
    RequestRefusedError,
    Txn,
    Updatable,
    c_dec,
    c_int,
    c_str,
    coalesce,
    fld,
    minus,
    neg,
    plus,
)


@dataclass(frozen=True, kw_only=True)
class Account:
    number: str
    balance: Decimal
    overdraft: Decimal | None = None
    path: str | None = None


ACCOUNT: ModelType[Account] = ModelType(
    tpath="Account",
    layout="sha256:00",
    cls=Account,
    numbered=(),
    key={"number": F("number", c_str)},
    twin=False,
    fields={"balance": F("balance", c_dec), "overdraft": F("overdraft", c_dec, False)},
    children={},
    decl={"balance": F("balance", c_dec), "overdraft": F("overdraft", c_dec, False)},
    writable=("balance", "overdraft"),
)


class Node(Updatable[Account, Any], Deletable[Account]):
    pass


ACC = Node(Path.root("Account").key("A1"), ACCOUNT)
DEBIT = Patch(add={"balance": Decimal("-25.00")})


class FakeNative:
    def __init__(self, answer: Any = None, fail: list[OliviaDbError] | None = None) -> None:
        self.txns: list[Any] = []
        self.writes: list[Any] = []
        self.answer = answer or {
            "version": 9,
            "results": [{"op": "update", "path": "Account/A1", "values": {"balance": "75.00"}}],
        }
        self.fail = fail or []

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        if self.fail:
            e = self.fail.pop(0)
            return e.status, e.problem
        return 200, self.answer

    def write(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        self.writes.append((method, path, body))
        return 200, {"version": 9, "path": path}


def problem(status: int, kind: str, **members: Any) -> OliviaDbError:
    return OliviaDbError.of(status, {"type": f"https://olivia-db.com/problems/{kind}", "status": status, **members})


class ShapeTest(unittest.TestCase):
    def test_update_states_its_conditions_in_one_operation(self) -> None:
        n = FakeNative()
        w = Db(n).update(
            ACC,
            DEBIT,
            where=[Named("open", {"balance": Cmp(gt=Decimal("0"))})],
            after=[Named("funds", {"balance": Cmp(ge=neg(coalesce(fld("overdraft"), Decimal("0.00"))))})],
            if_version=7,
            scope="aggregate",
            returning=["balance"],
        )
        self.assertEqual(
            n.txns,
            [
                {
                    "ops": [
                        {
                            "op": "update",
                            "path": "Account/A1",
                            "add": {"balance": "-25.00"},
                            "where": [{"name": "open", "cond": {"balance": {"gt": "0"}}}],
                            "after": [
                                {
                                    "name": "funds",
                                    "cond": {
                                        "balance": {"ge": {"neg": {"coalesce": [{"field": "overdraft"}, "0.00"]}}}
                                    },
                                }
                            ],
                            "if_version": 7,
                            "scope": "aggregate",
                            "returning": ["balance"],
                        }
                    ]
                }
            ],
        )
        self.assertEqual(n.writes, [])
        self.assertEqual(w.values, ({"balance": "75.00"},))

    def test_an_update_without_conditions_is_still_a_patch(self) -> None:
        n = FakeNative()
        Db(n).update(ACC, DEBIT)
        self.assertEqual((n.txns, len(n.writes)), ([], 1))

    def test_delete_states_where_and_if_version(self) -> None:
        n = FakeNative({"version": 9, "results": [{"op": "delete", "path": "Account/A1"}]})
        Db(n).delete(ACC, where={"balance": Decimal("0.00")}, if_version="12", scope="node")
        self.assertEqual(
            n.txns[0]["ops"],
            [
                {
                    "op": "delete",
                    "path": "Account/A1",
                    "where": [{"balance": "0.00"}],
                    "if_version": "12",
                    "scope": "node",
                }
            ],
        )

    def test_operands(self) -> None:
        self.assertEqual(plus(fld("a"), 1, 2).wire, {"plus": [{"field": "a"}, 1, 2]})
        self.assertEqual(minus(fld("a"), Decimal("1.50")).wire, {"minus": [{"field": "a"}, "1.50"]})

    def test_a_transaction_takes_the_same_keywords(self) -> None:
        n = FakeNative()
        with Db(n).txn() as t:
            t.update(ACC, DEBIT, where=Named("open", {"balance": Cmp(gt=Decimal("0"))}), returning=True)
            t.delete(ACC, where={"balance": Decimal("0")})
        ops = n.txns[0]["ops"]
        self.assertEqual(ops[0]["where"], [{"name": "open", "cond": {"balance": {"gt": "0"}}}])
        self.assertIs(ops[0]["returning"], True)
        self.assertEqual(ops[1]["where"], [{"balance": "0"}])

    def test_update_as_with_conditions(self) -> None:
        n = FakeNative()
        t = Txn(Db(n))
        t.update_as(ACC, DEBIT, "b", "balance", where={"balance": Cmp(gt=Decimal("0"))})
        self.assertEqual(t.ops[0]["where"], [{"balance": {"gt": "0"}}])
        self.assertEqual(t.ops[0]["as"], {"b": "balance"})

    def test_bad_requests_are_refused_before_sending(self) -> None:
        n = FakeNative()
        db = Db(n)
        with self.assertRaises(RequestRefusedError):
            db.update(ACC, DEBIT, where={"nope": 1})
        with self.assertRaises(RequestRefusedError):
            db.update(ACC, DEBIT, where=[{"balance": Decimal(i)} for i in range(17)])
        with self.assertRaises(RequestRefusedError):
            db.update(ACC, DEBIT, returning=["nope"])
        with self.assertRaises(ValueError):
            db.update(ACC, DEBIT, scope="aggregate")
        self.assertEqual((n.txns, n.writes), ([], []))

    def test_a_delete_takes_no_after(self) -> None:
        with self.assertRaises(TypeError):
            Db(FakeNative()).delete(ACC, after={"balance": 1})  # type: ignore[call-arg]


class RefusalTest(unittest.TestCase):
    def test_every_refusal_is_the_subclass_its_status_and_type_give(self) -> None:
        cases: list[tuple[OliviaDbError, type[OliviaDbError], type[OliviaDbError]]] = [
            (problem(412, "condition-failed", phase="after"), ConditionFailedError, PreconditionFailedError),
            (problem(412, "precondition-failed", reason="changed"), StaleRecordError, PreconditionFailedError),
            (problem(412, "not-yet-visible"), NotYetVisibleError, PreconditionFailedError),
            (problem(412, "precondition-failed"), PreconditionFailedError, PreconditionFailedError),
            (problem(409, "conflict", reason="exists"), DuplicateKeyError, ConflictError),
            (problem(409, "conflict", reason="unique-index"), UniqueViolationError, ConflictError),
            (problem(409, "conflict", reason="referenced"), ReferencedError, ConflictError),
            (problem(409, "idempotency-conflict"), IdempotencyConflictError, ConflictError),
            (problem(409, "conflict"), ConflictError, ConflictError),
            (problem(410, "gone"), GoneError, OliviaDbError),
        ]
        for e, cls, parent in cases:
            self.assertIs(type(e), cls, e.problem)
            self.assertIsInstance(e, parent)
        data = (ConditionFailedError, DuplicateKeyError, UniqueViolationError, ReferencedError)
        for cls in data:
            self.assertTrue(issubclass(cls, IntegrityError))
        for cls in (StaleRecordError, NotYetVisibleError, IdempotencyConflictError, GoneError):
            self.assertFalse(issubclass(cls, IntegrityError))

    def test_the_members_of_a_condition_failure(self) -> None:
        e = problem(412, "condition-failed", phase="after", condition=1, condition_name="funds", op_index=0, path="A/1")
        assert isinstance(e, ConditionFailedError)
        self.assertEqual(
            (e.phase, e.condition_index, e.condition_name, e.op_index, e.path), ("after", 1, "funds", 0, "A/1")
        )
        s = problem(412, "precondition-failed", reason="changed", since="12", scope="aggregate")
        self.assertEqual((s.since, s.scope), ("12", "aggregate"))

    def test_every_name_of_the_docs_is_in_the_package(self) -> None:
        import oliviadb.dsl as d

        for n in (
            "ConditionFailedError",
            "StaleRecordError",
            "DuplicateKeyError",
            "UniqueViolationError",
            "ReferencedError",
            "IdempotencyConflictError",
            "NotYetVisibleError",
            "GoneError",
            "IntegrityError",
        ):
            self.assertTrue(hasattr(oliviadb, n), n)
        for n in ("Named", "fld", "neg", "plus", "minus", "coalesce"):
            self.assertTrue(hasattr(d, n), n)

    def test_run_txn_does_not_run_again_after_a_condition_failure(self) -> None:
        runs: list[int] = []
        n = FakeNative(fail=[problem(412, "condition-failed", phase="where", condition=0)] * 3)

        def f(t: Txn) -> None:
            runs.append(t.attempt)
            t.update(ACC, Patch(set={"balance": Decimal("1.00")}), where={"balance": Decimal("0")})

        with self.assertRaises(ConditionFailedError):
            Db(n).run_txn(f)
        self.assertEqual(runs, [1])

    def test_run_txn_still_runs_again_after_a_lost_update(self) -> None:
        from test_txn_reads import DEL, GET, Fake

        runs: list[int] = []
        lost = {"type": "https://olivia-db.com/problems/precondition-failed", "reason": "changed", "op_index": 0}
        n = Fake((412, lost), (200, {"version": 9, "results": []}))

        def f(t: Txn) -> None:
            runs.append(t.attempt)
            t.read(GET)  # the version the refused condition states
            t.delete(DEL)

        Db(n).run_txn(f)
        self.assertEqual(runs, [1, 2])


URL = os.environ.get("OLIVIADB_SERVER_URL")


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class LiveTest(unittest.TestCase):
    """A shelf of tools/sdk.olv: ``count`` plays the balance."""

    def setUp(self) -> None:
        import uuid

        self.c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        self.db = Db(self.c)
        self.id = "w" + uuid.uuid4().hex[:12]
        self.c._request(
            "POST",
            "/v1/txn",
            {"ops": [{"op": "insert", "path": f"Shelf/{self.id}", "fields": {"label": "x", "count": 5}}]},
        )
        shelf: ModelType[Any] = ModelType(
            tpath="Shelf",
            layout="sha256:00",
            cls=dict,
            numbered=(),
            key={"id": F("id", c_str)},
            twin=False,
            fields={"label": F("label", c_str), "count": F("count", c_int)},
            children={},
            decl={"label": F("label", c_str), "count": F("count", c_int)},
            writable=("label", "count"),
        )
        self.node = Node(Path.root("Shelf").key(self.id), shelf)

    def test_where_after_returning_and_the_refusals(self) -> None:
        w = self.db.update(
            self.node,
            Patch(add={"count": -2}),
            where=[Named("open", {"count": Cmp(ge=1)})],
            after=[Named("nonneg", {"count": Cmp(ge=neg(coalesce(fld("count"), 0)))})],
            returning=["count"],
        )
        self.assertEqual(w.values, ({"count": 3},))
        with self.assertRaises(ConditionFailedError) as cm:
            self.db.update(self.node, Patch(add={"count": -9}), after=[Named("big", {"count": Cmp(ge=0)})])
        self.assertEqual((cm.exception.phase, cm.exception.condition_name, cm.exception.op_index), ("after", "big", 0))
        with self.assertRaises(ConditionFailedError):
            self.db.delete(self.node, where={"count": 0})
        self.assertEqual(self.c.request("GET", f"/v1/aggregates/Shelf/{self.id}")["fields"]["count"], 3)
        self.db.delete(self.node, where={"count": 3})
        with self.assertRaises(oliviadb.NotFoundError):
            self.c.request("GET", f"/v1/aggregates/Shelf/{self.id}")

    def test_if_version_is_a_lost_update(self) -> None:
        v = int(self.c.request("GET", f"/v1/aggregates/Shelf/{self.id}")["version"])
        self.db.update(self.node, Patch(add={"count": 1}))
        with self.assertRaises((StaleRecordError, GoneError)):
            self.db.update(self.node, Patch(add={"count": 1}), if_version=v)


if __name__ == "__main__":
    unittest.main()
