# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#107: an operation added to a transaction after it was sent used to be
appended to a list nobody reads, and the transaction committed without it. It must be an error.
Expected values follow from the contract: ``Db.txn`` sends ``{ops}`` once as POST /v1/txn
(docs/network-api.md, "Writes"), so a send is counted by the native fake's ``txn`` calls."""

from __future__ import annotations

import asyncio
import os
import sys
import unittest
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import v2
from oliviadb.dsl import (
    UNSET,
    Db,
    F,
    Insertable,
    ModelType,
    Patch,
    Path,
    TxnClosedError,
    Updatable,
    c_str,
)


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    label: str


SHELF: ModelType[Shelf] = ModelType(
    tpath="Shelf",
    layout="sha256:00",
    cls=Shelf,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={"label": F("label", c_str)},
    children={},
    decl={"label": F("label", c_str)},
    writable=("label",),
)


class FakeNative:
    """What the typed layer needs of the native client, answering as the server would."""

    def __init__(self) -> None:
        self.txns: list[Any] = []

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        return 200, {"version": 8, "results": []}


class TxnSealedTest(unittest.TestCase):
    def setUp(self) -> None:
        self.native = FakeNative()
        self.db = Db(self.native)
        self.coll: Insertable[Shelf, Any] = Insertable(Path.root("Shelf"), SHELF)
        self.node: Updatable[Shelf, Any] = Updatable(Path.root("Shelf").key("a"), SHELF)

    def test_an_operation_after_the_with_block_is_an_error(self) -> None:
        with self.db.txn() as t:
            t.insert(self.coll, Shelf(id="b", label="y"))
        self.assertEqual(len(self.native.txns), 1)
        with self.assertRaises(TxnClosedError):
            t.insert(self.coll, Shelf(id="c", label="z"))
        with self.assertRaises(TxnClosedError):
            t.delete(self.node)
        with self.assertRaises(TxnClosedError):
            t.unchanged_since(self.node, 1)
        self.assertEqual(len(self.native.txns), 1, "nothing is sent for the late operations")

    def test_a_block_that_raised_is_sealed_too(self) -> None:
        kept = []
        with self.assertRaises(ValueError), self.db.txn() as t:
            kept.append(t)
            raise ValueError("x")
        self.assertEqual(self.native.txns, [])
        with self.assertRaises(TxnClosedError):
            kept[0].delete(self.node)

    def test_run_txn_seals_what_it_sent(self) -> None:
        kept = []
        self.db.run_txn(kept.append)
        self.assertEqual(len(self.native.txns), 1)
        with self.assertRaises(TxnClosedError):
            kept[0].delete(self.node)

    def test_a_patch_with_nothing_given_is_refused_not_sent_empty(self) -> None:
        # OliviaDB/oliviadb#110: Patch({}) is an update with nothing in it.
        with self.assertRaisesRegex(ValueError, "sets and adds no field"):
            self.db.update(self.node, Patch({}))
        with self.assertRaisesRegex(ValueError, "sets and adds no field"), self.db.txn() as t:
            t.update(self.node, Patch({"label": UNSET}, {}))
        self.assertEqual(self.native.txns, [])

    def test_a_patch_field_given_as_none_is_refused_and_unset_is_left_out(self) -> None:
        # None used to be dropped like "not given"; a field cannot be null, so it is an error that names it.
        with self.assertRaisesRegex(ValueError, "label is None, and a field cannot be null"):
            Patch({"label": None})
        with self.assertRaisesRegex(ValueError, "n is None"):
            Patch({}, {"n": None})
        self.assertEqual(Patch({"label": "x", "memo": UNSET}).set, {"label": "x"})

    def test_operations_inside_the_block_still_collect(self) -> None:
        with self.db.txn() as t:
            t.delete(self.node)
            t.delete(self.node, if_exists=True)
        self.assertEqual([o["op"] for o in self.native.txns[0]["ops"]], ["delete", "delete"])


@dataclass(frozen=True)
class Key:
    """What a generated key gives the transaction: its type path and its wire key."""

    TPATH = "Shelf"
    NAMES = ("id",)
    id: str = "a"

    def to_wire(self) -> dict[str, str]:
        return {"id": self.id}


class Cond:
    def to_cond(self) -> dict[str, str]:
        return {"label": "x"}


class FakeAsync:
    def __init__(self) -> None:
        self.native = FakeNative()

    def txn(self, body: Any) -> tuple[int, Any]:
        return self.native.txn(body)


class V2SealedTest(unittest.TestCase):
    """The same for API 2 (``oliviadb.v2``), whose ``Txn`` must refuse a late operation as API 1 does."""

    def setUp(self) -> None:
        self.native = FakeNative()
        self.db = v2.Db(self.native)
        self.key = Key()

    def late(self, t: v2.Txn) -> None:
        for op in (
            lambda: t.delete(self.key),
            lambda: t.unchanged_since(self.key, version=v2.Version.parse("1")),
            lambda: t.check(self.key, where=Cond()),
        ):
            with self.assertRaises(v2.TxnClosedError):
                op()

    def test_a_kept_txn_of_a_sent_run(self) -> None:
        kept: list[v2.Txn] = []

        def build(t: v2.Txn) -> None:
            kept.append(t)
            t.delete(self.key)

        self.db.run_txn(build)
        self.db.transaction(build)
        own = v2.Txn(self.db)
        own.delete(self.key)
        self.db.send(own)
        for t in [*kept, own]:
            self.late(t)
        self.assertEqual(len(self.native.txns), 3, "nothing is sent for the late operations")

    def test_a_kept_txn_of_a_run_that_raised(self) -> None:
        kept: list[v2.Txn] = []

        def build(t: v2.Txn) -> None:
            kept.append(t)
            raise ValueError("x")

        for run in (self.db.run_txn, self.db.transaction):
            with self.assertRaises(ValueError):
                run(build)
        for t in kept:
            self.late(t)
        self.assertEqual(self.native.txns, [])

    def test_the_async_handle(self) -> None:
        kept: list[v2.Txn] = []

        async def go() -> None:
            db = v2.AsyncDb(FakeAsync())

            async def build(t: v2.Txn) -> None:
                kept.append(t)
                t.delete(self.key)

            await db.run_txn(build)
            await db.transaction(build)

        asyncio.run(go())
        for t in kept:
            self.late(t)


if __name__ == "__main__":
    unittest.main()
