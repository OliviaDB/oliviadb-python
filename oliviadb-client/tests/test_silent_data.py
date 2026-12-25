# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#338, #339, #340, #341, #350: a write the client cannot express is refused,
never dropped; an impossible date is refused, never rolled over; a filtered page can be empty and
still have a next page. Expected values follow from the contract (docs/network-api.md "Writes";
the Gregorian calendar; native-protocol.md 4.5/4.6 for ``limit`` with ``where``), not from this
client's output."""

from __future__ import annotations

import dataclasses
import os
import sys
import unittest
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.dsl import (
    PRESENT,
    Cmp,
    Db,
    F,
    Insertable,
    ModelType,
    Patch,
    Path,
    RequestRefusedError,
    Updatable,
    c_date,
    c_dec,
    c_int,
    c_str,
    c_ts,
)
from test_typed_grants import FakeNative, Rows, Shelves


@dataclass(frozen=True, kw_only=True)
class Acct:
    number: str
    balance: int
    overdraft: int | None = None
    path: str | None = None


ACCT: ModelType[Acct] = ModelType(
    tpath="Account",
    layout="sha256:00",
    cls=Acct,
    numbered=(),
    key={"number": F("number", c_str)},
    twin=False,
    fields={"balance": F("balance", c_int), "overdraft": F("overdraft", c_int, required=False, optional=True)},
    children={},
    decl={"balance": F("balance", c_int), "overdraft": F("overdraft", c_int, required=False, optional=True)},
    writable=("balance", "overdraft"),
)
NODE = {
    "path": "Account/a",
    "version": 7,
    "type": "Account",
    "layout": "sha256:00",
    "key": {"number": "a"},
    "fields": {"balance": 10, "overdraft": 500},
}


class Native(FakeNative):
    def get(self, path: str, params: Any) -> Rows:
        self.gets.append((path, dict(params)))
        return Rows(NODE)


class SilentDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self.n = Native()
        self.db = Db(self.n)
        self.node: Updatable[Acct, Patch] = Updatable(Path.root("Account").key("a"), ACCT)
        self.coll: Insertable[Acct, Any] = Insertable(Path.root("Account"), ACCT)

    # ---- #338 ----
    def test_update_checked_clears_an_optional_field_set_to_none(self) -> None:
        with self.db.txn() as t:
            t.update_checked(self.node, lambda a: dataclasses.replace(a, overdraft=None))
        self.assertEqual(
            self.n.txns[0]["ops"],
            [
                {"op": "unchanged", "path": "Account/a", "since": 7},
                {"op": "update", "path": "Account/a", "fields": {"overdraft": None}},
            ],
        )

    def test_check_refuses_a_none_on_a_required_field_and_an_empty_cmp(self) -> None:
        with self.assertRaisesRegex(RequestRefusedError, "balance is None"), self.db.txn() as t:
            t.check(self.node, {"balance": None})  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            Cmp()
        self.assertEqual(self.n.txns, [])

    # ---- #280 ----
    def test_check_of_none_on_an_optional_field_asks_that_it_is_absent(self) -> None:
        # spec/schema.md 3: {"f": null} holds when it is absent, {"f": {"ne": null}} when it has a value.
        # Sent, not skipped: the guard of #338 is not lost.
        with self.db.txn() as t:
            t.check(self.node, {"overdraft": None})
            t.check(self.node, {"overdraft": PRESENT})
        self.assertEqual(
            [op["where"] for op in self.n.txns[0]["ops"]],
            [{"overdraft": None}, {"overdraft": {"ne": None}}],
        )

    # ---- #339 ----
    def test_update_checked_refuses_a_change_of_the_key_or_path(self) -> None:
        for change in ({"number": "B2"}, {"path": "Account/B2"}):
            with self.assertRaisesRegex(RequestRefusedError, "cannot be changed"), self.db.txn() as t:
                t.update_checked(self.node, lambda a, c=change: dataclasses.replace(a, **c))  # type: ignore[misc]
        self.assertEqual(self.n.txns, [], "nothing is sent")

    def test_update_checked_refuses_a_field_the_grant_does_not_let_update(self) -> None:
        # The profile's update grant is `fields(balance)`: `overdraft` is a field of the model the
        # profile reads, not one it writes (OliviaDB/oliviadb#339). Nothing is sent.
        granted = dataclasses.replace(ACCT, granted=("balance",))
        node: Updatable[Acct, Patch] = Updatable(Path.root("Account").key("a"), granted)
        with (
            self.assertRaisesRegex(RequestRefusedError, "overdraft is not a field the profile lets update"),
            self.db.txn() as t,
        ):
            t.update_checked(node, lambda a: dataclasses.replace(a, overdraft=1))
        self.assertEqual(self.n.txns, [], "nothing is sent")
        # A granted field goes through; code generated before 0.6 (granted=None) leaves it to the server.
        with self.db.txn() as t:
            t.update_checked(node, lambda a: dataclasses.replace(a, balance=11))
        with self.db.txn() as t:
            t.update_checked(self.node, lambda a: dataclasses.replace(a, overdraft=1))

    # ---- #350 ----
    def test_a_required_field_given_as_none_is_refused_not_left_out(self) -> None:
        with self.assertRaisesRegex(TypeError, "balance: the field is required"):
            self.db.insert(self.coll, Acct(number="n", balance=None))  # type: ignore[arg-type]
        with self.assertRaisesRegex(TypeError, "balance: the field is required"), self.db.txn() as t:
            t.insert(self.coll, Acct(number="n", balance=None))  # type: ignore[arg-type]
        self.assertEqual(self.n.txns, [])

    def test_a_misspelled_key_of_a_hand_built_patch_is_refused(self) -> None:
        with self.assertRaisesRegex(RequestRefusedError, "'balanse' is not a field"), self.db.txn() as t:
            t.update(self.node, Patch({"balanse": 1}, {}))
        with self.assertRaisesRegex(RequestRefusedError, "'balanse' is not a field"), self.db.txn() as t:
            t.update(self.node, Patch({}, {"balanse": 1}))
        self.assertEqual(self.n.txns, [])

    # ---- #338 ----
    def test_a_patch_that_sets_and_adds_the_same_field_is_refused_before_it_is_sent(self) -> None:
        with self.assertRaisesRegex(ValueError, "balance is both set and added"):
            Patch({"balance": 1}, {"balance": 2})
        with self.assertRaisesRegex(ValueError, "balance is both set and added"), self.db.txn() as t:
            t.update(self.node, Patch(set={"balance": 1}, add={"balance": 2}))
        self.assertEqual(self.n.txns, [])
        Patch({"balance": 1}, {"overdraft": 2})  # different fields: fine

    # ---- #340 ----
    def test_list_pages_and_list_all_go_on_over_an_empty_page_with_a_next(self) -> None:
        answers = [
            {"nodes": [], "next": "c1", "version": 7},
            {"nodes": [], "next": "c2", "version": 7},
            {"nodes": [dict(NODE, type="Shelf", fields={"count": 1}, key={"id": "z"}, path="Shelf/z")], "version": 7},
        ]

        def run(call: Any) -> Any:
            n = FakeNative()
            queue = list(answers)

            def get(path: str, params: Any) -> Rows:
                n.gets.append((path, dict(params)))
                return Rows(queue.pop(0))

            n.get = get  # type: ignore[method-assign]
            return call(Db(n)), n

        coll = Shelves(Path.root("Shelf"), SHELF_T)
        got, n = run(lambda db: [s.id for s in db.list_all(coll, limit=1)])
        self.assertEqual(got, ["z"])
        self.assertEqual(len(n.gets), 3)
        pages, _ = run(lambda db: list(db.list_pages(coll, limit=1)))
        self.assertEqual([len(p.nodes) for p in pages], [0, 0, 1])

    # ---- #341 (the standard types refuse; this pins it for the decoders and the encoder) ----
    def test_impossible_dates_and_timestamps_are_not_values(self) -> None:
        for s in ("2026-02-31", "2025-02-29", "2026-04-31", "2026-13-01", "2026-00-10"):
            self.assertIsNone(c_date(s), s)
        for s in ("2026-02-31T10:00:00Z", "2026-01-01T24:61:99Z", "2026-01-01T23:59:60Z"):
            self.assertIsNone(c_ts(s), s)
        self.assertEqual(str(c_date("2024-02-29")), "2024-02-29")
        for s in ("1e5", "NaN", "Infinity", "1.2.3", ""):
            self.assertIsNone(c_dec(s), s)


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    count: int
    path: str | None = None


SHELF_T: ModelType[Shelf] = ModelType(
    tpath="Shelf",
    layout="sha256:00",
    cls=Shelf,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={"count": F("count", c_int)},
    children={},
    decl={"count": F("count", c_int)},
    writable=("count",),
)

if __name__ == "__main__":
    unittest.main()
