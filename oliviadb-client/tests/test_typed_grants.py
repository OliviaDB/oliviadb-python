# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#150: the fixes the Java client got for #32, #34, #42 and #87. Expected values
follow from the contract: a listing's ``limit`` is what the profile grants at most (a larger one
is a 403, so it is refused before sending); a node read carries its ``path``; a unique index's hit
carries the path of the node found; ``check`` and ``as`` are the ``txn`` operations of
docs/network-api.md ("Writes"), and an ``add``'s new value is ``results[i].values``."""

from __future__ import annotations

import dataclasses
import json
import os
import sys
import unittest
from dataclasses import dataclass
from typing import Any, ClassVar

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbError
from oliviadb.dsl import (
    Cmp,
    Db,
    Deletable,
    F,
    Insertable,
    Listable,
    ModelType,
    Patch,
    Path,
    RequestRefusedError,
    Unique,
    Updatable,
    c_int,
    c_str,
    json_default,
)

NODE = {
    "path": "Shelf/a",
    "version": 7,
    "type": "Shelf",
    "layout": "sha256:00",
    "key": {"id": "a"},
    "fields": {"count": 1},
}


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    count: int
    path: str | None = None


SHELF: ModelType[Shelf] = ModelType(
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


class Shelves(Listable[Shelf, Any]):
    grant_limit: ClassVar[int | None] = 100


class Rows:
    def __init__(self, v: Any, entries: list[Any] | None = None) -> None:
        self.v = v
        self.e = entries or []
        self.next = None
        self.version = 7

    def to_json(self, listing: bool = False) -> Any:
        return self.v

    def entries(self) -> list[Any]:
        return self.e


class Hit:
    hit = "Shelf/a/Book/1"

    def to_json(self, *_: Any) -> Any:
        return NODE


class FakeNative:
    def __init__(self, txn_answer: Any = None) -> None:
        self.gets: list[Any] = []
        self.txns: list[Any] = []
        self.txn_answer = txn_answer or {"version": 8, "results": []}

    def get(self, path: str, params: Any) -> Rows:
        self.gets.append((path, dict(params)))
        return Rows({"nodes": [NODE], "version": 7})

    def lookup(self, index: str, params: Any) -> Rows:
        return Rows(None, [Hit()])

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        return 200, self.txn_answer


class TypedGrantsTest(unittest.TestCase):
    def test_a_listing_asks_for_the_profile_limit_and_a_larger_one_is_refused(self) -> None:
        n = FakeNative()
        db = Db(n)
        c = Shelves(Path.root("Shelf"), SHELF)
        db.list(c)
        self.assertEqual(n.gets[0][1]["limit"], "100")
        db.list(c, limit=5)
        self.assertEqual(n.gets[1][1]["limit"], "5")
        with self.assertRaisesRegex(RequestRefusedError, "nothing was sent"):
            db.list(c, limit=101)
        self.assertEqual(len(n.gets), 2)

    def test_a_model_read_carries_its_path(self) -> None:
        page = Db(FakeNative()).list(Shelves(Path.root("Shelf"), SHELF))
        self.assertEqual(page.nodes[0].path, "Shelf/a")

    def test_a_unique_lookup_gives_the_path_of_the_node_found(self) -> None:
        hit = Db(FakeNative()).lookup(Unique("by_isbn", ["1"], SHELF))
        assert hit is not None
        self.assertEqual((hit.path, hit.record), ("Shelf/a/Book/1", "Shelf/a"))

    def test_a_typed_path_must_name_its_type(self) -> None:
        # OliviaDB/oliviadb#343: a path taken from a request body (``Path.from_text``) must not
        # steer a typed operation to another type or level; the shape of a path is
        # ``Type/key/Type/key`` (spec/path-keys.md), a collection ends with its type name.
        Updatable(Path.from_text("Shelf/a"), SHELF)
        Insertable(Path.from_text("Shelf"), SHELF)
        Deletable(Path.from_text("Shelf/a%20b"), SHELF)
        for bad in ("Posting/ACC-9,1", "Shelf/a/Book/1", "Shelf", "Shelf/a/Book", ""):
            with self.assertRaises(ValueError, msg=bad):
                Deletable(Path.from_text(bad), SHELF)
        for bad in ("Shelf/a", "Posting", "Shelf/a/Book"):
            with self.assertRaises(ValueError, msg=bad):
                Insertable(Path.from_text(bad), SHELF)

    def test_a_write_cannot_address_a_twin_by_position(self) -> None:
        # OliviaDB/oliviadb#352: ``@n`` is the n-th twin when the write arrives; two concurrent
        # "delete the first note" delete two notes. A read by position stays possible.
        n = FakeNative()
        db = Db(n)
        by_pos = Deletable(Path.from_text("Shelf/a@0"), SHELF)
        with self.assertRaisesRegex(RequestRefusedError, "position"):
            db.delete(by_pos)
        with self.assertRaisesRegex(RequestRefusedError, "position"), db.txn() as t:
            t.delete(by_pos)
        self.assertEqual(n.txns, [])
        # By ordinal it is a normal delete.
        with db.txn() as t:
            t.delete(Deletable(Path.from_text("Shelf/a~0001"), SHELF))
        self.assertEqual(len(n.txns), 1)

    def test_check_and_a_bound_add(self) -> None:
        n = FakeNative({"version": 9, "results": [{}, {"values": {"count": 4}}, {}]})
        db = Db(n)
        p: Updatable[Shelf, Patch] = Updatable(Path.root("Shelf").key("a"), SHELF)
        coll: Insertable[Shelf, Any] = Insertable(
            Path.root("Shelf").key("a").child("Entry"), dataclasses.replace(SHELF, tpath="Shelf/Entry")
        )
        with db.txn() as t:
            t.check(p, {"count": Cmp(ge=0)})  # type: ignore[arg-type]
            b = t.update_as(p, Patch({}, {"count": 1}), "s", "count")
            t.insert_bound(coll, b, Shelf(id="ignored", count=0))
        ops = n.txns[0]["ops"]
        self.assertEqual(ops[0], {"op": "check", "path": "Shelf/a", "where": {"count": {"ge": 0}}})
        self.assertEqual(ops[1]["as"], {"s": "count"})
        self.assertEqual(ops[2]["path"], "Shelf/a/Entry/$s")
        assert t.written is not None
        self.assertEqual(b.value_in(t.written), 4)
        with self.assertRaisesRegex(RequestRefusedError, "not bound"), db.txn() as t2:
            t2.insert_bound(coll, b, Shelf(id="x", count=0))

    def test_a_failed_check_is_not_run_again(self) -> None:
        n = FakeNative()
        calls = []

        def txn(body: Any) -> tuple[int, Any]:
            calls.append(body)
            return 412, {"type": "precondition-failed", "field": "count"}

        n.txn = txn  # type: ignore[method-assign]
        with self.assertRaises(OliviaDbError):
            Db(n).run_txn(lambda t: None)
        self.assertEqual(len(calls), 1)

    def test_a_version_the_caller_gave_is_not_sent_again(self) -> None:
        """OliviaDB/oliviadb#262: the function builds the refused request again: one request, not four."""
        n = FakeNative()
        calls = []

        def txn(body: Any) -> tuple[int, Any]:
            calls.append(body)
            return 412, {"type": "precondition-failed"}

        n.txn = txn  # type: ignore[method-assign]
        with self.assertRaises(OliviaDbError):
            Db(n).run_txn(lambda t: t.ops.append({"op": "unchanged", "path": "/S/a", "since": 5}))
        self.assertEqual(len(calls), 1)
        # A version the run did not read itself is stale in every run (OliviaDB/oliviadb#351).
        calls.clear()
        with self.assertRaises(OliviaDbError):
            Db(n).run_txn(lambda t: t.ops.append({"op": "unchanged", "path": "/S/a", "since": t.attempt}), retries=2)
        self.assertEqual(len(calls), 1)


class ListAllTest(unittest.TestCase):
    """#104: every page, as one snapshot, ended after the last page."""

    def test_pages_at_the_first_pages_version(self) -> None:
        n = FakeNative()
        answers = [
            {"nodes": [NODE], "next": "a", "version": 7},
            {"nodes": [NODE, NODE], "version": 9},
        ]

        def get(path: str, params: Any) -> Rows:
            n.gets.append((path, dict(params)))
            return Rows(answers[len(n.gets) - 1])

        n.get = get  # type: ignore[method-assign]
        got = list(Db(n).list_all(Shelves(Path.root("Shelf"), SHELF), limit=1))
        self.assertEqual(len(got), 3)
        self.assertNotIn("as_of", n.gets[0][1])
        self.assertEqual((n.gets[1][1]["as_of"], n.gets[1][1]["after"]), ("7", "a"))

    def test_a_next_that_does_not_advance_is_an_error(self) -> None:
        n = FakeNative()
        n.get = lambda p, q: Rows({"nodes": [NODE], "next": "a", "version": 7})  # type: ignore[method-assign]
        with self.assertRaisesRegex(Exception, "did not advance"):
            list(Db(n).list_all(Shelves(Path.root("Shelf"), SHELF)))


class JsonTest(unittest.TestCase):
    def test_a_page_of_models_serialises(self) -> None:
        page = Db(FakeNative()).list(Shelves(Path.root("Shelf"), SHELF))
        out = json.loads(json.dumps(page, default=json_default))
        self.assertEqual(out["nodes"][0], {"id": "a", "count": 1, "path": "Shelf/a"})
        self.assertEqual(out["version"], 7)
        with self.assertRaises(TypeError):
            json.dumps(page)


if __name__ == "__main__":
    unittest.main()
