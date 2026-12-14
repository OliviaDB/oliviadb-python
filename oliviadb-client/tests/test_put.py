# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#115: ``put`` is the ``put`` op of ``POST /v1/txn`` (docs/network-api.md,
"Writes": an update when the node exists, an insert when not). The answer's ``results[i].op``
says which it was."""

from __future__ import annotations

import os
import sys
import unittest
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import Db, F, ModelType, Path, Puttable, c_int, c_str


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    count: int
    path: str | None = None


@dataclass(frozen=True, kw_only=True)
class NewShelf:
    id: str
    count: int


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


class Shelves(Puttable[Shelf, NewShelf]):
    pass


class FakeNative:
    def __init__(self, did: list[str]) -> None:
        self.did = did
        self.txns: list[Any] = []

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        return 200, {"version": 5, "results": [{"op": o, "path": "Shelf/a"} for o in self.did]}


class PutTest(unittest.TestCase):
    def test_db_put_sends_one_put_op_and_reports_what_the_server_did(self) -> None:
        for did in ("insert", "update"):
            n = FakeNative([did])
            w = Db(n).put(Shelves(Path.root("Shelf"), SHELF), NewShelf(id="a", count=3))
            self.assertEqual(n.txns, [{"ops": [{"op": "put", "path": "Shelf/a", "fields": {"count": 3}}]}])
            self.assertEqual(w.op, did)
            self.assertEqual(w.ops, (did,))

    def test_t_put_in_a_transaction_ops_tells_each_result(self) -> None:
        n = FakeNative(["update", "insert"])
        db = Db(n)
        coll = Shelves(Path.root("Shelf"), SHELF)
        with db.txn() as t:
            t.put(coll, NewShelf(id="a", count=1))
            t.put(coll, NewShelf(id="b", count=2))
        self.assertEqual([o["op"] for o in n.txns[0]["ops"]], ["put", "put"])


class ResultsOmittedTest(unittest.TestCase):
    """OliviaDB/oliviadb#171: a committed write whose answer did not fit a native frame is a 200
    with ``results: []`` and ``results_omitted: true`` (spec native-protocol.md 4)."""

    def test_the_answer_says_the_results_were_left_out(self) -> None:
        class Omits(FakeNative):
            def txn(self, body: Any) -> tuple[int, Any]:
                return 200, {"version": 9, "results": [], "results_omitted": True}

        w = Db(Omits([])).put(Shelves(Path.root("Shelf"), SHELF), NewShelf(id="a", count=3))
        self.assertEqual((w.version, w.results_omitted, w.ops), (9, True, ()))
        n = FakeNative(["insert"])
        self.assertFalse(Db(n).put(Shelves(Path.root("Shelf"), SHELF), NewShelf(id="a", count=3)).results_omitted)


if __name__ == "__main__":
    unittest.main()
