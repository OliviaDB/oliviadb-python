# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#117: ``insert_many`` sends chunks of inserts, one transaction (``POST
/v1/txn``) each, and tells the outcome of every node."""

from __future__ import annotations

import dataclasses
import os
import sys
import threading
import unittest
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import ForbiddenError, OliviaDbError, OutcomeUnknownError
from oliviadb.dsl import Db, Path
from test_put import SHELF, NewShelf, Shelves


class Fake:
    def __init__(self, fail_chunk: int | None = None, scope_aggregate: bool = False) -> None:
        self.scope_aggregate = scope_aggregate
        self.txns: list[Any] = []
        self.fail_chunk = fail_chunk
        self.lock = threading.Lock()
        self.live = 0
        self.peak = 0

    def txn(self, body: Any) -> tuple[int, Any]:
        with self.lock:
            n = len(self.txns)
            self.txns.append(body)
            self.live += 1
            self.peak = max(self.peak, self.live)
        threading.Event().wait(0.05)
        roots = {"/".join(o["path"].split("/")[:2]) for o in body["ops"]}
        if self.scope_aggregate and len(roots) > 1:
            raise ForbiddenError(403, {"type": "forbidden", "detail": "one transaction writes two roots"})
        with self.lock:
            self.live -= 1
        if self.fail_chunk is not None and body["ops"][0]["path"] == f"Shelf/s1/Item/k{self.fail_chunk * 10}":
            raise OutcomeUnknownError(504, {"type": "outcome-unknown", "detail": "no answer", "retryable": False})
        return 200, {"version": 5 + n, "results": [{"op": "insert"} for _ in body["ops"]]}


def items(n: int) -> list[NewShelf]:
    return [NewShelf(id=f"k{i}", count=i) for i in range(n)]


# The children of one record: one transaction may hold them (the default `txn scope aggregate`).
COLL = Shelves(Path.root("Shelf").key("s1").child("Item"), dataclasses.replace(SHELF, tpath="Shelf/Item"))
ROOTS = Shelves(Path.root("Shelf"), SHELF)


class InsertManyTest(unittest.TestCase):
    def test_chunks_are_one_transaction_each_and_every_node_has_an_outcome(self) -> None:
        f = Fake()
        r = Db(f).insert_many(COLL, items(25), chunk=10)
        self.assertEqual([len(t["ops"]) for t in f.txns], [10, 10, 5])
        self.assertEqual(f.txns[0]["ops"][3], {"op": "insert", "path": "Shelf/s1/Item/k3", "fields": {"count": 3}})
        self.assertTrue(r.all_inserted)
        self.assertEqual(r.inserted, 25)

    def test_under_txn_scope_aggregate_a_chunk_of_roots_is_sent_by_root(self) -> None:
        # Issue 269: the default `txn scope aggregate` refuses a transaction of two roots (403,
        # nothing applied): 250 root inserts were 250 failed outcomes.
        f = Fake(scope_aggregate=True)
        r = Db(f).insert_many(ROOTS, items(5), chunk=100)
        self.assertEqual(
            [[o["path"] for o in t["ops"]] for t in f.txns],
            [[f"Shelf/k{i}" for i in range(5)]] + [[f"Shelf/k{i}"] for i in range(5)],
        )
        self.assertTrue(r.all_inserted)
        self.assertEqual(r.inserted, 5)
        # The next chunks of the same call are cut by root at once.
        f = Fake(scope_aggregate=True)
        r = Db(f).insert_many(ROOTS, items(6), chunk=2)
        self.assertEqual([len(t["ops"]) for t in f.txns], [2, 1, 1, 1, 1, 1, 1])
        self.assertEqual(r.inserted, 6)

    def test_a_node_of_a_root_that_is_refused_for_another_reason_fails_alone(self) -> None:
        class Denied(Fake):
            def txn(self, body: Any) -> tuple[int, Any]:
                if any(o["path"] == "Shelf/k2" for o in body["ops"]) and len(body["ops"]) == 1:
                    raise ForbiddenError(403, {"type": "forbidden", "detail": "no grant"})
                return super().txn(body)

        f = Denied(scope_aggregate=True)
        r = Db(f).insert_many(ROOTS, items(4), chunk=100, concurrency=2)
        self.assertEqual([i.inserted for i in r.items], [True, True, False, True])
        self.assertIsInstance(r.items[2].error, ForbiddenError)

    def test_the_async_insert_many_sends_a_chunk_of_roots_by_root_too(self) -> None:
        import asyncio

        from oliviadb.aio import AsyncDb

        class AConn:
            def __init__(self) -> None:
                self.sizes: list[int] = []

            async def txn(self, body: Any) -> tuple[int, Any]:
                self.sizes.append(len(body["ops"]))
                if len({"/".join(o["path"].split("/")[:2]) for o in body["ops"]}) > 1:
                    raise ForbiddenError(403, {"type": "forbidden", "detail": "two roots"})
                return 200, {}

        async def run() -> tuple[Any, list[int]]:
            adb = AsyncDb(Fake())
            adb._aconn = AConn()  # type: ignore[assignment]
            out = await adb.insert_many(ROOTS, items(3), chunk=100)
            return out, adb._aconn.sizes  # type: ignore[attr-defined]

        out, sizes = asyncio.run(run())
        self.assertEqual(sizes, [3, 1, 1, 1])
        self.assertTrue(out.all_inserted)

    def test_a_chunk_above_the_transaction_bound_is_halved_after_a_413(self) -> None:
        # Issue 269: a chunk above `txn scope ... max N records` is refused (413 `txn-too-large`,
        # nothing applied): it is sent again in halves instead of failing every node.
        class Bounded(Fake):
            def txn(self, body: Any) -> tuple[int, Any]:
                if len(body["ops"]) > 3:
                    self.txns.append(body)
                    raise OliviaDbError.of(413, {"type": "https://olivia-db.com/problems/txn-too-large", "detail": "x"})
                return super().txn(body)

        f = Bounded()
        r = Db(f).insert_many(COLL, items(10), chunk=100)
        self.assertEqual([len(t["ops"]) for t in f.txns], [10, 5, 3, 2, 5, 3, 2])
        self.assertTrue(r.all_inserted)
        self.assertEqual(r.inserted, 10)

        # One node that is still too large is a failed outcome, not a loop; a plain 413 is not halved.
        class Never(Fake):
            def txn(self, body: Any) -> tuple[int, Any]:
                self.txns.append(body)
                raise OliviaDbError.of(413, {"type": self.kind, "detail": "x"})

        for kind, sent in (("txn-too-large", [4, 2, 1]), ("payload-too-large", [4])):
            n = Never()
            n.kind = kind  # type: ignore[attr-defined]
            r = Db(n).insert_many(COLL, items(4), chunk=100)
            self.assertEqual([len(t["ops"]) for t in n.txns], sent)
            self.assertEqual(r.inserted, 0)
            self.assertIsInstance(r.items[0].error, OliviaDbError)

    def test_a_chunk_above_the_request_size_limit_is_halved_after_a_413(self) -> None:
        # Issue 1122: the server limits a request body to 1 MiB (413 `body-too-large`, nothing
        # applied). 20 nodes of 90 KB are 1.8 MB: halved, all are stored.
        class Limited(Fake):
            def txn(self, body: Any) -> tuple[int, Any]:
                self.txns.append(body)
                if len(body["ops"]) * 90_000 > 1 << 20:
                    kind = "https://olivia-db.com/problems/body-too-large"
                    raise OliviaDbError.of(413, {"type": kind, "detail": "x"})
                return 200, {"results": [{"op": "insert"} for _ in body["ops"]], "version": 1}

        f = Limited()
        r = Db(f).insert_many(COLL, items(20), chunk=100)
        self.assertEqual([len(t["ops"]) for t in f.txns], [20, 10, 10])
        self.assertEqual(r.inserted, 20)

    def test_in_order_the_first_failed_chunk_stops_the_rest(self) -> None:
        f = Fake(fail_chunk=1)
        r = Db(f).insert_many(COLL, items(25), chunk=10)
        self.assertEqual(len(f.txns), 2)
        self.assertEqual(r.inserted, 10)
        self.assertIsInstance(r.items[10].error, OliviaDbError)
        self.assertTrue(r.items[10].sent)
        self.assertFalse(r.items[20].sent)
        self.assertIsNone(r.items[20].error)

    def test_concurrently_every_chunk_is_attempted_and_chunks_overlap(self) -> None:
        f = Fake(fail_chunk=1)
        r = Db(f).insert_many(COLL, items(40), chunk=10, concurrency=4)
        self.assertEqual(len(f.txns), 4)
        self.assertEqual(r.inserted, 30)
        self.assertGreater(f.peak, 1)

    def test_no_items_is_no_request(self) -> None:
        f = Fake()
        self.assertEqual(Db(f).insert_many(COLL, []).items, [])
        self.assertEqual(f.txns, [])


if __name__ == "__main__":
    unittest.main()
