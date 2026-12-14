# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#117: ``insert_many`` sends chunks of inserts, one transaction (``POST
/v1/txn``) each, and tells the outcome of every node."""

from __future__ import annotations

import os
import sys
import threading
import unittest
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbError, OutcomeUnknownError
from oliviadb.dsl import Db, Path
from test_put import SHELF, NewShelf, Shelves


class Fake:
    def __init__(self, fail_chunk: int | None = None) -> None:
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
        with self.lock:
            self.live -= 1
        if self.fail_chunk is not None and body["ops"][0]["path"] == f"Shelf/k{self.fail_chunk * 10}":
            raise OutcomeUnknownError(504, {"type": "outcome-unknown", "detail": "no answer", "retryable": False})
        return 200, {"version": 5 + n, "results": [{"op": "insert"} for _ in body["ops"]]}


def items(n: int) -> list[NewShelf]:
    return [NewShelf(id=f"k{i}", count=i) for i in range(n)]


COLL = Shelves(Path.root("Shelf"), SHELF)


class InsertManyTest(unittest.TestCase):
    def test_chunks_are_one_transaction_each_and_every_node_has_an_outcome(self) -> None:
        f = Fake()
        r = Db(f).insert_many(COLL, items(25), chunk=10)
        self.assertEqual([len(t["ops"]) for t in f.txns], [10, 10, 5])
        self.assertEqual(f.txns[0]["ops"][3], {"op": "insert", "path": "Shelf/k3", "fields": {"count": 3}})
        self.assertTrue(r.all_inserted)
        self.assertEqual(r.inserted, 25)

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
