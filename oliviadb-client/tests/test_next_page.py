# SPDX-License-Identifier: Apache-2.0
"""``db.next(page)`` / ``Page.following()`` (OliviaDB/oliviadb#104): the page after one, the same listing
after its ``next``, at the first page's version; None after the last."""

from __future__ import annotations

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.dsl import Db, Page, Path
from test_typed_grants import NODE, SHELF, FakeNative, Rows, Shelves

COLL = Shelves(Path.root("Shelf"), SHELF)


class NextPageTest(unittest.TestCase):
    def test_next_reads_the_following_page_at_the_pages_version_and_ends_after_the_last(self) -> None:
        n = FakeNative()
        answers = [
            {"nodes": [NODE], "next": "a", "version": 7},
            {"nodes": [NODE, NODE], "next": "b", "version": 9},
            {"nodes": [NODE], "version": 9},
        ]

        def get(path: str, params: Any) -> Rows:
            n.gets.append((path, dict(params)))
            return Rows(answers[len(n.gets) - 1])

        n.get = get  # type: ignore[method-assign]
        db = Db(n)
        p1 = db.list(COLL, limit=2)
        p2 = db.next(p1)
        assert p2 is not None
        p3 = p2.following()
        assert p3 is not None
        self.assertEqual([len(p.nodes) for p in (p1, p2, p3)], [1, 2, 1])
        self.assertEqual((n.gets[1][1]["after"], n.gets[1][1]["as_of"], n.gets[1][1]["limit"]), ("a", "7", "2"))
        # The snapshot of the first page is kept for every later one.
        self.assertEqual(n.gets[2][1]["as_of"], "7")
        self.assertIsNone(db.next(p3))
        self.assertEqual(len(n.gets), 3, "the last page needs no request")

    def test_a_page_built_by_hand_cannot_continue(self) -> None:
        with self.assertRaisesRegex(ValueError, "not read by a listing"):
            Page([], "a", 1).following()
        self.assertIsNone(Page([], None, 1).following())


if __name__ == "__main__":
    unittest.main()
