# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#252 and #266: a listing of more than one page, and the count and aggregates over
one, on a profile without ``as_of allowed``. The server answers 403 for the ``as_of`` that a
continuation pins to the first page's version; the walk goes on without it (as the Java client does),
and ``snapshot=False`` never sends it."""

from __future__ import annotations

import asyncio
import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import ForbiddenError
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Path
from test_typed_grants import NODE, SHELF, FakeNative, Rows, Shelves

COLL = Shelves(Path.root("Shelf"), SHELF)
REFUSED = {
    "type": "forbidden",
    "detail": "profile app does not allow reads as of a time (consistency strong, as_of allowed)",
}
PAGES = [
    {"nodes": [NODE], "next": "a", "version": 7},
    {"nodes": [NODE, NODE], "next": "b", "version": 9},
    {"nodes": [NODE], "version": 11},
]


def plain_profile(allowed: bool = False) -> FakeNative:
    """A node whose profile refuses ``as_of`` (403), listing three pages by cursor."""
    n = FakeNative()

    def get(path: str, params: Any) -> Rows:
        p = dict(params)
        n.gets.append((path, p))
        if "as_of" in p and not allowed:
            raise ForbiddenError(403, dict(REFUSED))
        cursor = p.get("after")
        return Rows(PAGES[{None: 0, "a": 1, "b": 2}[cursor]])

    n.get = get  # type: ignore[method-assign]
    return n


class AsOfPagingTest(unittest.TestCase):
    def test_list_all_goes_on_without_as_of_after_the_first_403(self) -> None:
        n = plain_profile()
        got = list(Db(n).list_all(COLL, limit=2))
        self.assertEqual(len(got), 4)
        asked = [(p.get("after"), p.get("as_of")) for _, p in n.gets]
        # page 2 was tried at the first page's version, refused, read again without; page 3 is not pinned.
        self.assertEqual(asked, [(None, None), ("a", "7"), ("a", None), ("b", None)])

    def test_following_does_the_same(self) -> None:
        n = plain_profile()
        db = Db(n)
        p1 = db.list(COLL, limit=2)
        p2 = p1.following()
        assert p2 is not None
        p3 = p2.following()
        assert p3 is not None
        self.assertEqual((len(p2.nodes), len(p3.nodes)), (2, 1))
        self.assertIsNone(p3.following())

    def test_snapshot_false_never_sends_as_of(self) -> None:
        n = plain_profile()
        self.assertEqual(len(list(Db(n).list_all(COLL, snapshot=False))), 4)
        self.assertTrue(all("as_of" not in p for _, p in n.gets))
        self.assertEqual(len(n.gets), 3)

    def test_a_profile_that_allows_as_of_keeps_the_snapshot(self) -> None:
        n = plain_profile(allowed=True)
        self.assertEqual(len(list(Db(n).list_all(COLL))), 4)
        self.assertEqual([p.get("as_of") for _, p in n.gets], [None, "7", "7"])

    def test_an_as_of_the_caller_gave_is_not_dropped(self) -> None:
        n = plain_profile()
        with self.assertRaises(ForbiddenError):
            list(Db(n).list_all(COLL, as_of=5))

    def test_another_403_is_not_swallowed(self) -> None:
        n = plain_profile()

        def get(path: str, params: Any) -> Rows:
            n.gets.append((path, dict(params)))
            if params.get("after") == "a":
                raise ForbiddenError(403, {"type": "forbidden", "detail": "no grant"})
            return Rows(PAGES[0])

        n.get = get  # type: ignore[method-assign]
        with self.assertRaisesRegex(ForbiddenError, "no grant"):
            list(Db(n).list_all(COLL))

    def test_async_list_all_goes_on_too(self) -> None:
        n = plain_profile()

        async def run() -> list[Any]:
            return [x async for x in AsyncDb(n).list_all(COLL, limit=2)]

        self.assertEqual(len(asyncio.run(run())), 4)
        self.assertEqual(len(n.gets), 4)

    def test_count_goes_on_without_as_of(self) -> None:
        n = FakeNative()
        seen: list[dict[str, str]] = []
        answers = [{"count": 2, "next": "a", "version": 7}, {"count": 3, "version": 9}]

        def json(kind: int, name: str, params: Any, body: Any) -> tuple[int, Any]:
            seen.append(dict(params))
            if "as_of" in params:
                raise ForbiddenError(403, dict(REFUSED))
            return 200, answers[0 if "after" not in params else 1]

        n._json = json  # type: ignore[attr-defined]
        self.assertEqual(Db(n).count(COLL), 5)
        self.assertEqual([("after" in p, "as_of" in p) for p in seen], [(False, False), (True, True), (True, False)])


if __name__ == "__main__":
    unittest.main()
