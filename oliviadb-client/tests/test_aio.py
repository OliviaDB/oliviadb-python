# SPDX-License-Identifier: Apache-2.0
"""``oliviadb.aio`` (OliviaDB/oliviadb#105, #104): the typed ``Db`` for asyncio, with fakes of the native client."""

from __future__ import annotations

import asyncio
import os
import sys
import time
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.aio import AsyncDb
from oliviadb.dsl import Insertable, Path
from test_typed_grants import NODE, SHELF, FakeNative, Rows, Shelves

COLL = Shelves(Path.root("Shelf"), SHELF)


class AsyncDbTest(unittest.IsolatedAsyncioTestCase):
    async def test_async_for_reads_every_page_as_one_snapshot(self) -> None:
        n = FakeNative()
        answers = [{"nodes": [NODE], "next": "a", "version": 7}, {"nodes": [NODE, NODE], "version": 9}]

        def get(path: str, params: Any) -> Rows:
            n.gets.append((path, dict(params)))
            return Rows(answers[len(n.gets) - 1])

        n.get = get  # type: ignore[method-assign]
        got = [x async for x in AsyncDb(n).list_all(COLL, limit=1)]
        self.assertEqual(len(got), 3)
        self.assertEqual((n.gets[1][1]["as_of"], n.gets[1][1]["after"]), ("7", "a"))

    async def test_a_next_that_does_not_advance_is_an_error_in_async_for_too(self) -> None:
        n = FakeNative()
        n.get = lambda p, q: Rows({"nodes": [NODE], "next": "a", "version": 7})  # type: ignore[method-assign]
        with self.assertRaisesRegex(Exception, "did not advance"):
            [x async for x in AsyncDb(n).list_all(COLL)]

    async def test_a_slow_request_does_not_block_the_event_loop(self) -> None:
        n = FakeNative()

        def slow(path: str, params: Any) -> Rows:
            time.sleep(0.3)
            return Rows({"nodes": [NODE], "version": 7})

        n.get = slow  # type: ignore[method-assign]
        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.02)
                ticks += 1

        t = asyncio.create_task(ticker())
        page = await AsyncDb(n).list(COLL)
        t.cancel()
        self.assertEqual(len(page.nodes), 1)
        self.assertGreater(ticks, 5, "the loop ran while the request waited")

    async def test_requests_run_at_the_same_time(self) -> None:
        n = FakeNative()

        def slow(path: str, params: Any) -> Rows:
            time.sleep(0.2)
            return Rows({"nodes": [NODE], "version": 7})

        n.get = slow  # type: ignore[method-assign]
        adb = AsyncDb(n)
        t0 = time.monotonic()
        await asyncio.gather(*(adb.list(COLL) for _ in range(5)))
        self.assertLess(time.monotonic() - t0, 0.7)

    async def test_an_async_transaction_commits_at_the_end_of_the_block_and_not_when_it_raises(self) -> None:
        n = FakeNative()
        adb = AsyncDb(n)
        coll: Insertable[Any, Any] = Insertable(Path.root("Shelf"), SHELF)
        shelf = SHELF.cls(id="b", count=1) if "count" in SHELF.decl else None
        async with adb.txn() as t:
            self.assertEqual(n.txns, [], "nothing is sent inside the block")
            if shelf is not None:
                t.insert(coll, shelf)
        self.assertEqual(len(n.txns), 1)
        with self.assertRaises(ValueError):
            async with adb.txn():
                raise ValueError("x")
        self.assertEqual(len(n.txns), 1)


if __name__ == "__main__":
    unittest.main()
