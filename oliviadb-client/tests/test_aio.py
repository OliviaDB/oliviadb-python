# SPDX-License-Identifier: Apache-2.0
"""``oliviadb.aio`` (OliviaDB/oliviadb#105, #104): the typed ``Db`` for asyncio, with fakes of the native client."""

from __future__ import annotations

import asyncio
import os
import sys
import threading
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.aio import AsyncDb
from oliviadb.dsl import Insertable, Path, Txn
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
        # Ordering, not time: the request waits (in its worker thread) until the event loop has
        # run a task of its own. A blocked loop never sets the flag, and the wait times out.
        n = FakeNative()
        loop_ran = threading.Event()
        saw_loop_run: list[bool] = []

        def slow(path: str, params: Any) -> Rows:
            saw_loop_run.append(loop_ran.wait(timeout=30))
            return Rows({"nodes": [NODE], "version": 7})

        n.get = slow  # type: ignore[method-assign]

        async def other_task() -> None:
            await asyncio.sleep(0)
            loop_ran.set()

        t = asyncio.create_task(other_task())
        page = await AsyncDb(n).list(COLL)
        await t
        self.assertEqual(len(page.nodes), 1)
        self.assertEqual(saw_loop_run, [True], "the loop ran while the request waited")

    async def test_requests_run_at_the_same_time(self) -> None:
        # Concurrency, not time: five requests meet at a barrier, which only opens when all five
        # are inside the call at once.
        n = FakeNative()
        barrier = threading.Barrier(5, timeout=30)

        def slow(path: str, params: Any) -> Rows:
            barrier.wait()
            return Rows({"nodes": [NODE], "version": 7})

        n.get = slow  # type: ignore[method-assign]
        adb = AsyncDb(n)
        pages = await asyncio.gather(*(adb.list(COLL) for _ in range(5)))
        self.assertEqual(len(pages), 5)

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

    async def test_a_lambda_returning_a_coroutine_commits_nothing_and_is_refused(self) -> None:
        # OliviaDB/oliviadb#347: it was taken for a plain function, the coroutine never ran and
        # {"ops": []} was committed.
        n = FakeNative()
        adb = AsyncDb(n)
        coll: Insertable[Any, Any] = Insertable(Path.root("Shelf"), SHELF)

        async def post(t: Txn) -> None:
            t.insert(coll, SHELF.cls(id="b", count=1))

        with self.assertRaisesRegex(TypeError, "awaitable"):
            await adb.run_txn(lambda t: post(t))
        self.assertEqual(n.txns, [], "nothing was committed")
        # The async def itself is run and awaited.
        await adb.run_txn(post)
        self.assertEqual(len(n.txns[0]["ops"]), 1)

    async def test_run_txn_retries_are_configuration_read_at_each_call_and_attempt_is_exposed(self) -> None:
        # OliviaDB/oliviadb#351: AsyncDb copied TXN_RETRIES at import; Db read it at the call.
        import oliviadb.dsl as dsl
        from oliviadb import OliviaDbError

        class Conflict(FakeNative):
            def txn(self, body: Any) -> tuple[int, Any]:
                self.txns.append(body)
                raise OliviaDbError(412, {"title": "precondition failed"})

        n = Conflict()
        adb = AsyncDb(n)
        seen: list[int] = []

        async def f(t: Txn) -> None:
            seen.append(t.attempt)
            t.ops.append({"op": "unchanged", "path": "/Note/a", "since": t.attempt})  # read afresh each run

        old = dsl.TXN_RETRIES
        dsl.TXN_RETRIES = 0
        try:
            with self.assertRaises(OliviaDbError):
                await adb.run_txn(f)
            self.assertEqual(seen, [1])
            seen.clear()
            with self.assertRaises(OliviaDbError):
                await adb.run_txn(f, retries=2)
            self.assertEqual(seen, [1, 2, 3])
        finally:
            dsl.TXN_RETRIES = old

    async def test_a_version_the_caller_gave_is_not_sent_again(self) -> None:
        """OliviaDB/oliviadb#262: a function that builds the refused request again (its
        ``unchanged_since`` version is the caller's) does not send it again: one request, not four."""
        from oliviadb import OliviaDbError

        class Conflict(FakeNative):
            def txn(self, body: Any) -> tuple[int, Any]:
                self.txns.append(body)
                raise OliviaDbError(412, {"title": "precondition failed"})

        n = Conflict()
        adb = AsyncDb(n)

        async def f(t: Txn) -> None:
            t.ops.append({"op": "unchanged", "path": "/Note/a", "since": 5})

        with self.assertRaises(OliviaDbError):
            await adb.run_txn(f)
        self.assertEqual(len(n.txns), 1)
        n.txns.clear()
        with self.assertRaises(OliviaDbError):
            await adb.run_txn(lambda t: t.ops.append({"op": "unchanged", "path": "/Note/a", "since": 5}))
        self.assertEqual(len(n.txns), 1)

    async def test_a_blocking_read_on_the_event_loop_thread_is_refused_and_does_not_hang(self) -> None:
        # OliviaDB/oliviadb#347: SyncBridge waited for a task of the loop it was running on.
        from oliviadb.native_async import SyncBridge

        class Client:
            async def get(self, path: str, params: Any = None) -> Any:
                return Rows({"nodes": [], "version": 1})

        bridge = SyncBridge(Client(), asyncio.get_running_loop())  # type: ignore[arg-type]
        with self.assertRaisesRegex(RuntimeError, "event loop"):
            bridge.get("Shelf")
        # From another thread it works.
        page = await asyncio.to_thread(bridge.get, "Shelf")
        self.assertEqual(page.version, 7)


if __name__ == "__main__":
    unittest.main()
