# SPDX-License-Identifier: Apache-2.0
"""``oliviadb.v2.AsyncDb`` (spec ``sdk-dsl.md`` 7, OliviaDB/oliviadb#354): the names and results of ``v2.Db``,
awaited, and what a cancelled call leaves behind."""

from __future__ import annotations

import asyncio
import inspect
import os
import sys
import threading
import unittest
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient, v2
from oliviadb.native_async import AsyncNativeClient
from test_insert_many import SCHEMA, AccountKey, CustomerKey, Draft, Name


@dataclass(frozen=True)
class Account:
    balance: int

    @classmethod
    def from_wire(cls, node: Mapping[str, Any]) -> Account:
        return cls(int(node["fields"]["balance"]))


@dataclass(frozen=True)
class Patch:
    balance: int

    def to_fields(self) -> dict[str, Any]:
        return {"balance": self.balance}


class Names(unittest.TestCase):
    def test_every_method_of_db_is_on_the_async_handle(self) -> None:
        public = {n for n in vars(v2.Db) if not n.startswith("_")}
        self.assertEqual({n for n in vars(v2.AsyncDb) if not n.startswith("_")}, public)
        for name in public - {"all"}:
            self.assertTrue(inspect.iscoroutinefunction(getattr(v2.AsyncDb, name)), name)


class Held:
    """A client whose transactions are done by the server and answered only after ``release``."""

    def __init__(self, client: OliviaDbClient) -> None:
        self.done, self.release, self.sent = threading.Event(), threading.Event(), 0
        real = client._request

        def request(method: str, path: str, *a: Any, **k: Any) -> Any:
            out = real(method, path, *a, **k)
            if path == "/v1/txn":
                self.sent += 1
                self.done.set()
                self.release.wait(30)
            return out

        client._request = request  # type: ignore[method-assign]


class Live(unittest.TestCase):
    server: Server

    @classmethod
    def setUpClass(cls) -> None:
        import socket

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.port = s.getsockname()[1]
        grant = "  insert Customer/{id}/Entry\n"
        schema = SCHEMA.replace(grant, grant + "  update Customer/{id}/Account/{no}\n")
        cls.server = Server(schema, extra={"native_listen": f"127.0.0.1:{cls.port}"})
        cls.addClassCleanup(cls.server.close)

    def client(self) -> OliviaDbClient:
        client = OliviaDbClient(self.server.url, api_key="k-rw")
        self.addCleanup(client.close)
        return client

    def scenario(self, db: v2.AsyncDb, root: str) -> Any:
        async def run() -> None:
            c, a = CustomerKey(root), AccountKey("a")
            await db.insert(Name("n"), c)
            await db.insert(Draft(1), c, a)
            self.assertEqual((await db.get_versioned(Account, c, a)).model, Account(1))

            async def add(t: v2.Txn) -> None:
                v = await t.read_async(Account, c, a)
                if t.attempt == 1:
                    await db.update(Patch(10), c, a)  # another writer: the first run is refused
                t.update(Patch(v.model.balance + 1), c, a)

            await db.run_txn(add)
            self.assertEqual(await db.get(Account, c, a), Account(11))

            async def checked(t: v2.Txn) -> None:
                await t.update_checked_async(Account, lambda m: Patch(m.balance + 1), c, a)

            await db.transaction(checked)

            def plain(t: v2.Txn) -> None:
                t.update_checked(Account, lambda m: Patch(m.balance + 1), c, a)

            await db.transaction(plain)
            self.assertEqual(await db.get(Account, c, a), Account(13))
            rows = [(Draft(n), c, AccountKey(f"b{n}")) for n in range(5)]
            self.assertTrue((await db.insert_many(rows, chunk=2, idempotency_key=f"{root}-many")).all_inserted)

        return run()

    def test_over_http(self) -> None:
        async def main() -> None:
            await self.scenario(v2.AsyncDb(self.client()), "H1")

        asyncio.run(main())

    def test_over_the_asyncio_native_client(self) -> None:
        async def main() -> None:
            async with await AsyncNativeClient.connect_tcp("127.0.0.1", self.port, "token", "k-rw") as native:
                await self.scenario(v2.AsyncDb(native), "N1")

        asyncio.run(main())

    def test_a_cancelled_commit_has_an_unknown_outcome(self) -> None:
        client = self.client()
        other = v2.Db(self.client())
        other.insert(Name("n"), CustomerKey("X1"))
        held = Held(client)

        async def main() -> None:
            db = v2.AsyncDb(client)
            task = asyncio.create_task(db.insert(Draft(1), CustomerKey("X1"), AccountKey("a"), idempotency_key="x1"))
            await asyncio.to_thread(held.done.wait, 30)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            held.release.set()

        asyncio.run(main())
        # It was committed: the key tells.
        self.assertIsNotNone(other.txn_result("x1"))

    def test_a_cancelled_load_sends_no_further_transaction(self) -> None:
        client = self.client()
        other = v2.Db(self.client())
        other.insert(Name("n"), CustomerKey("X2"))
        held = Held(client)
        rows = [(Draft(n), CustomerKey("X2"), AccountKey(f"a{n}")) for n in range(6)]

        async def main() -> None:
            task = asyncio.create_task(v2.AsyncDb(client).insert_many(rows, chunk=2))
            await asyncio.to_thread(held.done.wait, 30)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            held.release.set()

        asyncio.run(main())  # the loop's end waits for the worker thread
        self.assertEqual(held.sent, 1)

    def test_the_blocking_handle_refuses_an_async_build(self) -> None:
        async def build(t: v2.Txn) -> None:
            pass

        db = v2.Db(self.client())
        for call in (db.transaction, db.run_txn):
            with self.assertRaises(TypeError):
                call(build)


if __name__ == "__main__":
    unittest.main()
