# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#105: typed requests are coroutines on the event loop, not worker threads.
1000 concurrent typed calls (each several requests) run against the live server over the asyncio
native client while the loop's default executor refuses every job and the number of threads of the
process does not grow: a request that used ``asyncio.to_thread`` would fail the test. The expected
values follow from what each task writes. Needs OLIVIADB_NATIVE_ADDR (skipped without it; a
failure under OLIVIADB_REQUIRE_SERVER=1)."""

from __future__ import annotations

import asyncio
import os
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.aio import AsyncDb
from oliviadb.dsl import (
    F,
    Gettable,
    Insertable,
    Listable,
    ModelType,
    Patch,
    Path,
    Puttable,
    Updatable,
    c_int,
    c_str,
)
from oliviadb.native_async import AsyncNativeClient

ADDR = os.environ.get("OLIVIADB_NATIVE_ADDR")


@dataclass(frozen=True, kw_only=True)
class Shelf:
    id: str
    label: str
    count: int
    path: str | None = None


@dataclass(frozen=True, kw_only=True)
class NewShelf:
    id: str
    label: str
    count: int


def shelf_type(layout: str) -> ModelType[Shelf]:
    """The `sdk` schema of tools/test-server.sh: Shelf [id] 1 label 2 count, whose layout id the
    server says (a model of another layout would be adapted by the descriptors)."""
    return ModelType(
        tpath="Shelf",
        layout=layout,
        cls=Shelf,
        numbered=(),
        key={"id": F("id", c_str)},
        twin=False,
        fields={"label": F("label", c_str), "count": F("count", c_int)},
        children={},
        decl={"label": F("label", c_str), "count": F("count", c_int)},
        writable=("label", "count"),
    )


class Shelves(Insertable[Shelf, NewShelf], Puttable[Shelf, NewShelf], Listable[Shelf, NewShelf]):
    grant_limit = 100


class NoThreads(ThreadPoolExecutor):
    def submit(self, *a: Any, **k: Any) -> Any:
        raise AssertionError("a typed async call used a thread of the executor")


class LoadTest(unittest.IsolatedAsyncioTestCase):
    async def test_1000_concurrent_typed_calls_use_no_thread(self) -> None:
        if not ADDR:
            self.assertNotEqual(os.environ.get("OLIVIADB_REQUIRE_SERVER"), "1", "OLIVIADB_NATIVE_ADDR is not set")
            self.skipTest("OLIVIADB_NATIVE_ADDR not set")
        host, _, port = ADDR.rpartition(":")
        key = os.environ["OLIVIADB_API_KEY"]
        if os.environ.get("OLIVIADB_NATIVE_TLS") == "1":
            client = await AsyncNativeClient.connect_tls(
                host, int(port), "token", key, ca_file=os.environ.get("OLIVIADB_CA_FILE")
            )
        else:
            client = await AsyncNativeClient.connect_tcp(host, int(port), "token", key)
        tag = f"p{os.getpid() % 100000}"
        async with client:
            await client.write("POST", f"Shelf/{tag}layout", {"fields": {"label": "l", "count": 0}})
            SHELF = shelf_type((await client.get(f"Shelf/{tag}layout")).to_json(False)["layout"])
            coll = Shelves(Path.root("Shelf"), SHELF)
            adb = AsyncDb.native(client)
            asyncio.get_running_loop().set_default_executor(NoThreads())
            threads = threading.active_count()

            async def one(i: int) -> None:
                id_ = f"{tag}a{i:03d}"
                node = Path.root("Shelf").key(id_)
                await adb.insert(coll, NewShelf(id=id_, label=f"n{i}", count=1))
                await adb.update(Updatable(node, SHELF), Patch(set={"count": 2}))
                s = await adb.get(Gettable(node, SHELF))
                self.assertEqual((s.label, s.count), (f"n{i}", 2))
                w = await adb.put(coll, NewShelf(id=id_, label="P", count=3))
                self.assertEqual(w.op, "update")
                async with adb.txn() as t:
                    s2, v = await t.get_async(Gettable(node, SHELF))
                    self.assertEqual(s2.count, 3)
                    t.unchanged_since(Gettable(node, SHELF), v)
                    t.update(Updatable(node, SHELF), Patch(set={"count": 4}))
                self.assertEqual((await adb.get(Gettable(node, SHELF))).count, 4)
                with self.assertRaises(Exception) as cm:
                    await adb.get(Gettable(Path.root("Shelf").key(id_ + "x"), SHELF))
                self.assertEqual(getattr(cm.exception, "status", None), 404)

            await asyncio.wait_for(asyncio.gather(*(one(i) for i in range(1000))), 120)
            seen = [n async for n in adb.list_all(coll, limit=100)]
            self.assertGreaterEqual(len([n for n in seen if n.id.startswith(tag)]), 1000)
            out = await adb.insert_many(
                coll, [NewShelf(id=f"{tag}m{i:03d}", label="m", count=1) for i in range(40)], chunk=4, concurrency=5
            )
            self.assertTrue(out.all_inserted)
            self.assertLessEqual(threading.active_count(), threads, "no thread was started")


if __name__ == "__main__":
    unittest.main()
