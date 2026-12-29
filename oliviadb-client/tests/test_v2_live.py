# SPDX-License-Identifier: Apache-2.0
"""The version 2 handle against a server this test starts (``OLIVIADB_SERVER_BIN``); skipped without it. Every SDK
runs the same scenarios against the same schema (``tests/fixtures/v2.olv``). Expected answers are those of spec
native-protocol.md 4.10 and 4.11."""

from __future__ import annotations

import asyncio
import datetime as dt
import enum
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import (
    ConditionFailedError,
    IdempotencyConflictError,
    InvalidRequestError,
    OliviaDbClient,
    OliviaDbError,
    StaleRecordError,
    v2,
)
from oliviadb.aio import AsyncDb
from oliviadb.dsl import CollPath, Db, F, ModelType, Path, SumField, Watchable, c_int, c_str, month
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient

BIN = os.environ.get("OLIVIADB_SERVER_BIN", "")
SCHEMA = os.path.join(os.path.dirname(__file__), "fixtures", "v2.olv")


@dataclass(frozen=True)
class Shelf:
    TPATH = "Shelf"
    id: str

    def to_wire(self) -> dict[str, Any]:
        return {"id": self.id}


@dataclass(frozen=True)
class Draft:
    label: str | None = None
    count: int | None = None
    opened: str | None = None

    def to_fields(self) -> dict[str, Any]:
        values = (("label", self.label), ("count", self.count), ("opened", self.opened))
        return {k: v for k, v in values if v is not None}


@dataclass(frozen=True)
class Mark:
    TPATH = "Shelf/Mark"
    id: str

    def to_wire(self) -> dict[str, Any]:
        return {"id": self.id}


class Node:
    @staticmethod
    def from_wire(node: Mapping[str, Any]) -> tuple[str, int]:
        return node["fields"]["label"], int(node["fields"]["count"])


class Op(enum.Enum):
    POST = 1


@dataclass(frozen=True)
class Nick:
    nick: str

    def to_fields(self) -> dict[str, Any]:
        return {"label": "l", "count": 1, "nick": self.nick}


class Label:
    @staticmethod
    def from_wire(n: Any) -> str:
        return str(n["fields"]["label"])


@unittest.skipUnless(BIN, "OLIVIADB_SERVER_BIN is not set")
class V2Live(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="oliviadb-v2-live-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        shutil.copy(SCHEMA, os.path.join(self.dir, "v2.olv"))
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.native_port = s.getsockname()[1]
        config = {
            "listen": f"127.0.0.1:{port}",
            "native_listen": f"127.0.0.1:{self.native_port}",
            # A stream paused for half a second is ended (``stream-paused``), so a scenario meets it.
            "native_limits": {"credit_timeout_ms": 500},
            "dir": "data",
            "schema": "v2.olv",
            "api_keys": [
                # SHA-256 of "sdk-key"
                {
                    "sha256": "cc677751b8441e282621773a9be4622b11cd5bcffce54caabdd19f60e07d556c",
                    "tenant": "sdk",
                    "principal": "sdk-agent",
                    "scopes": ["read", "write"],
                }
            ],
        }
        with open(os.path.join(self.dir, "config.json"), "w") as f:
            json.dump(config, f)
        self.port = port
        self.proc: subprocess.Popen[bytes] | None = None
        self.addCleanup(self._stop)
        self._start()
        client = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="sdk-key")
        self.addCleanup(client.close)
        self.client = client
        self.db = v2.Db(client)

    def _start(self) -> None:
        self.proc = subprocess.Popen(
            [BIN, "--config", "config.json"], cwd=self.dir, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        deadline = time.monotonic() + 60
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), 1).close()
                return
            except OSError:
                self.assertLess(time.monotonic(), deadline, "the server did not listen")
                time.sleep(0.05)

    def _stop(self) -> None:
        if self.proc is not None:
            self.proc.kill()
            self.proc.wait()
            self.proc = None

    def test_read_guards_the_node_and_not_what_is_under_it(self) -> None:
        """Spec ``sdk-dsl.md`` 3: a child added after ``read`` does not refuse the commit;
        ``unchanged_since_aggregate`` does."""
        db, k = self.db, Shelf("s9")
        db.transaction(lambda t: t.insert(Draft("a", 1), k))

        def under(mark: str) -> None:
            db.transaction(lambda t: t.insert(Draft(label="m"), k, Mark(mark)))

        def read(t: v2.Txn) -> None:
            t.read(Node, k)
            under("m1")

        db.transaction(read)

        def aggregate(t: v2.Txn) -> None:
            v = t.peek(Node, k)
            t.unchanged_since_aggregate(k, version=v.version)
            under("m2")

        with self.assertRaises(StaleRecordError):
            db.transaction(aggregate)

    def test_a_refused_condition_is_the_condition_that_was_given(self) -> None:
        """Scenario "conditions" (OliviaDB/oliviadb#321)."""
        db, k = self.db, Shelf("s1")
        first = db.transaction(lambda t: t.insert(Draft("a", 1), k)).version

        opened = v2.Condition({"label": "zzz"}, "open")
        other = v2.Condition({"label": "a"}, "other")
        with self.assertRaises(ConditionFailedError) as r:
            db.update(Draft(count=2), k, where=[other, opened])
        e = r.exception
        self.assertEqual((e.failed(opened), e.failed(other)), (True, False))
        self.assertEqual((e.condition_name, e.phase), ("open", "where"))

        # a condition with no name is found the same way; ``after`` is checked on the written values
        small = v2.Condition({"count": {"le": 5}})
        with self.assertRaises(ConditionFailedError) as r:
            db.update(Draft(count=9), k, after=[small])
        self.assertTrue(r.exception.failed(small))
        self.assertEqual(r.exception.phase, "after")
        self.assertEqual(db.get(Node, k), ("a", 1), "a refused write changes nothing")

        # if_version: the node changed since ``first``
        db.update(Draft(count=2), k)
        with self.assertRaises(StaleRecordError):
            db.update(Draft(count=3), k, if_version=first)

    def test_a_repeated_key_answers_the_stored_result(self) -> None:
        """Scenario "keys" (OliviaDB/oliviadb#322)."""
        key = v2.idempotency_key(Op.POST, "r1")
        self.assertEqual(key, "post:r1")

        def send(label: str) -> v2.Written:
            return self.db.transaction(lambda t: t.insert(Draft(label, 1), Shelf("s2")), idempotency_key=key)

        a = send("a")
        self.assertIs(a.replayed, False)
        b = send("a")
        self.assertEqual((b.replayed, str(b.version)), (True, str(a.version)))
        with self.assertRaises(IdempotencyConflictError):
            send("b")

    def test_a_read_as_of_a_version_or_a_moment_shows_the_state_then(self) -> None:
        """Scenario "as_of" (OliviaDB/oliviadb#325; spec native-protocol.md 4.10)."""
        db, k = self.db, Shelf("s3")
        v1 = db.transaction(lambda t: t.insert(Draft("a", 1), k)).version
        # a moment after the first commit and before the second: the server's clock is this machine's
        time.sleep(0.02)
        between = dt.datetime.now(dt.timezone.utc)
        time.sleep(0.02)
        db.update(Draft(count=2), k)
        self.assertEqual(db.get_as_of(Node, v1, k)[1], 1)
        self.assertEqual(db.get_as_of(Node, between, k)[1], 1)
        self.assertEqual(db.get_as_of(Node, dt.datetime.now(dt.timezone.utc), k)[1], 2, "as of now: the newest")
        self.assertEqual(db.get(Node, k)[1], 2)

    def test_a_listing_is_grouped_by_fields_and_dates_in_one_walk(self) -> None:
        """Scenario "group_by" (OliviaDB/oliviadb#324; spec native-protocol.md 4.6 and 4.7)."""
        rows = (
            ("g1", "a", 1, "2026-01-10"),
            ("g2", "a", 2, "2026-01-20"),
            ("g3", "b", 4, "2026-02-01"),
            ("g4", "b", 8, "2026-03-01"),
        )
        for key, label, n, opened in rows:
            self.db.transaction(lambda t: t.insert(Draft(label, n, opened), Shelf(key)))  # noqa: B023

        fields = {"label": F("label", c_str), "count": F("count", c_int)}
        model: ModelType[Any] = ModelType(
            tpath="Shelf",
            layout="sha256:00",
            cls=Node,
            numbered=(),
            key={"id": F("id", c_str)},
            twin=False,
            fields=fields,
            children={},
            decl=fields,
            writable=(),
        )
        coll: CollPath[Any, Any] = CollPath(Path.root("Shelf"), model)
        count: SumField[Any, int] = SumField("count", c_int)
        opened_field: SumField[Any, str] = SumField("opened", c_str)
        db = Db(self.client)

        def show(groups: Any, key: str) -> list[tuple[Any, int, Any]]:
            return [(g.key[key], g.count, g.sum) for g in groups]

        by_label = [("a", 2, 3), ("b", 2, 12)]
        self.assertEqual(show(db.group_by(coll, "label", sum=count), "label"), by_label)
        # a page of one node: the groups of the pages are merged
        self.assertEqual(show(db.group_by(coll, "label", sum=count, limit=1), "label"), by_label)
        self.assertEqual(
            show(db.group_by(coll, month(opened_field), sum=count), "month(opened)"),
            [("2026-01-01", 2, 3), ("2026-02-01", 1, 4), ("2026-03-01", 1, 8)],
        )
        # two comparisons of one field are a range: 2 <= count < 8
        ranged = db.group_by(coll, "label", sum=count, where={"count": {"ge": 2, "lt": 8}})
        self.assertEqual(show(ranged, "label"), [("a", 1, 2), ("b", 1, 4)])

    def test_the_server_counts_a_chars_limit_in_code_points(self) -> None:
        """Scenario "chars" (OliviaDB/oliviadb#647; spec schema.md 4.17): the server takes and refuses the texts that
        ``check_limit`` takes and refuses (tests/test_v2_db.py)."""
        smile, e, thumb = "\U0001f600", "e\u0301", "\U0001f44d\U0001f3fd"
        for i, ok in enumerate((smile * 4, e + e, thumb + thumb, "abcd")):
            self.db.transaction(lambda t: t.insert(Nick(ok), Shelf(f"n{i}")))  # noqa: B023
        for bad in (smile * 5, e + e + "e", "abcde"):
            with self.subTest(bad=bad), self.assertRaises(InvalidRequestError) as c:
                self.db.transaction(lambda t: t.insert(Nick(bad), Shelf("no")))  # noqa: B023
            self.assertEqual(c.exception.field, "nick")

    def test_the_handle_reads_by_batch_index_and_search_and_writes_one_node(self) -> None:
        """Scenario "reads": batch get, lookup, text search, vector search and the single writes (spec
        native-protocol.md 4, 4.1; the operations of the network API the handle serves)."""
        db = self.db
        for key, label, n in (("r1", "red apple", 1), ("r2", "green pear", 2), ("r3", "red pear", 3)):
            db.insert(Draft(label, n), Shelf(key))
        db.update(Draft(None, 9), Shelf("r1"))

        batch = db.get_many(Node, [Shelf("r1")], [Shelf("none")], [Shelf("r2")])
        first, gone, third = batch.items
        self.assertEqual(first.value, ("red apple", 9))
        self.assertEqual(None if gone.error is None else gone.error.status, 404)
        self.assertEqual(third.path, "Shelf/r2")

        hits = db.lookup(Label, "shelf_by_label", "red pear")
        self.assertEqual([(h.path, h.root) for h in hits], [("Shelf/r3", "red pear")])
        self.assertEqual([h.value for h in db.search(Label, "Shelf", "apple", limit=5)], ["red apple"])

        # a vector index follows the writes: ask until it has applied them
        nearest: list[Any] = []
        for _ in range(200):
            time.sleep(0.05)
            try:
                nearest = db.vector_search(Label, "shelf_text", "green pear", limit=1)
            except OliviaDbError:
                continue  # not built yet
            if nearest:
                break
        self.assertEqual(nearest[0].value, "green pear")

        db.delete(Shelf("r1"))
        with self.assertRaises(OliviaDbError) as c:
            db.get(Node, Shelf("r1"))
        self.assertEqual(c.exception.status, 404)


# ---- change streams (spec sdk-dsl.md 8; OliviaDB/oliviadb#333, #354). Every SDK runs these. ----


class Shelves(Watchable[Any]):
    path = Path.root("Shelf")

    def watch_types(self) -> Mapping[str, ModelType[Any]]:
        fields = {"label": F("label", c_str), "count": F("count", c_int)}
        return {
            "Shelf": ModelType(
                tpath="Shelf",
                layout="sha256:00",
                cls=Watched,
                numbered=((1, "label", "string(40)"), (2, "count", "int32")),
                key={"id": F("id", c_str)},
                twin=False,
                fields=fields,
                children={},
                decl=fields,
                writable=(),
            )
        }


@dataclass(frozen=True)
class Watched:
    label: str = ""
    count: int = 0
    id: str = ""


def shelf_paths(a: int, b: int) -> list[str]:
    return [f"Shelf/c{i:03}" for i in range(a, b)]


def take(stream: Any, n: int, pause: float = 0.0) -> list[str]:
    out = []
    for _ in range(n):
        time.sleep(pause)
        out.append(next(stream).path)
    return out


@unittest.skipUnless(BIN, "OLIVIADB_SERVER_BIN is not set")
class V2LiveStreams(unittest.TestCase):
    """The server of the version 2 scenarios; the change streams."""

    setUp = V2Live.setUp
    _start = V2Live._start
    _stop = V2Live._stop

    def put(self, i: int) -> None:
        self.db.insert(Draft("x", i), Shelf(f"c{i:03}"))

    def native(self) -> ReconnectingNativeClient:
        port = self.native_port
        c = ReconnectingNativeClient(lambda: NativeClient.connect_tcp("127.0.0.1", port, "token", "sdk-key"))
        self.addCleanup(c.close)
        return c

    def scenario(self, client: Any) -> None:
        db = v2.Db(client)

        def open_(start: str) -> Any:
            return db.changes(Shelves(), from_=start, buffer=4, poll=0.02)

        # A write made after the call returned is on the stream; a slow reader gets each once, in order.
        stream = open_("now")
        for i in range(30):
            self.put(i)
        self.assertEqual(take(stream, 10, 0.003), shelf_paths(0, 10))
        at = stream.position
        stream.close()
        stream = open_(at)
        self.assertEqual(take(stream, 20), shelf_paths(10, 30))
        # Longer than credit_timeout_ms (500 ms) without taking: resumed by the SDK.
        for i in range(30, 40):
            self.put(i)
        self.assertEqual(take(stream, 1), shelf_paths(30, 31))
        time.sleep(1.5)
        self.assertEqual(take(stream, 9), shelf_paths(31, 40))
        # The server is restarted under the stream.
        self._stop()
        self._start()
        for i in range(40, 45):
            self.put(i)
        self.assertEqual(take(stream, 5), shelf_paths(40, 45))
        stream.close()
        # More opened and closed than a principal may hold open (8).
        for _ in range(20):
            with open_("now"):
                pass

    def test_a_change_stream_over_http_loses_nothing(self) -> None:
        self.scenario(self.client)

    def test_a_change_stream_over_the_native_protocol_loses_nothing(self) -> None:
        self.scenario(self.native())

    def test_close_ends_a_next_that_is_waiting(self) -> None:
        for client in (self.client, self.native()):
            stream = v2.Db(client).changes(Shelves(), poll=30)
            t = threading.Timer(0.3, stream.close)
            t.start()
            started = time.monotonic()
            self.assertEqual(list(stream), [])
            self.assertLess(time.monotonic() - started, 5)
            t.join()

    def test_an_async_change_stream_is_the_same_stream(self) -> None:
        async def run(adb: AsyncDb, a: int) -> None:
            async with await adb.watch_started(Shelves(), buffer=4, poll=0.02) as stream:
                for i in range(a, a + 10):
                    await asyncio.to_thread(self.put, i)
                got = [(await anext(stream)).path for _ in range(10)]
                self.assertEqual(got, shelf_paths(a, a + 10))
                self.assertIsNotNone(stream.position)
            seen = []
            async for c in adb.watch_stream(Shelves(), from_="start", buffer=4):
                seen.append(c.path)
                if len(seen) == a + 10:
                    break
            self.assertEqual(seen, shelf_paths(0, a + 10))

        async def main() -> None:
            await run(AsyncDb(Db(self.client)), 0)
            async with await AsyncNativeClient.connect_tcp("127.0.0.1", self.native_port, "token", "sdk-key") as native:
                await run(AsyncDb.native(native), 10)

        asyncio.run(main())

    def test_changes_of_the_async_handle_of_api_2(self) -> None:
        async def run(adb: v2.AsyncDb, a: int) -> None:
            async with await adb.changes(Shelves(), buffer=4, poll=0.02) as stream:
                for i in range(a, a + 10):
                    await asyncio.to_thread(self.put, i)
                self.assertEqual([(await anext(stream)).path for _ in range(10)], shelf_paths(a, a + 10))

        async def main() -> None:
            await run(v2.AsyncDb(self.client), 0)
            async with await AsyncNativeClient.connect_tcp("127.0.0.1", self.native_port, "token", "sdk-key") as native:
                await run(v2.AsyncDb(native), 10)

        asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
