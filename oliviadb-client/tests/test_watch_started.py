# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#379 at the typed level: ``Db.watch_started`` returns after the server fixed the
stream's start and says where it is (``start_position``), on both transports and in ``AsyncDb``.
Server answers are fakes written by hand from ``native-protocol.md`` 3 and 4 (HELLO option
``change_started=1``, opcode 0x18, "Starting a change stream") and the ``started`` event: the start
is fixed 0.3 s after the request, as a server that resolves ``now`` late does; a server without the
acknowledgement leaves the start ``None``."""

from __future__ import annotations

import asyncio
import http.server
import os
import socket
import sys
import threading
import time
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import OliviaDbClient
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Path, Pattern
from oliviadb.native import NativeClient
from oliviadb.native_async import AsyncNativeClient
from test_change_started import LATE, frame, read_frame, ready
from test_typed_grants import SHELF


class ShelfPattern(Pattern):
    def watch_types(self) -> dict[str, Any]:
        return {"Shelf": SHELF}


def pattern() -> Any:
    return ShelfPattern(Path.root("Shelf").level("*"))


ERASED = '{"key": "k1", "position": "p2", "op": "delete", "erased": true, "version": 5}'


class Http(unittest.TestCase):
    """Over HTTP the typed stream is a paged pull of ``GET /v1/changes`` (spec ``sdk-dsl.md`` 8): its start is the
    position of the first answer, against every server."""

    def test_the_start_is_the_first_answer_and_the_next_read_continues_there(self) -> None:
        paths: list[str] = []

        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *a: Any) -> None:
                pass

            def do_GET(self) -> None:
                paths.append(self.path)
                if len(paths) == 1:
                    time.sleep(LATE)
                    body = '{"changes": [], "position": "p1"}'
                else:
                    body = f'{{"changes": [{ERASED}], "position": "p2"}}'
                self.send_response(200)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body.encode())

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        srv.daemon_threads = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        db = Db(OliviaDbClient(f"http://127.0.0.1:{srv.server_address[1]}", api_key="k"))
        t = time.monotonic()
        with db.watch_started(pattern(), buffer=7) as w:
            self.assertGreaterEqual(time.monotonic() - t, LATE * 0.8, "returned only after the start was fixed")
            self.assertEqual(w.start_position, "p1")
            self.assertTrue(w.start_confirmed)
            c = next(w)
            self.assertEqual(c.position, "p2")
            self.assertTrue(c.erased)
            self.assertEqual(w.position, "p2")
        self.assertIn("from=now&limit=7", paths[0])
        self.assertIn("from=p1&limit=7", paths[1])


class Native(unittest.TestCase):
    def serve(self, ack: bool) -> int:
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(1)
        self.addCleanup(lst.close)

        def run() -> None:
            s, _ = lst.accept()
            read_frame(s)
            read_frame(s)
            s.sendall(ready(ack))
            _, stream, _ = read_frame(s)
            time.sleep(LATE)
            if ack:
                s.sendall(frame(0x18, stream, b"\x0242"))
            time.sleep(1)
            s.close()

        threading.Thread(target=run, daemon=True).start()
        return lst.getsockname()[1]

    def test_the_start_is_exposed(self) -> None:
        c = NativeClient.connect_tcp("127.0.0.1", self.serve(True), "token", "k")
        self.addCleanup(c.close)
        t = time.monotonic()
        w = Db(c).watch_started(pattern())
        self.assertGreaterEqual(time.monotonic() - t, LATE * 0.8)
        self.assertEqual(w.start_position, "42")
        self.assertTrue(w.start_confirmed)
        w.close()

    def test_an_older_server_leaves_it_none(self) -> None:
        c = NativeClient.connect_tcp("127.0.0.1", self.serve(False), "token", "k")
        self.addCleanup(c.close)
        w = Db(c).watch_started(pattern())
        self.assertIsNone(w.start_position)
        self.assertFalse(w.start_confirmed)
        w.close()


class Async(unittest.IsolatedAsyncioTestCase):
    async def test_async_db_exposes_the_start(self) -> None:
        async def on(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            for _ in range(2):
                await r.readexactly(int.from_bytes(await r.readexactly(4), "big"))
            w.write(ready(True))
            f = await r.readexactly(int.from_bytes(await r.readexactly(4), "big"))
            await asyncio.sleep(LATE)
            w.write(frame(0x18, int.from_bytes(f[2:6], "big"), b"\x0242"))
            await w.drain()
            await asyncio.sleep(1)

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        self.addAsyncCleanup(lambda: srv.close())
        c = await AsyncNativeClient.connect_tcp("127.0.0.1", srv.sockets[0].getsockname()[1], "token", "k")
        self.addAsyncCleanup(c.aclose)
        t = time.monotonic()
        w = await AsyncDb.native(c).watch_started(pattern())
        self.assertGreaterEqual(time.monotonic() - t, LATE * 0.8)
        self.assertEqual(w.start_position, "42")
        self.assertTrue(w.start_confirmed)
        await w.aclose()

    async def test_async_stream_is_closed_by_leaving_async_with(self) -> None:
        # OliviaDB/oliviadb#354: the stream is a context manager; leaving it ends the stream.
        async def on(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            for _ in range(2):
                await r.readexactly(int.from_bytes(await r.readexactly(4), "big"))
            w.write(ready(True))
            f = await r.readexactly(int.from_bytes(await r.readexactly(4), "big"))
            w.write(frame(0x18, int.from_bytes(f[2:6], "big"), b"\x0242"))
            await w.drain()
            await asyncio.sleep(1)

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        self.addAsyncCleanup(lambda: srv.close())
        c = await AsyncNativeClient.connect_tcp("127.0.0.1", srv.sockets[0].getsockname()[1], "token", "k")
        self.addAsyncCleanup(c.aclose)
        closed = []
        async with await AsyncDb.native(c).watch_started(pattern()) as w:
            self.assertEqual(w.start_position, "42")
            orig = w.aclose

            async def spy() -> None:
                closed.append(True)
                await orig()

            w.aclose = spy  # type: ignore[method-assign]
        self.assertEqual(closed, [True])
