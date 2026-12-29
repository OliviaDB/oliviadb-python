# SPDX-License-Identifier: Apache-2.0
"""A killed server is no end of a change stream: every stream of it raises a retryable
``UnavailableError``, over HTTP and the native protocol. A server of OLIVIADB_SERVER_BIN.
OliviaDB/oliviadb#1167."""

from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient, UnavailableError
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient

SCHEMA = """
schema tok version 1
aggregate Box {
  key id: string(20)
  1 name: string(80)
}
profile app for service "app" {
  consistency strong
  get Box/{id}
  watch Box/*
}
"""


class LostStreamTest(unittest.TestCase):
    def setUp(self) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.native_port = s.getsockname()[1]
        self.server = Server(SCHEMA, extra={"native_listen": f"127.0.0.1:{self.native_port}"})
        self.addCleanup(self.server.close)

    def _kill(self) -> None:
        self.server.process.kill()
        self.server.process.wait(timeout=30)

    def _lost(self, raised: UnavailableError) -> None:
        self.assertTrue(raised.retryable, str(raised))

    def test_http(self) -> None:
        stream = OliviaDbClient([self.server.url], api_key="k-rw").change_stream(["Box/*"], "now")
        self.addCleanup(stream.close)
        self.assertTrue(stream.start_confirmed)
        self._kill()
        with self.assertRaises(UnavailableError) as lost:
            next(stream)
        self._lost(lost.exception)
        self.assertEqual(list(stream), [])

    def test_native(self) -> None:
        client = NativeClient.connect_tcp("127.0.0.1", self.native_port, "Bearer", "k-rw")
        self.addCleanup(client.close)
        stream = client.changes(["Box/*"], "now")
        self._kill()
        with self.assertRaises(UnavailableError) as lost:
            next(stream)
        self._lost(lost.exception)

    def test_native_reconnecting(self) -> None:
        client = ReconnectingNativeClient.tcp([f"127.0.0.1:{self.native_port}"], "Bearer", "k-rw")
        self.addCleanup(client.close)
        stream = client.changes(["Box/*"], "now")
        self._kill()
        with self.assertRaises(UnavailableError) as lost:
            next(stream)
        self._lost(lost.exception)

    def test_native_async(self) -> None:
        async def go() -> UnavailableError:
            client = await AsyncNativeClient.connect_tcp("127.0.0.1", self.native_port, "Bearer", "k-rw")
            stream = client.changes(["Box/*"], "now")
            await stream.started()
            self._kill()
            try:
                with self.assertRaises(UnavailableError) as lost:
                    await asyncio.wait_for(stream.__anext__(), 30)
                return lost.exception
            finally:
                await client.aclose()

        self._lost(asyncio.run(go()))


class _Ends(BaseHTTPRequestHandler):
    """One event, then the connection closes: inside the chunked answer (``cut``), or after it."""

    protocol_version = "HTTP/1.1"
    cut = True

    def do_GET(self) -> None:
        body = b'event: started\ndata: {"position":"p0"}\n\nid: p1\ndata: {"path":"Box/a"}\n\n'
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("transfer-encoding", "chunked")
        self.send_header("connection", "close")
        self.end_headers()
        self.wfile.write(b"%x\r\n%s\r\n" % (len(body), body))
        if not self.cut:
            self.wfile.write(b"0\r\n\r\n")

    def log_message(self, *args: object) -> None:
        pass


class _Whole(_Ends):
    cut = False


class EndedAnswerTest(unittest.TestCase):
    def client(self, handler: type[BaseHTTPRequestHandler]) -> OliviaDbClient:
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return OliviaDbClient([f"http://127.0.0.1:{server.server_address[1]}"], api_key="k")

    def test_a_change_stream_never_ends_by_itself(self) -> None:
        for handler in (_Ends, _Whole):
            with self.client(handler).change_stream(["Box/*"], "start") as stream:
                self.assertEqual(next(stream).id, "p1")
                with self.assertRaises(UnavailableError) as lost:
                    next(stream)
                self.assertTrue(lost.exception.retryable)

    def test_watch_events_cut_inside_the_answer(self) -> None:
        events = self.client(_Ends).events("w")
        self.assertEqual(next(events).data, {"position": "p0"})
        self.assertEqual(next(events).data, {"path": "Box/a"})
        with self.assertRaises(UnavailableError) as lost:
            next(events)
        self.assertTrue(lost.exception.retryable)

    def test_watch_events_end_when_the_server_ends_the_answer(self) -> None:
        # The server ends the answer when it no longer has the watch.
        self.assertEqual(len(list(self.client(_Whole).events("w"))), 2)


if __name__ == "__main__":
    unittest.main()
