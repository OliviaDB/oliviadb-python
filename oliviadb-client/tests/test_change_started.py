# SPDX-License-Identifier: Apache-2.0
"""STARTED, the acknowledgement of a change stream (OliviaDB/oliviadb#379; spec ``native-protocol.md``
3: HELLO option ``change_started=1``, opcode 0x18; 4, "Starting a change stream"; HTTP: the ``started``
event). The fake servers fix a stream's start 0.3 s after they read the request, as a server that
resolves ``now`` late does: a client that returned before the acknowledgement and wrote at once would
write before the start and miss it. Against a server without the acknowledgement the start is
unconfirmed."""

import asyncio
import http.server
import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient
from oliviadb.native import NativeClient
from oliviadb.native_async import AsyncNativeClient

LATE = 0.3


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def read_frame(s: socket.socket) -> tuple[int, int, bytes]:
    n = int.from_bytes(s.recv(4, socket.MSG_WAITALL), "big")
    f = s.recv(n, socket.MSG_WAITALL)
    return f[0], int.from_bytes(f[2:6], "big"), f[6:]


def ready(ack: bool) -> bytes:
    opts = b"\x01\x0echange_started\x011" if ack else b"\x00"
    return frame(0x02, 1, b"\x00\x01\x04test" + (1 << 20).to_bytes(4, "big") + opts) + frame(0x04, 1, b"\x01t\x01p")


class Native(unittest.TestCase):
    def server(self, ack: bool):
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(1)
        log: list[int] = []
        hello: list[bytes] = []
        self.addCleanup(lst.close)

        def serve() -> None:
            s, _ = lst.accept()
            hello.append(read_frame(s)[2])
            read_frame(s)
            s.sendall(ready(ack))
            _, stream, _ = read_frame(s)
            time.sleep(LATE)
            start = len(log)
            if ack:
                s.sendall(frame(0x18, stream, bytes([len(str(start))]) + str(start).encode()))
            sent = start
            for _ in range(60):
                while sent < len(log):
                    s.sendall(frame(0x15, stream, b"\x00"))
                    sent += 1
                time.sleep(0.05)
            s.close()

        threading.Thread(target=serve, daemon=True).start()
        return lst.getsockname()[1], log, hello

    def test_a_write_right_after_the_watch_returns_is_delivered(self):
        port, log, hello = self.server(True)
        c = NativeClient.connect_tcp("127.0.0.1", port, "token", "k")
        self.addCleanup(c.close)
        ch = c.changes(["Shelf"], "now")
        self.assertIn(b"change_started", hello[0])
        self.assertEqual(ch.start_position, "0")
        self.assertTrue(ch.start_confirmed)
        log.append(1)
        self.assertIsNotNone(next(ch), "the write made after the call returned is on the stream")
        ch.close()

    def test_a_server_without_started_leaves_the_start_unconfirmed(self):
        port, _log, _ = self.server(False)
        c = NativeClient.connect_tcp("127.0.0.1", port, "token", "k")
        self.addCleanup(c.close)
        t = time.monotonic()
        ch = c.changes(["Shelf"], "now")
        self.assertLess(time.monotonic() - t, LATE, "no wait for an acknowledgement that will not come")
        self.assertIsNone(ch.start_position)
        self.assertFalse(ch.start_confirmed)
        ch.close()


class NativeAsync(unittest.IsolatedAsyncioTestCase):
    async def serve(self, ack: bool):
        log: list[int] = []

        async def on(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            for _ in range(2):
                n = int.from_bytes(await r.readexactly(4), "big")
                await r.readexactly(n)
            w.write(ready(ack))
            n = int.from_bytes(await r.readexactly(4), "big")
            f = await r.readexactly(n)
            stream = int.from_bytes(f[2:6], "big")
            await asyncio.sleep(LATE)
            start = len(log)
            if ack:
                w.write(frame(0x18, stream, bytes([len(str(start))]) + str(start).encode()))
            sent = start
            for _ in range(60):
                while sent < len(log):
                    w.write(frame(0x15, stream, b"\x00"))
                    sent += 1
                await w.drain()
                await asyncio.sleep(0.05)

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        self.addAsyncCleanup(self._close, srv)
        return srv.sockets[0].getsockname()[1], log

    @staticmethod
    async def _close(srv: asyncio.AbstractServer) -> None:
        srv.close()

    async def test_async_waits_for_started(self):
        port, log = await self.serve(True)
        c = await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k")
        self.addAsyncCleanup(c.aclose)
        async with c.changes(["Shelf"], "now") as ch:
            self.assertEqual(ch.start_position, "0")
            log.append(1)
            self.assertIsNotNone(await asyncio.wait_for(ch.__anext__(), 5))

    async def test_async_without_started_is_unconfirmed(self):
        port, _ = await self.serve(False)
        c = await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k")
        self.addAsyncCleanup(c.aclose)
        async with c.changes(["Shelf"], "now") as ch:
            self.assertIsNone(ch.start_position)
            self.assertFalse(ch.start_confirmed)


class Sse(unittest.TestCase):
    def server(self, ack: bool):
        log: list[int] = []

        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *a):
                pass

            def do_GET(self):
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.end_headers()
                self.wfile.flush()
                time.sleep(LATE)
                start = len(log)
                try:
                    if ack:
                        self.wfile.write(f'event: started\ndata: {{"position": "{start}"}}\n\n'.encode())
                        self.wfile.flush()
                    sent = start
                    for _ in range(60):
                        while sent < len(log):
                            sent += 1
                            self.wfile.write(f'id: {sent}\nevent: change\ndata: {{"position": "{sent}"}}\n\n'.encode())
                            self.wfile.flush()
                        time.sleep(0.05)
                except OSError:
                    pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        srv.daemon_threads = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return f"http://127.0.0.1:{srv.server_address[1]}", log

    def test_the_event_stream_waits_for_started(self):
        url, log = self.server(True)
        c = OliviaDbClient(url, api_key="k")
        s = c.change_stream(["Shelf"], "now")
        self.addCleanup(s.close)
        self.assertEqual(s.start_position, "0")
        log.append(1)
        e = next(s)
        self.assertEqual(e.id, "1", "started is not delivered as an event")

    def test_an_event_stream_without_started_is_unconfirmed_after_the_wait(self):
        url, _ = self.server(False)
        c = OliviaDbClient(url, api_key="k")
        s = c.change_stream(["Shelf"], "now", wait=0.1)
        self.addCleanup(s.close)
        self.assertIsNone(s.start_position)
        self.assertFalse(s.start_confirmed)


if __name__ == "__main__":
    unittest.main()
