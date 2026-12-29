# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#659: a transaction under an idempotency key that was sent and whose answer was lost
(the connection ended after the request) may have been committed. Every client class raises
``OutcomeUnknownError`` ("may have been applied"), never ``UnavailableError`` ("not done") or
``NativeConnectError`` ("nothing was sent"), also when it sent the transaction again under its key and
that failed. A request that never left stays ``UnavailableError``. Handshake bytes: spec
``native-protocol.md`` section 3; the HTTP side is a socket that reads the request and closes."""

import asyncio
import json
import os
import socket
import struct
import sys
import threading
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OutcomeUnknownError, UnavailableError
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient, ReconnectingAsyncNativeClient

sys.path.insert(0, os.path.dirname(__file__))
from faultserver import _error, _problem

BODY = {"idempotency_key": "pay-1", "ops": [{"op": "insert", "path": "Note/N1", "fields": {"text": "x"}}]}


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def read_frame(s: socket.socket) -> bytes:
    n = int.from_bytes(s.recv(4, socket.MSG_WAITALL), "big")
    return s.recv(n, socket.MSG_WAITALL)


def reset(s: socket.socket) -> None:
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()


class NativeDropper:
    """A native server that completes the handshake, reads one request and resets the connection without
    answering; then it stops listening (the server is down)."""

    def __init__(self) -> None:
        self.lst = socket.socket()
        self.lst.bind(("127.0.0.1", 0))
        self.lst.listen(4)
        self.port = self.lst.getsockname()[1]
        self.requests = 0
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        s, _ = self.lst.accept()
        read_frame(s)
        read_frame(s)
        ready = b"\x00\x01\x04test" + (64 << 20).to_bytes(4, "big") + b"\x00"
        s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
        read_frame(s)  # the request
        self.requests += 1
        self.lst.close()  # down from now on
        reset(s)


class NativeRefuser:
    """A native server that reads the first copy and resets the connection, then refuses the second
    copy with a 503 that is not retryable."""

    def __init__(self) -> None:
        self.lst = socket.socket()
        self.lst.bind(("127.0.0.1", 0))
        self.lst.listen(4)
        self.port = self.lst.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        for copy in (1, 2):
            s, _ = self.lst.accept()
            read_frame(s)
            read_frame(s)
            ready = b"\x00\x01\x04test" + (64 << 20).to_bytes(4, "big") + b"\x00"
            s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
            request = read_frame(s)
            if copy == 1:
                reset(s)
            else:
                s.sendall(_error(int.from_bytes(request[2:6], "big"), 503, False, "unavailable"))


def http_refuser() -> int:
    """The HTTP form of NativeRefuser; its port."""
    lst = socket.socket()
    lst.bind(("127.0.0.1", 0))
    lst.listen(4)

    def serve() -> None:
        for copy in (1, 2):
            s, _ = lst.accept()
            s.settimeout(5)
            data = b""
            while b'"pay-1"' not in data or not data.endswith(b"}"):
                data += s.recv(65536)
            if copy == 1:
                reset(s)
                continue
            body = json.dumps(_problem(503, False, "unavailable")).encode()
            head = b"HTTP/1.1 503 X\r\nContent-Type: application/problem+json\r\nContent-Length: %d\r\n\r\n"
            s.sendall(head % len(body) + body)

    threading.Thread(target=serve, daemon=True).start()
    return int(lst.getsockname()[1])


class RefusedResend(unittest.TestCase):
    """A refusal of the second copy says nothing about the first: the outcome stays unknown."""

    def test_reconnecting_client(self) -> None:
        d = NativeRefuser()
        c = ReconnectingNativeClient.tcp([f"127.0.0.1:{d.port}"], "token", "k", timeout=5)
        with self.assertRaises(OutcomeUnknownError):
            c.txn(BODY)
        c.close()

    def test_reconnecting_async_client(self) -> None:
        async def go() -> None:
            d = NativeRefuser()
            c = ReconnectingAsyncNativeClient.tcp([f"127.0.0.1:{d.port}"], "token", "k", timeout=5)
            with self.assertRaises(OutcomeUnknownError):
                await c.txn(BODY)
            await c.aclose()

        asyncio.run(go())

    def test_http_client(self) -> None:
        c = OliviaDbClient(f"http://127.0.0.1:{http_refuser()}", api_key="k", retry_for=2)
        with self.assertRaises(OutcomeUnknownError):
            c._request("POST", "/v1/txn", BODY, resend=True)


class LostAnswer(unittest.TestCase):
    def test_native_client(self) -> None:
        d = NativeDropper()
        c = NativeClient.connect_tcp("127.0.0.1", d.port, "token", "k", timeout=5)
        with self.assertRaises(OutcomeUnknownError):
            c.txn(BODY)
        c.close()

    def test_reconnecting_client_when_the_server_stays_down(self) -> None:
        d = NativeDropper()
        c = ReconnectingNativeClient.tcp([f"127.0.0.1:{d.port}"], "token", "k", timeout=2)
        with self.assertRaises(OutcomeUnknownError) as e:
            c.txn(BODY)
        self.assertNotIsInstance(e.exception, UnavailableError)
        c.close()

    def test_async_client(self) -> None:
        async def go() -> None:
            d = NativeDropper()
            c = await AsyncNativeClient.connect_tcp("127.0.0.1", d.port, "token", "k", timeout=5)
            with self.assertRaises(OutcomeUnknownError):
                await c.txn(BODY)
            await c.aclose()

        asyncio.run(go())

    def test_reconnecting_async_client_when_the_server_stays_down(self) -> None:
        async def go() -> None:
            d = NativeDropper()
            c = ReconnectingAsyncNativeClient.tcp([f"127.0.0.1:{d.port}"], "token", "k", timeout=2)
            with self.assertRaises(OutcomeUnknownError) as e:
                await c.txn(BODY)
            self.assertNotIsInstance(e.exception, UnavailableError)
            await c.aclose()

        asyncio.run(go())

    def test_a_request_that_never_left_is_still_unavailable(self) -> None:
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        port = lst.getsockname()[1]
        lst.close()  # nothing listens
        c = ReconnectingNativeClient.tcp([f"127.0.0.1:{port}"], "token", "k", timeout=1)
        with self.assertRaises(UnavailableError) as e:
            c.txn(BODY)
        self.assertNotIsInstance(e.exception, OutcomeUnknownError)

    def test_http_client(self) -> None:
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(4)
        port = lst.getsockname()[1]

        def serve() -> None:
            s, _ = lst.accept()
            s.settimeout(5)
            data = b""
            while b"\r\n\r\n" not in data:
                data += s.recv(65536)
            lst.close()
            reset(s)

        threading.Thread(target=serve, daemon=True).start()
        c = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="k", retry_for=0.5)
        with self.assertRaises(OutcomeUnknownError):
            c._request("POST", "/v1/txn", BODY, resend=True)

    def test_http_pooled_connection_reset_after_the_request_then_connect_fails(self) -> None:
        """The owner's re-check of 659: the reset of a reused pooled connection came after the request
        was written; the resend on a new connection cannot connect. The first copy may have committed:
        ``OutcomeUnknownError``, not ``UnavailableError``."""
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(4)
        port = lst.getsockname()[1]

        def read_request(s: socket.socket) -> None:
            data = b""
            while b"\r\n\r\n" not in data:
                data += s.recv(65536)
            head, _, rest = data.partition(b"\r\n\r\n")
            n = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    n = int(line.split(b":")[1])
            while len(rest) < n:
                rest += s.recv(65536)

        def serve() -> None:
            s, _ = lst.accept()
            s.settimeout(5)
            read_request(s)  # the warm-up read: answered, the connection stays open (pooled)
            body = b'{"ok": true}'
            head = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n"
            s.sendall(head % len(body) + body)
            read_request(s)  # the transaction on the reused connection: read, never answered
            lst.close()  # down from now on: the resend cannot connect
            reset(s)

        threading.Thread(target=serve, daemon=True).start()
        c = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="k", retry_for=0.5)
        c._request("GET", "/v1/capabilities", None)
        with self.assertRaises(OutcomeUnknownError) as e:
            c._request("POST", "/v1/txn", BODY, resend=True)
        self.assertNotIsInstance(e.exception, UnavailableError)


class OutcomeUnknownThenUnavailable(unittest.TestCase):
    """OliviaDB/oliviadb#1230: once a copy of a write was answered 504 ``outcome-unknown`` (case a)
    or got no answer (case b), a call that gives up after later 503 refusals ends as
    ``OutcomeUnknownError`` with the last refusal in its text, including for keyed transactions
    and asynchronous clients."""

    @staticmethod
    def _http_stub(mode: str, retryable_504: bool = True) -> tuple[int, Any]:
        import http.server

        seen = [0]

        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a: Any) -> None:
                pass

            def ans(self, s: int, o: dict[str, Any]) -> None:
                b = json.dumps(o).encode()
                self.send_response(s)
                self.send_header("content-type", "application/problem+json")
                self.send_header("retry-after-ms", "10")
                self.send_header("content-length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def do_GET(self) -> None:
                self.ans(200, {"features": [], "limits": {}})

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("content-length", 0)))
                seen[0] += 1
                if seen[0] == 1:
                    if mode == "b":
                        self.close_connection = True
                        self.connection.close()
                        return
                    self.ans(
                        504,
                        {
                            "status": 504,
                            "title": "outcome unknown",
                            "type": "https://olivia-db.com/problems/outcome-unknown",
                            "retryable": retryable_504,
                            "detail": "committed on this node, not confirmed by the standby",
                        },
                    )
                    return
                self.ans(
                    503,
                    {
                        "status": 503,
                        "title": "unavailable",
                        "type": "https://olivia-db.com/problems/unavailable",
                        "retryable": True,
                        "detail": "standby behind: durable writes blocked",
                    },
                )

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return int(srv.server_address[1]), srv

    @staticmethod
    def _native_stub(mode: str) -> tuple[int, socket.socket]:
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(8)

        def serve() -> None:
            seen = 0
            while True:
                try:
                    s, _ = lst.accept()
                except OSError:
                    return
                try:
                    read_frame(s)
                    read_frame(s)
                    ready = b"\x00\x01\x04test" + (64 << 20).to_bytes(4, "big") + b"\x00"
                    s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
                    req = read_frame(s)
                except OSError:
                    s.close()
                    continue
                seen += 1
                stream = int.from_bytes(req[2:6], "big")
                if seen == 1:
                    if mode == "b":
                        reset(s)
                        continue
                    p = json.dumps(
                        {
                            "type": "https://olivia-db.com/problems/outcome-unknown",
                            "title": "outcome unknown",
                            "status": 504,
                            "detail": "committed on this node, not confirmed by the standby",
                            "retryable": True,
                        }
                    ).encode()
                    n = len(p)
                    sz = bytes([n & 0x7F | 0x80, n >> 7]) if n >= 128 else bytes([n])
                    s.sendall(frame(0x14, stream, struct.pack(">H", 504) + sz + p))
                else:
                    p = json.dumps(
                        {
                            "type": "https://olivia-db.com/problems/unavailable",
                            "title": "unavailable",
                            "status": 503,
                            "detail": "standby behind: durable writes blocked",
                            "retryable": True,
                        }
                    ).encode()
                    n = len(p)
                    sz = bytes([n & 0x7F | 0x80, n >> 7]) if n >= 128 else bytes([n])
                    s.sendall(frame(0x14, stream, struct.pack(">H", 503) + sz + p))
                s.close()

        threading.Thread(target=serve, daemon=True).start()
        return int(lst.getsockname()[1]), lst

    def test_remember_http_both_cases(self) -> None:
        for mode in ("a", "b"):
            port, srv = self._http_stub(mode)
            try:
                c = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="k", retries=1, retry_for=0.1)
                try:
                    with self.assertRaises(OutcomeUnknownError) as ctx:
                        c.remember(thread="t", text="x", step_id="s1")
                    self.assertIn("standby behind: durable writes blocked", str(ctx.exception), mode)
                finally:
                    c.close()
            finally:
                srv.shutdown()
                srv.server_close()

    def test_keyed_txn_http_and_async_both_cases(self) -> None:
        from oliviadb.dsl import _Conn

        for mode in ("a", "b"):
            for retryable_504 in (True, False) if mode == "a" else (True,):
                port, srv = self._http_stub(mode, retryable_504=retryable_504)
                try:
                    c = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="k", retries=1, retry_for=0.05)
                    try:
                        with self.assertRaises(OutcomeUnknownError) as ctx:
                            _Conn(c).txn(BODY)
                        self.assertIn("standby behind: durable writes blocked", str(ctx.exception))
                    finally:
                        c.close()
                finally:
                    srv.shutdown()
                    srv.server_close()

                # AsyncDb / asyncio.to_thread path over HTTP
                port, srv = self._http_stub(mode, retryable_504=retryable_504)
                try:
                    c = OliviaDbClient(f"http://127.0.0.1:{port}", api_key="k", retries=1, retry_for=0.05)
                    try:
                        with self.assertRaises(OutcomeUnknownError) as ctx:
                            asyncio.run(asyncio.to_thread(_Conn(c).txn, BODY))
                        self.assertIn("standby behind: durable writes blocked", str(ctx.exception))
                    finally:
                        c.close()
                finally:
                    srv.shutdown()
                    srv.server_close()

    def test_keyed_txn_native_sync_and_async_both_cases(self) -> None:
        for mode in ("a", "b"):
            port, lst = self._native_stub(mode)
            try:
                c = ReconnectingNativeClient.tcp(
                    [f"127.0.0.1:{port}"], "token", "k", timeout=2, retries=1, retry_for=0.1
                )
                try:
                    with self.assertRaises(OutcomeUnknownError) as ctx:
                        c.txn(BODY)
                    self.assertIn("standby behind: durable writes blocked", str(ctx.exception), mode)
                finally:
                    c.close()
            finally:
                lst.close()

            port, lst = self._native_stub(mode)

            async def go(p: int, m: str) -> None:
                ac = ReconnectingAsyncNativeClient.tcp(
                    [f"127.0.0.1:{p}"], "token", "k", timeout=2, retries=1, retry_for=0.1
                )
                try:
                    with self.assertRaises(OutcomeUnknownError) as ctx:
                        await ac.txn(BODY)
                    self.assertIn("standby behind: durable writes blocked", str(ctx.exception), m)
                finally:
                    await ac.aclose()

            try:
                asyncio.run(go(port, mode))
            finally:
                lst.close()


if __name__ == "__main__":
    unittest.main()
