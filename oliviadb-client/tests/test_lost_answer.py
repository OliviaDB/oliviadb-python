# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#659: a transaction under an idempotency key that was sent and whose answer was lost
(the connection ended after the request) may have been committed. Every client class raises
``OutcomeUnknownError`` ("may have been applied"), never ``UnavailableError`` ("not done") or
``NativeConnectError`` ("nothing was sent"), also when it sent the transaction again under its key and
that failed. A request that never left stays ``UnavailableError``. Handshake bytes: spec
``native-protocol.md`` section 3; the HTTP side is a socket that reads the request and closes."""

import asyncio
import os
import socket
import struct
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OutcomeUnknownError, UnavailableError
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient, ReconnectingAsyncNativeClient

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


if __name__ == "__main__":
    unittest.main()
