# SPDX-License-Identifier: Apache-2.0
"""A frame longer than the connection accepts is refused at its header, before its body arrives
(spec native-protocol.md section 2, "The length a client accepts"; OliviaDB/oliviadb#968),
against an in-process server that announces a length and sends no body."""

import asyncio
import socket
import threading
import unittest

from oliviadb.native import NativeClient
from oliviadb.native_async import AsyncNativeClient

MIB = 1 << 20
READY, AUTH_OK, ROWS, JSON, CHANGE = 0x02, 0x04, 0x12, 0x13, 0x15


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def header(op: int, stream: int, size: int) -> bytes:
    """The header of a frame of ``size`` bytes in all, with no body."""
    return (size - 4).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big")


class Server:
    """Answers one handshake with ``max_frame`` and the first request with a bare header."""

    def __init__(self, max_frame: int, op: int, size: int):
        self.lst = socket.socket()
        self.lst.bind(("127.0.0.1", 0))
        self.lst.listen(1)
        self.port = self.lst.getsockname()[1]
        self.done = threading.Event()
        self.args = (max_frame, op, size)
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        max_frame, op, size = self.args
        s, _ = self.lst.accept()
        f = s.makefile("rb")

        def take() -> bytes:
            return f.read(int.from_bytes(f.read(4), "big"))

        take(), take()
        ready = b"\x00\x01\x04test" + max_frame.to_bytes(4, "big") + b"\x00"
        s.sendall(frame(READY, 1, ready) + frame(AUTH_OK, 1, b"\x01t\x01p"))
        request = take()
        s.sendall(header(op, int.from_bytes(request[2:6], "big"), size))
        self.done.wait(30)
        f.close()
        s.close()

    def close(self):
        self.done.set()
        self.lst.close()


CASES = [
    (MIB, JSON, MIB + 1, MIB),
    (4 * MIB, JSON, 4 * MIB + 1, 4 * MIB),
    (MIB, ROWS, 0xFFFF_FFFF, 4 * MIB),
    # A server's smaller max_frame does not go below the default.
    (4096, JSON, MIB + 1, MIB),
    # A CHANGE and a result's last ROWS frame may be four times as long.
    (MIB, CHANGE, 4 * MIB + 1, 4 * MIB),
    (MIB, ROWS, 4 * MIB + 1, 4 * MIB),
]


class FrameLength(unittest.TestCase):
    def test_a_frame_above_max_frame_is_refused_at_its_header(self):
        for max_frame, op, size, most in CASES:
            with self.subTest(max_frame=max_frame, op=op, size=size):
                srv = Server(max_frame, op, size)
                c = NativeClient.connect_tcp("127.0.0.1", srv.port, "token", "k", timeout=3)
                try:
                    with self.assertRaisesRegex(Exception, rf"above max_frame \(at most {most} here\)"):
                        c.get("Acct/A00001")
                    self.assertTrue(c.closed)
                finally:
                    c.close()
                    srv.close()

    def test_the_async_client_refuses_it_too(self):
        async def one(max_frame: int, op: int, size: int, most: int):
            srv = Server(max_frame, op, size)
            c = await AsyncNativeClient.connect_tcp("127.0.0.1", srv.port, "token", "k", timeout=3)
            try:
                with self.assertRaisesRegex(Exception, rf"above max_frame \(at most {most} here\)"):
                    await c.get("Acct/A00001")
                self.assertTrue(c.closed)
            finally:
                await c.aclose()
                srv.close()

        for case in CASES:
            with self.subTest(case=case):
                asyncio.run(one(*case))


if __name__ == "__main__":
    unittest.main()
