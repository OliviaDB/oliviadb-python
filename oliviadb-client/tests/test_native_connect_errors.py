# SPDX-License-Identifier: Apache-2.0
"""A failed connect of the native clients is an ``OliviaDbError`` with the right ``retryable``
(OliviaDB/oliviadb#944)."""

from __future__ import annotations

import asyncio
import shutil
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

from oliviadb import OliviaDbError
from oliviadb.native import NativeClient, NativeConnectError
from oliviadb.native_async import AsyncNativeClient


def _serve(handle: object) -> int:
    server = socket.create_server(("127.0.0.1", 0))

    def run() -> None:
        while True:
            conn, _ = server.accept()
            handle(conn)  # type: ignore[operator]

    threading.Thread(target=run, daemon=True).start()
    return int(server.getsockname()[1])


def _reset(conn: socket.socket) -> None:
    conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    conn.close()


def _cut_frame(conn: socket.socket) -> None:
    conn.recv(4096)
    conn.sendall(b"\x00\x00\x00\x40")
    conn.close()


def _closed_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return int(s.getsockname()[1])


class NativeConnectErrorTest(unittest.TestCase):
    def check(self, port: int, *, retryable: bool = True, tls: bool = False, **options: object) -> str:
        def sync() -> object:
            if tls:
                return NativeClient.connect_tls("127.0.0.1", port, "token", "k", **options)  # type: ignore[arg-type]
            return NativeClient.connect_tcp("127.0.0.1", port, "token", "k")

        def asynchronous() -> object:
            async def go() -> object:
                if tls:
                    return await AsyncNativeClient.connect_tls("127.0.0.1", port, "token", "k", **options)  # type: ignore[arg-type]
                return await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k")

            return asyncio.run(go())

        messages = []
        for connect in (sync, asynchronous):
            with self.assertRaises(NativeConnectError) as raised:
                connect()
            e = raised.exception
            self.assertIsInstance(e, OliviaDbError)
            self.assertIsInstance(e, OSError)
            self.assertEqual(e.retryable, retryable, str(e))
            messages.append(str(e))
        return messages[0]

    def test_refused_and_reset_are_retryable(self) -> None:
        for tls in (False, True):
            self.check(_closed_port(), tls=tls)
            self.check(_serve(_reset), tls=tls)

    def test_a_plain_connection_that_ends_names_tls(self) -> None:
        self.assertIn("use connect_tls", self.check(_serve(_cut_frame)))

    @unittest.skipUnless(shutil.which("openssl"), "needs openssl to make certificates")
    def test_an_untrusted_certificate_is_not_retryable(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            for name in ("server", "other"):
                subprocess.run(
                    [
                        *("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256"),
                        *("-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"),
                        *("-keyout", str(Path(d, f"{name}.key")), "-out", str(Path(d, f"{name}.pem"))),
                    ],
                    check=True,
                    capture_output=True,
                )
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(Path(d, "server.pem"), Path(d, "server.key"))

            def handshake(conn: socket.socket) -> None:
                try:
                    context.wrap_socket(conn, server_side=True).close()
                except OSError:
                    conn.close()

            message = self.check(_serve(handshake), retryable=False, tls=True, ca_file=str(Path(d, "other.pem")))
            self.assertIn("ca_file", message)


if __name__ == "__main__":
    unittest.main()
