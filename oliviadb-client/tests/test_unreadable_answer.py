# SPDX-License-Identifier: Apache-2.0
"""A write answered 2xx with a body that cannot be read has an unknown outcome, not a ``ValueError``."""

from __future__ import annotations

import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from oliviadb import OliviaDbClient, OutcomeUnknownError


class _Cut(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("content-length") or 0))
        body = b'{"version": "1", "resu'
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        self.send_response(200)
        self.send_header("content-length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, format: str, *args: object) -> None:
        pass


class UnreadableAnswerTest(unittest.TestCase):
    def test_a_write_is_an_unknown_outcome(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Cut)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_address[1]}"
        with (
            OliviaDbClient(url, api_key="k") as client,
            self.assertRaisesRegex(OutcomeUnknownError, "cannot be read"),
        ):
            client.request("POST", "/v1/txn", {"ops": []})


if __name__ == "__main__":
    unittest.main()
