# SPDX-License-Identifier: Apache-2.0
"""``txn_result`` against a server that has no ``txn.idempotency-lookup``, over HTTP: the three
clients of this package that send it give ``NotSupportedError`` (spec ``sdk-dsl.md`` 3). The
stand-in answers what the 0.6.13 release answers. OliviaDB/oliviadb#1193."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import NotSupportedError, OliviaDbClient, v2
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db

REFUSAL = {
    "type": "https://olivia-db.com/problems/invalid-request",
    "title": "invalid request",
    "status": 422,
    "detail": 'unknown member "lookup" of a transaction (it takes: ops, idempotency_key)',
    "member": "lookup",
    "retryable": False,
}
CAPABILITIES = {"features": ["asof.time", "txn.idempotency", "txn.returning"]}


class Old(BaseHTTPRequestHandler):
    def _answer(self, status: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        self._answer(200, CAPABILITIES)

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        self._answer(422, REFUSAL)

    def log_message(self, *args: Any) -> None:
        pass


class OldServerLookupTest(unittest.TestCase):
    def setUp(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), Old)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.client = OliviaDbClient([f"http://127.0.0.1:{server.server_address[1]}"], api_key="k")

    def test_db_async_db_and_api_2(self) -> None:
        with self.assertRaises(NotSupportedError):
            Db(self.client).txn_result("k")
        with self.assertRaises(NotSupportedError):
            v2.Db(self.client).txn_result("k")

        async def go() -> None:
            with self.assertRaises(NotSupportedError):
                await AsyncDb(Db(self.client)).txn_result("k")

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
