# SPDX-License-Identifier: Apache-2.0
"""The asynchronous client leaves a node that does not serve together with its connection: behind one
address for both nodes of a high-availability pair the node is picked per connection."""

import asyncio
import itertools
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from oliviadb_langgraph._aio import AsyncStateClient


class StandbyReconnectTest(unittest.TestCase):
    def test_the_next_try_after_a_standby_is_a_new_connection(self) -> None:
        conns = itertools.count()
        seen: list[tuple[int, int]] = []

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                super().setup()
                self.n = next(conns)

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("content-length") or 0))
                status, body = 200, {}
                if self.n == 0:
                    status, body = 503, {"type": "unavailable", "status": 503, "retryable": True}
                seen.append((self.n, status))
                b = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(b)))
                if status == 503:
                    self.send_header("retry-after-ms", "10")
                self.end_headers()
                self.wfile.write(b)

            def log_message(self, *a: object) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        async def run() -> None:
            c = AsyncStateClient(f"http://127.0.0.1:{server.server_address[1]}", api_key="k")
            try:
                await c._post("/v1/x", {})
            finally:
                await c.aclose()

        asyncio.run(run())
        self.assertEqual(seen, [(0, 503), (1, 200)])


if __name__ == "__main__":
    unittest.main()
