# SPDX-License-Identifier: Apache-2.0
"""A node that does not serve (a standby, or one shutting down) is left together with its connection.
Behind one address for both nodes of a high-availability pair (a Kubernetes Service, a TCP load
balancer) the node is picked per connection, so a request sent again on the kept connection reaches
the same node for ever. The 503 is the one of the HA listener (core ``docs/ha.md``)."""

from __future__ import annotations

import itertools
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbClient, UnavailableError


class Service:
    """Each new connection is given to a node and stays there: the first to the standby, the rest to
    the primary."""

    def __init__(self, kind: str) -> None:
        conns = itertools.count()
        seen: list[tuple[int, int]] = []

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                super().setup()
                self.n = next(conns)

            def answer(self) -> None:
                self.rfile.read(int(self.headers.get("content-length") or 0))
                status, body = 200, {}
                if self.n == 0:
                    status = 503
                    body = {"type": kind, "status": 503, "retryable": True, "detail": "not the primary"}
                seen.append((self.n, status))
                b = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(b)))
                if status == 503:
                    self.send_header("retry-after", "0")
                self.end_headers()
                self.wfile.write(b)

            do_GET = do_POST = answer

            def log_message(self, *a: object) -> None:
                pass

        self.seen = seen
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class StandbyReconnectTest(unittest.TestCase):
    def run_one(self, kind: str, method: str) -> list[tuple[int, int]]:
        srv = Service(kind)
        self.addCleanup(srv.close)
        c = OliviaDbClient(srv.url, token="t")
        self.addCleanup(c.close)
        c.request(method, "/v1/x", {} if method == "POST" else None)
        return srv.seen

    def test_the_next_try_after_a_node_that_does_not_serve_is_a_new_connection(self) -> None:
        for kind in ("unavailable", "shutting-down"):
            for method in ("GET", "POST"):
                self.assertEqual(self.run_one(kind, method), [(0, 503), (1, 200)], f"{kind} {method}")

    def test_a_busy_node_keeps_its_connection(self) -> None:
        srv = Service("busy")
        self.addCleanup(srv.close)
        c = OliviaDbClient(srv.url, token="t", retries=2, retry_for=0)
        self.addCleanup(c.close)
        with self.assertRaises(UnavailableError):
            c.request("GET", "/v1/x")
        self.assertEqual({n for n, _ in srv.seen}, {0})


if __name__ == "__main__":
    unittest.main()
