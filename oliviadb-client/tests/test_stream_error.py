# SPDX-License-Identifier: Apache-2.0
"""The server's ``error`` event, with which it ends a stream (a drain at SIGTERM), is raised, never
handed out as a change (OliviaDB/oliviadb#939)."""

from __future__ import annotations

import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import oliviadb

STREAM = (
    b'event: started\ndata: {"position":"p0"}\n\n'
    b'id: p1\ndata: {"path":"Shelf/a"}\n\n'
    b'event: error\ndata: {"title":"shutting down","status":503,"retryable":true}\n\n'
)


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.end_headers()
        self.wfile.write(STREAM)

    def log_message(self, *args: object) -> None:
        pass


class StreamErrorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.client = oliviadb.OliviaDbClient(f"http://127.0.0.1:{self.server.server_address[1]}", api_key="k")

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_change_stream_ends_with_the_problem(self) -> None:
        with self.client.change_stream(["Shelf/*"], "start") as changes:
            self.assertEqual(next(changes).id, "p1")
            with self.assertRaises(oliviadb.OliviaDbError) as e:
                next(changes)
            self.assertEqual(e.exception.status, 503)

    def test_watch_events_end_with_the_problem(self) -> None:
        seen = []
        with self.assertRaises(oliviadb.OliviaDbError):
            for event in self.client.events("w"):
                seen.append(event.data.get("path", "started"))
        self.assertEqual(seen, ["started", "Shelf/a"])


if __name__ == "__main__":
    unittest.main()
