# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#394: a request body carries non-ASCII text as UTF-8, not as \\uXXXX escapes
(6 bytes per character, 12 for an emoji), so the server's limit on the body (1 MiB) is reached
at the size of the text in UTF-8. The expected size is what RFC 8259 section 8.1 requires of a
JSON text (UTF-8) and json.dumps(ensure_ascii=False) writes; the test reads the bytes a client
sends to a local socket."""

import http.server
import json
import os
import sys
import threading
import unittest
from typing import ClassVar

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient


class Handler(http.server.BaseHTTPRequestHandler):
    seen: ClassVar[list[bytes]] = []

    def do_POST(self):
        Handler.seen.append(self.rfile.read(int(self.headers["content-length"])))
        body = b'{"key":"k","version":1}'
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


class Utf8Body(unittest.TestCase):
    def test_non_ascii_text_is_sent_as_utf8(self):
        srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            c = OliviaDbClient(f"http://127.0.0.1:{srv.server_port}", api_key="k")
            for text in ("я" * 1000, "\U0001f600" * 1000):
                Handler.seen.clear()
                c.state_append(["x"], text)
                body = Handler.seen[0]
                self.assertEqual(json.loads(body)["value"], text)
                self.assertLess(len(body), len(text.encode()) + 100)
        finally:
            srv.shutdown()


if __name__ == "__main__":
    unittest.main()
