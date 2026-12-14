# SPDX-License-Identifier: Apache-2.0
"""A body the server refuses (413) is a 413, not "may have been applied" (OliviaDB/oliviadb#167,
item 2). The server here answers and closes before it has read the body, as a server with a body
limit does; the client's send then fails with EPIPE or a reset, and the answer is still there.
The rule is the network API's retry contract: an answer that says "not done" ends the request."""

import json
import os
import socket
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError, OutcomeUnknownError

PROBLEM = json.dumps(
    {
        "type": "https://olivia-db.com/problems/payload-too-large",
        "title": "too large",
        "detail": "body",
        "retryable": False,
    }
).encode()


def refusing_server(answer: bool):
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)

    def run():
        while True:
            try:
                c, _ = srv.accept()
            except OSError:
                return
            buf = b""
            while b"\r\n\r\n" not in buf:
                d = c.recv(4096)
                if not d:
                    break
                buf += d
            if answer:
                c.sendall(
                    b"HTTP/1.1 413 Payload Too Large\r\nContent-Type: application/problem+json\r\n"
                    b"Connection: close\r\nContent-Length: %d\r\n\r\n" % len(PROBLEM) + PROBLEM
                )
            c.close()

    threading.Thread(target=run, daemon=True).start()
    return srv, srv.getsockname()[1]


class BigBody(unittest.TestCase):
    def test_refusal_is_read_before_the_send_failure_counts(self):
        srv, port = refusing_server(True)
        self.addCleanup(srv.close)
        c = OliviaDbClient(f"http://127.0.0.1:{port}", token="k", retries=1)
        with self.assertRaises(OliviaDbError) as cm:
            c.state_put(["big"], "k", {"c": "x" * 8_000_000})
        self.assertNotIsInstance(cm.exception, OutcomeUnknownError)
        self.assertEqual(cm.exception.status, 413)

    def test_no_answer_stays_unknown(self):
        srv, port = refusing_server(False)
        self.addCleanup(srv.close)
        c = OliviaDbClient(f"http://127.0.0.1:{port}", token="k", retries=1)
        with self.assertRaises(OutcomeUnknownError):
            c.state_put(["big"], "k", {"c": "x" * 8_000_000})


if __name__ == "__main__":
    unittest.main()
