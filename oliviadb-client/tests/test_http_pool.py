# SPDX-License-Identifier: Apache-2.0
"""HTTP keep-alive of ``OliviaDbClient`` (OliviaDB/oliviadb#152): the client reuses its connections
(a request used to open a TCP and TLS connection of its own), and the retry-safety rules still hold:
a request that never left is not counted as sent, a write that was sent and got no answer is
outcome-unknown and never goes again. Against in-process HTTP/1.1 nodes (tests/test_robustness.py's
``Node``) that count the connections they accept."""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import oliviadb
from oliviadb import OliviaDbClient, OutcomeUnknownError
from test_robustness import Node


class Counted:
    """A node that counts the connections it accepts and can drop them."""

    def __init__(self, handler, context=None):
        self.node = Node(handler, context)
        self.url = self.node.url
        self.conns = 0
        self.socks = []
        orig = self.node.server.get_request

        def get_request():
            s, a = orig()
            self.conns += 1
            self.socks.append(s)
            return s, a

        self.node.server.get_request = get_request

    def drop(self):
        import contextlib
        import socket

        for s in self.socks:
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)

    def close(self):
        self.node.close()


def ok(_n, _r):
    return 200, {"ok": True}


class PoolTest(unittest.TestCase):
    def node(self, handler=ok):
        n = Counted(handler)
        self.addCleanup(n.close)
        return n

    def client(self, n, **kw):
        c = OliviaDbClient(n.url, api_key="k", timeout=2.0, retries=1, **kw)
        self.addCleanup(c.close)
        return c

    def test_requests_reuse_one_connection(self):
        n = self.node()
        c = self.client(n)
        for _ in range(20):
            self.assertEqual(c.request("GET", "/v1/x"), {"ok": True})
        self.assertEqual(c.request("POST", "/v1/txn", {"ops": []}), {"ok": True})
        self.assertEqual(n.node.n, 21)
        self.assertEqual(n.conns, 1, "21 requests, one connection")

    def test_pool_size_zero_is_a_connection_per_request(self):
        n = self.node()
        c = self.client(n, pool_size=0)
        for _ in range(3):
            c.request("GET", "/v1/x")
        self.assertEqual(n.conns, 3)

    def test_threads_share_a_bounded_set_of_connections(self):
        n = self.node()
        c = self.client(n)

        def work():
            for _ in range(25):
                c.request("GET", "/v1/x")

        ts = [threading.Thread(target=work) for _ in range(4)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(n.node.n, 100)
        self.assertLessEqual(n.conns, 4, "no more connections than threads at a time")

    def test_a_connection_the_server_closed_is_not_used_again_and_nothing_is_lost(self):
        n = self.node()
        c = self.client(n)
        c.request("GET", "/v1/x")
        n.drop()  # a restart, or the server's idle timeout
        time.sleep(0.2)
        self.assertEqual(c.request("POST", "/v1/txn", {"ops": []}), {"ok": True})
        self.assertEqual(n.node.n, 2, "the write was sent once")
        self.assertEqual(n.conns, 2)

    def test_a_connection_idle_for_too_long_is_not_reused(self):
        n = self.node()
        c = self.client(n)
        c.request("GET", "/v1/x")
        old = oliviadb.POOL_IDLE_SECONDS
        oliviadb.POOL_IDLE_SECONDS = 0.05
        self.addCleanup(setattr, oliviadb, "POOL_IDLE_SECONDS", old)
        time.sleep(0.15)
        c.request("GET", "/v1/x")
        self.assertEqual(n.conns, 2)

    def test_a_write_that_got_no_answer_on_a_kept_connection_is_outcome_unknown_and_not_sent_again(self):
        # The second request is received and the connection closed without an answer: the write
        # may have been applied, so it is not sent again (on any connection).
        n = self.node(lambda i, _r: (200, {"ok": True}) if i == 0 else None)
        c = self.client(n)
        c.request("GET", "/v1/x")
        with self.assertRaises(OutcomeUnknownError):
            c.request("POST", "/v1/txn", {"ops": []})
        self.assertEqual(n.node.n, 2, "sent once")

    def test_close_closes_the_idle_connections(self):
        n = self.node()
        c = self.client(n)
        c.request("GET", "/v1/x")
        self.assertEqual(len(c._pools[0]._idle), 1)
        c.close()
        self.assertEqual(c._pools[0]._idle, [])


if __name__ == "__main__":
    unittest.main()
