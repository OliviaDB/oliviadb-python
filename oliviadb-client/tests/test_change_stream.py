# SPDX-License-Identifier: Apache-2.0
"""The change stream (spec ``sdk-dsl.md`` 8, OliviaDB/oliviadb#333): credit granted as records are
taken, the client's own bound against a server without credit, and the named error of a position that
expired. In-process peers that answer as the spec says."""

import os
import queue
import socket
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbError, PositionExpired
from oliviadb.dsl import _named
from oliviadb.native import NativeClient


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def read_frame(s: socket.socket) -> tuple[int, int, bytes]:
    n = int.from_bytes(s.recv(4, socket.MSG_WAITALL), "big")
    f = s.recv(n, socket.MSG_WAITALL)
    return f[0], int.from_bytes(f[2:6], "big"), f[6:]


def lp(s: str) -> bytes:
    return bytes([len(s)]) + s.encode()


class Credit(unittest.TestCase):
    def server(self, features: str, changes: int):
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(1)
        self.addCleanup(lst.close)
        seen: queue.Queue = queue.Queue()

        def serve() -> None:
            s, _ = lst.accept()
            read_frame(s)
            read_frame(s)
            opts = b"\x01" + lp("features") + lp(features)
            ready = b"\x00\x01" + lp("test") + (1 << 20).to_bytes(4, "big") + opts
            s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
            _, stream, body = read_frame(s)
            seen.put(("request", body))
            s.sendall(b"".join(frame(0x15, stream, b"\x00") for _ in range(changes)))
            try:
                while True:
                    op, _, b = read_frame(s)
                    seen.put((op, b))
            except (OSError, IndexError):
                pass

        threading.Thread(target=serve, daemon=True).start()
        c = NativeClient.connect_tcp("127.0.0.1", lst.getsockname()[1], "token", "k")
        self.addCleanup(c.close)
        return c, seen

    def test_credit_is_the_buffer_and_is_given_back_as_records_are_taken(self):
        c, seen = self.server("limits,watch.start-ack", 8)
        ch = c.changes(["Note/*"], "now", 4)
        _, request = seen.get(timeout=10)
        self.assertIn(lp("credit") + lp("4"), request)
        with self.assertRaises(queue.Empty):
            seen.get(timeout=0.2)  # nothing granted before a record is taken
        next(ch)
        with self.assertRaises(queue.Empty):
            seen.get(timeout=0.2)  # one record is less than half of the buffer
        next(ch)
        self.assertEqual(seen.get(timeout=10), (0x23, b"\x02"))

    def test_a_server_without_credit_is_not_sent_it_and_the_queue_is_bounded(self):
        import oliviadb.native as native

        old = native.CHANGE_BUFFER_WITHOUT_CREDIT
        native.CHANGE_BUFFER_WITHOUT_CREDIT = 10
        self.addCleanup(setattr, native, "CHANGE_BUFFER_WITHOUT_CREDIT", old)
        c, seen = self.server("limits", 50)
        ch = c.changes(["Note/*"], "now", 4)
        _, request = seen.get(timeout=10)
        self.assertNotIn(lp("credit"), request)
        for _ in range(10):
            next(ch)
        with self.assertRaises(OliviaDbError) as e:
            next(ch)
        self.assertIn("change buffer full", str(e.exception))


class Expired(unittest.TestCase):
    def test_a_410_of_a_stream_is_position_expired(self):
        body = {
            "type": "https://olivia-db.com/problems/gone",
            "status": 410,
            "reason": "position-expired",
            "position": "agg_1",
            "oldest_position": "agg_9",
        }
        e = OliviaDbError.of(410, body)
        self.assertIsInstance(e, PositionExpired)
        self.assertEqual((e.position, e.oldest_position), ("agg_1", "agg_9"))
        # A server older than 0.7 says only `gone`: the stream names it all the same.
        old = OliviaDbError.of(410, {"type": "https://olivia-db.com/problems/gone", "status": 410})
        e = _named(old, "agg_1")
        self.assertIsInstance(e, PositionExpired)
        self.assertEqual((e.position, e.oldest_position), ("agg_1", None))


if __name__ == "__main__":
    unittest.main()
