# SPDX-License-Identifier: Apache-2.0
"""The time limit of a native connection (OliviaDB/oliviadb#106): the ``timeout`` of ``connect_tcp``
also bounds a write after the handshake. A server that completes the handshake and stops reading
must not hold a request, and the connection's write lock, for ever: the request fails with
``OutcomeUnknownError`` (part of the frame was sent) and the connection is closed, since the next
frame would follow a partial one. Handshake bytes: spec ``native-protocol.md`` section 3."""

import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OutcomeUnknownError
from oliviadb.native import NativeClient


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def read_frame(s: socket.socket) -> bytes:
    n = int.from_bytes(s.recv(4, socket.MSG_WAITALL), "big")
    return s.recv(n, socket.MSG_WAITALL)


class WriteTimeout(unittest.TestCase):
    def test_a_write_to_a_peer_that_stopped_reading_times_out_and_closes_the_connection(self):
        lst = socket.socket()
        lst.bind(("127.0.0.1", 0))
        lst.listen(1)
        port = lst.getsockname()[1]
        done = threading.Event()

        def serve():
            s, _ = lst.accept()
            read_frame(s)
            read_frame(s)
            ready = b"\x00\x01\x04test" + (64 << 20).to_bytes(4, "big") + b"\x00"
            s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
            done.wait(60)  # never reads again
            s.close()

        threading.Thread(target=serve, daemon=True).start()
        c = NativeClient.connect_tcp("127.0.0.1", port, "token", "k", timeout=0.5)
        out: list[object] = []

        def write():
            t0 = time.monotonic()
            try:
                c.write("POST", "Note/N1", {"text": "x" * (24 << 20)})
                out.append("sent")
            except Exception as e:
                out.append(e)
            out.append(time.monotonic() - t0)

        t = threading.Thread(target=write, daemon=True)
        t.start()
        t.join(20)
        done.set()
        self.assertFalse(t.is_alive(), "the write must time out, not wait for ever")
        self.assertIsInstance(out[0], OutcomeUnknownError, out)
        self.assertLess(out[1], 15)
        self.assertTrue(c.closed, "a partly written frame ends the connection")
        c.close()
        lst.close()


if __name__ == "__main__":
    unittest.main()
