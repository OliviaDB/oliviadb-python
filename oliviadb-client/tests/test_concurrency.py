# SPDX-License-Identifier: Apache-2.0
"""What the docstrings of NativeClient, OliviaDbClient and Db promise about threads and lifecycle.

Against an in-process server that speaks the handshake of spec native-protocol.md section 3 (HELLO
and AUTH, then READY and AUTH_OK) and answers each REQUEST with a JSON frame: a quiet connection
sends PING (section 3, "Clients send PING to keep a quiet connection open"), close() ends it for
every caller, a client nobody holds any more is closed, and a request on a connection the server
closed fails at once. Against the live server (tools/test-server.sh): many threads on one client
run transactions and reads at the same time on records of their own, and every answer is the one
for that thread's request. Every wait is bounded."""

import gc
import os
import queue
import socket
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError, UnavailableError
from oliviadb.dsl import Db, Path
from oliviadb.native import NativeClient

LIMIT = 10.0
THREADS = 8
ROUNDS = 25


def _frame(op, stream, body):
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def _read_frame(c):
    """(op, stream) of a frame, or None at the client's end of file."""

    def exact(n):
        b = b""
        while len(b) < n:
            x = c.recv(n - len(b))
            if not x:
                return None
            b += x
        return b

    h = exact(4)
    if h is None:
        return None
    f = exact(int.from_bytes(h, "big"))
    if f is None:
        return None
    return f[0], int.from_bytes(f[2:6], "big")


def server(close_at_once=False):
    """A server for one connection; what it sees goes to the queue: "request", "ping", "eof"."""
    ls = socket.create_server(("127.0.0.1", 0))
    seen = queue.Queue()

    def serve():
        c, _ = ls.accept()
        ls.close()
        c.settimeout(30)
        with c:
            _read_frame(c)  # HELLO
            _read_frame(c)  # AUTH
            # READY: version 1, server name, max_frame, no options; AUTH_OK: tenant, principal.
            c.sendall(_frame(0x02, 1, bytes([0, 1, 4]) + b"test" + (1 << 20).to_bytes(4, "big") + b"\x00"))
            c.sendall(_frame(0x04, 1, b"\x01t\x01p"))
            if close_at_once:
                c.shutdown(socket.SHUT_RDWR)
                seen.put("eof")
                return
            while True:
                f = _read_frame(c)
                if f is None:
                    seen.put("eof")
                    return
                op, stream = f
                if op == 0x10:
                    seen.put("request")
                    j = b'{"ok":true}'
                    c.sendall(_frame(0x13, stream, (200).to_bytes(2, "big") + bytes([len(j)]) + j))
                elif op == 0x21:
                    seen.put("ping")

    threading.Thread(target=serve, daemon=True).start()
    return ls.getsockname()[1], seen


class LifecycleTest(unittest.TestCase):
    def test_a_quiet_connection_sends_ping(self):
        port, seen = server()
        with NativeClient.connect_tcp("127.0.0.1", port, "token", "k") as n:
            n.keepalive(0.05)
            self.assertEqual(seen.get(timeout=LIMIT), "ping")
        self.assertEqual(seen.get(timeout=LIMIT), "eof")

    def test_close_ends_the_connection_for_every_caller(self):
        port, seen = server()
        n = NativeClient.connect_tcp("127.0.0.1", port, "token", "k").keepalive(None)
        self.assertEqual(n.write("POST", "Shelf/x", {}), (200, {"ok": True}))
        self.assertEqual(seen.get(timeout=LIMIT), "request")
        n.close()
        self.assertEqual(seen.get(timeout=LIMIT), "eof")
        self.assertTrue(n.closed)
        with self.assertRaisesRegex(OliviaDbError, "closed by the client"):
            n.write("POST", "Shelf/x", {})

    def test_a_client_nobody_holds_is_closed(self):
        port, seen = server()
        n = NativeClient.connect_tcp("127.0.0.1", port, "token", "k").keepalive(None)
        del n
        gc.collect()
        self.assertEqual(seen.get(timeout=LIMIT), "eof")

    def test_a_request_on_a_connection_the_server_closed_fails(self):
        port, seen = server(close_at_once=True)
        n = NativeClient.connect_tcp("127.0.0.1", port, "token", "k")
        self.assertEqual(seen.get(timeout=LIMIT), "eof")
        t0 = time.monotonic()
        while not n.closed:
            self.assertLess(time.monotonic() - t0, LIMIT, "the client did not notice the closed connection")
            time.sleep(0)
        with ThreadPoolExecutor(1) as ex:
            f = ex.submit(n.write, "POST", "Shelf/x", {})
            # The request never left the client: not done, so sending it again is safe.
            with self.assertRaises(UnavailableError):
                f.result(timeout=LIMIT)


URL = os.environ.get("OLIVIADB_SERVER_URL")
ADDR = os.environ.get("OLIVIADB_NATIVE_ADDR")


def run_tag():
    return format((time.time_ns() ^ os.getpid()) & 0xFFFFFFFF, "08x")


def in_threads(work):
    """THREADS threads at once, each ROUNDS rounds one after another; the first failure is raised."""
    with ThreadPoolExecutor(THREADS) as ex:
        fs = [ex.submit(lambda t=t: [work(t, r) for r in range(ROUNDS)]) for t in range(THREADS)]
        for f in fs:
            f.result(timeout=120)


@unittest.skipUnless(ADDR, "OLIVIADB_NATIVE_ADDR not set")
class NativeThreadsTest(unittest.TestCase):
    def test_one_native_client_serves_many_threads(self):
        host, port = ADDR.split(":")
        key = os.environ["OLIVIADB_API_KEY"]
        if os.environ.get("OLIVIADB_NATIVE_TLS") == "1":
            n = NativeClient.connect_tls(host, int(port), "token", key, ca_file=os.environ["OLIVIADB_CA_FILE"])
        else:
            n = NativeClient.connect_tcp(host, int(port), "token", key)
        db = Db(n)
        run = run_tag()

        def work(t, r):
            id_ = f"{run}n{t:x}{r:02d}"
            label = f"t{t} r{r}"
            isbn = id_ + "b"
            st, body = n.txn(
                {
                    "ops": [
                        {"op": "insert", "path": f"Shelf/{id_}", "fields": {"label": label, "count": r}},
                        {
                            "op": "insert",
                            "path": f"Shelf/{id_}/Book/{isbn}",
                            "fields": {"title": label, "price": "1.00"},
                        },
                    ]
                }
            )
            self.assertEqual(st, 200, body)
            tree = n.get(f"Shelf/{id_}", {"tree": "true"}).to_json(False)
            self.assertEqual(tree["fields"]["label"], label, tree)
            self.assertEqual(tree["children"]["Book"][0]["fields"]["title"], label, tree)
            node = db.get_untyped(Path.root("Shelf").key(id_))
            self.assertEqual((node.fields["label"], int(node.fields["count"])), (label, r))
            hit = n.lookup("book_by_isbn", {"key": isbn}).nodes()[0]
            self.assertEqual(hit.segment(), id_)

        with n:
            in_threads(work)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class HttpThreadsTest(unittest.TestCase):
    def test_one_http_client_serves_many_threads(self):
        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        db = Db(c)
        run = run_tag()

        def work(t, r):
            id_ = f"{run}h{t:x}{r:02d}"
            label = f"t{t} r{r}"
            c.request(
                "POST",
                "/v1/txn",
                {
                    "ops": [
                        {"op": "insert", "path": f"Shelf/{id_}", "fields": {"label": label, "count": r}},
                        {"op": "insert", "path": f"Shelf/{id_}/Log", "fields": {"note": label}},
                    ]
                },
            )
            tree = c.request("GET", f"/v1/aggregates/Shelf/{id_}?tree=true")
            self.assertEqual(tree["fields"]["label"], label, tree)
            self.assertEqual(tree["children"]["Log"][0]["fields"]["note"], label, tree)
            node = db.get_untyped(Path.root("Shelf").key(id_))
            self.assertEqual(int(node.fields["count"]), r)

        in_threads(work)


if __name__ == "__main__":
    unittest.main()
