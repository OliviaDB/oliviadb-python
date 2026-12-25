# SPDX-License-Identifier: Apache-2.0
"""What the clients do when the server refuses, does not answer, or goes away (OliviaDB/oliviadb#39,
#41, #44, #51; the Java client's HttpRetryTest, NativeFailuresTest and NativePoolTest are the same
cases), against in-process servers: HTTP nodes written here so that each answer of the network
API's retry contract can be given on purpose, and a native server that speaks the handshake of spec
native-protocol.md section 3 and answers as the test says."""

import concurrent.futures
import contextlib
import http.server
import json
import os
import queue
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from unittest import mock

from oliviadb import (
    ConflictError,
    ForbiddenError,
    InvalidRequestError,
    NotFoundError,
    OliviaDbClient,
    OliviaDbError,
    OutcomeUnknownError,
    PreconditionFailedError,
    UnavailableError,
)
from oliviadb.native import NativeClient, ReconnectingNativeClient

LIMIT = 10.0


class Node:
    """An HTTP node; ``handler(n, request)`` answers: ``(status, body)`` or ``None`` to close the
    connection without answering (``"silent"`` to say nothing)."""

    def __init__(self, handler, context=None):
        self.n = 0
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def handle_one(self):
                length = int(self.headers.get("content-length") or 0)
                if length:
                    self.rfile.read(length)
                if self.path == "/v1/capabilities":
                    # Asked once before the first write (test_txn_id.py); not one of the requests counted.
                    data = b'{"features": [], "limits": {}}'
                    self.send_response(200)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                n = outer.n
                outer.n += 1
                r = handler(n, self)
                if r is None:
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                if r == "silent":
                    time.sleep(3)
                    return
                status, body, *more = r
                data = json.dumps(body).encode()
                self.send_response(status)
                for k, v in (more[0] if more else {}).items():
                    self.send_header(k, v)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = do_PATCH = do_DELETE = handle_one

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        if context is not None:
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        scheme = "https" if context is not None else "http"
        self.url = f"{scheme}://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def problem(status, kind, **more):
    return {
        "type": f"https://olivia-db.com/problems/{kind}",
        "title": "t",
        "status": status,
        "detail": "d",
        "retryable": False,
        **more,
    }


def dead_url():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return f"http://127.0.0.1:{port}"


def client(urls, **kw):
    kw.setdefault("timeout", 2.0)
    return OliviaDbClient(urls, api_key="k", retries=2, **kw)


class HttpTest(unittest.TestCase):
    def test_refusals_are_errors_of_a_kind_with_the_problems_members(self):
        members = {
            "index": "by_name",
            "existing": "Shelf/s1",
            "grant": "g1",
            "limit": 50,
            "field": "label",
            "target": "Customer/C1",
        }
        for status, kind, cls in [
            (404, "not-found", NotFoundError),
            (409, "conflict", ConflictError),
            (412, "precondition-failed", PreconditionFailedError),
            (403, "forbidden", ForbiddenError),
            (422, "invalid-request", InvalidRequestError),
            (504, "outcome-unknown", OutcomeUnknownError),
        ]:
            n = Node(lambda _n, _r, s=status, k=kind: (s, problem(s, k, **members)))
            self.addCleanup(n.close)
            with self.assertRaises(cls) as c:
                client(n.url).request("POST", "/v1/txn", {})
            e = c.exception
            self.assertEqual(
                (e.index, e.existing, e.grant, e.limit, e.field, e.target),
                ("by_name", "Shelf/s1", "g1", 50, "label", "Customer/C1"),
            )
            self.assertEqual(n.n, 1, "not sent again")
        n = Node(lambda _n, _r: (409, problem(409, "conflict", limit={"x": 1}, index=5)))
        self.addCleanup(n.close)
        with self.assertRaises(ConflictError) as c:
            client(n.url).request("POST", "/v1/txn", {})
        self.assertEqual((c.exception.limit, c.exception.index), (None, None))

    def test_a_refusal_says_which_operation_it_came_from_and_why(self):
        # op_index and reason: spec native-protocol.md 4.11.
        n = Node(lambda _n, _r: (409, problem(409, "conflict", op_index=2, reason="unique-index")))
        self.addCleanup(n.close)
        with self.assertRaises(ConflictError) as c:
            client(n.url).request("POST", "/v1/txn", {})
        self.assertEqual((c.exception.op_index, c.exception.reason), (2, "unique-index"))
        m = Node(lambda _n, _r: (409, problem(409, "conflict", op_index=-1, reason=7)))
        self.addCleanup(m.close)
        with self.assertRaises(ConflictError) as c:
            client(m.url).request("POST", "/v1/txn", {})
        self.assertEqual((c.exception.op_index, c.exception.reason), (None, None))

    def test_a_write_that_was_sent_and_got_no_answer_is_outcome_unknown_and_never_goes_to_the_next_node(self):
        a = Node(lambda _n, _r: None)
        b = Node(lambda _n, _r: (200, {"results": [], "version": 1}))
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        with self.assertRaises(OutcomeUnknownError) as c:
            client([a.url, b.url]).request("POST", "/v1/txn", {})
        self.assertEqual(c.exception.status, 504)
        self.assertIsNotNone(c.exception.__cause__, "the transport failure is kept as the cause")
        self.assertEqual((a.n, b.n), (1, 0))

    def test_a_read_that_got_no_answer_goes_to_the_next_node(self):
        a = Node(lambda _n, _r: None)
        b = Node(lambda _n, _r: (200, {"path": "Shelf/s1"}))
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        self.assertEqual(client([a.url, b.url]).request("GET", "/v1/aggregates/Shelf/s1"), {"path": "Shelf/s1"})
        self.assertEqual((a.n, b.n), (1, 1))

    def test_remember_with_a_step_id_is_sent_again_and_without_one_it_is_not(self):
        keys = []

        def first_loses(n, r):
            keys.append(r.headers.get("idempotency-key"))
            return None if n == 0 else (200, {"wts": "1"})

        a = Node(first_loses)
        b = Node(lambda _n, _r: (200, {"wts": "1"}))
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        self.assertEqual(client([a.url, b.url]).remember("t", "x", step_id="s-1"), {"wts": "1"})
        self.assertEqual(keys, ["s-1"])
        self.assertEqual(b.n, 1)
        lost = Node(lambda _n, _r: None)
        other = Node(lambda _n, _r: (200, {"wts": "1"}))
        self.addCleanup(lost.close)
        self.addCleanup(other.close)
        with self.assertRaises(OutcomeUnknownError):
            client([lost.url, other.url]).remember("t", "x")
        self.assertEqual(other.n, 0)

    def test_a_node_that_is_down_is_passed_over_and_with_none_left_the_failure_is_an_oliviadb_error(self):
        b = Node(lambda _n, _r: (201, {"path": "Shelf/s2", "version": 6}))
        self.addCleanup(b.close)
        # A write that was not sent anywhere is safe to send to the next node.
        self.assertEqual(
            client([dead_url(), b.url]).request("POST", "/v1/aggregates/Shelf", {"fields": {}}),
            {"path": "Shelf/s2", "version": 6},
        )
        with self.assertRaises(UnavailableError) as c:
            client(dead_url()).request("GET", "/v1/aggregates/Shelf/s1")
        self.assertIsInstance(c.exception.__cause__, OSError)

    def test_a_failover_that_takes_longer_than_a_few_attempts_is_waited_for(self):
        # Issue 158: with the primary dead and the standby answering 503 retryable (naming the dead
        # primary) until it is promoted, three retries gave up before the promotion.
        dead = dead_url()
        t_ok = time.monotonic() + 1.5

        def standby(_n, _r):
            if time.monotonic() < t_ok:
                return (
                    503,
                    problem(503, "unavailable", retryable=True),
                    {"oliviadb-primary": dead, "Retry-After": "0.1"},
                )
            return 200, {"ok": True}

        b = Node(standby)
        self.addCleanup(b.close)
        self.assertEqual(client([dead, b.url], retry_for=15).request("GET", "/v1/x"), {"ok": True})
        # `retry_for=0` is the count alone, which gives up first.
        t_ok = time.monotonic() + 1.5
        with self.assertRaises(UnavailableError):
            client([dead, b.url], retry_for=0).request("GET", "/v1/x")

    def test_a_request_that_waits_too_long_ends_at_the_timeout(self):
        a = Node(lambda _n, _r: "silent")
        self.addCleanup(a.close)
        t0 = time.monotonic()
        with self.assertRaises(OutcomeUnknownError):
            client(a.url, timeout=0.3).request("POST", "/v1/txn", {})
        self.assertLess(time.monotonic() - t0, 3.0)
        self.assertEqual(a.n, 1, "sent once")

    def test_a_closed_client_refuses_requests(self):
        a = Node(lambda _n, _r: (200, {}))
        self.addCleanup(a.close)
        with client(a.url) as c:
            c.request("GET", "/v1/x")
        with self.assertRaises(UnavailableError):
            c.request("GET", "/v1/x")
        self.assertEqual(a.n, 1)

    @unittest.skipUnless(shutil.which("openssl"), "openssl is not available")
    def test_ca_file_a_server_with_a_certificate_of_its_own_is_trusted(self):
        d = tempfile.mkdtemp(prefix="oliviadb-ca-")
        self.addCleanup(shutil.rmtree, d, True)
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                f"{d}/k.pem",
                "-out",
                f"{d}/c.pem",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost,IP:127.0.0.1",
            ],
            check=True,
            capture_output=True,
        )
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(f"{d}/c.pem", f"{d}/k.pem")
        n = Node(lambda _n, _r: (200, {"ok": True}), ctx)
        self.addCleanup(n.close)
        self.assertEqual(client(n.url, ca_file=f"{d}/c.pem").request("GET", "/v1/x"), {"ok": True})
        with self.assertRaises(OliviaDbError):
            client(n.url).request("GET", "/v1/x")


def frame(op, stream, body):
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


def varint(n):
    out = bytearray()
    while True:
        low = n & 0x7F
        n >>= 7
        out.append(low if n == 0 else low | 0x80)
        if n == 0:
            return bytes(out)


def status_body(st, retryable=None, kind="x"):
    more = {} if retryable is None else {"retryable": retryable}
    j = json.dumps(
        {"ok": True}
        if st < 300
        else {
            "type": f"https://olivia-db.com/problems/{kind}",
            "status": st,
            "detail": "d",
            "index": "by_name",
            "limit": 50,
            **more,
        }
    ).encode()
    return st.to_bytes(2, "big") + varint(len(j)) + j


def read_exact(s, n):
    b = b""
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c:
            return None
        b += c
    return b


class NativeServer:
    """The n-th connection behaves as ``mode(n)`` says: ok, json409, error404, silent or close."""

    def __init__(self, mode, max_frame=1 << 20, max_streams=None):
        self.mode = mode
        self.max_frame = max_frame
        self.max_streams = max_streams
        self.inflight = 0
        self.peak = 0
        self.lock = threading.Lock()
        self.connections = 0
        self.requests = 0
        self.socks = []
        self.l = socket.socket()
        self.l.bind(("127.0.0.1", 0))
        self.l.listen(16)
        self.port = self.l.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                s, _ = self.l.accept()
            except OSError:
                return
            self.socks.append(s)
            m = self.mode(self.connections)
            self.connections += 1
            threading.Thread(target=self.serve, args=(s, m), daemon=True).start()

    def serve(self, s, mode):
        def read():
            h = read_exact(s, 4)
            if h is None:
                return None
            f = read_exact(s, int.from_bytes(h, "big"))
            return None if f is None else (f[0], int.from_bytes(f[2:6], "big"))

        try:
            for _ in range(2):
                if read() is None:
                    return
            options = bytes([0])
            if self.max_streams is not None:
                v = str(self.max_streams).encode()
                options = bytes([1, 11]) + b"max_streams" + bytes([len(v)]) + v
            ready = bytes([0, 1, 4]) + b"test" + self.max_frame.to_bytes(4, "big") + options
            s.sendall(frame(0x02, 1, ready) + frame(0x04, 1, bytes([1, 0x74, 1, 0x70])))
            while True:
                f = read()
                if f is None:
                    return
                op, stream = f
                if op != 0x10:
                    continue
                self.requests += 1
                if mode == "ok":
                    s.sendall(frame(0x13, stream, status_body(200)))
                elif mode == "json409":
                    s.sendall(frame(0x13, stream, status_body(409)))
                elif mode == "error404":
                    s.sendall(frame(0x14, stream, status_body(404)))
                elif mode == "slow":
                    # 200 after 40 ms; 429 for a request over the READY `max_streams`.
                    with self.lock:
                        self.inflight += 1
                        now = self.inflight
                        self.peak = max(self.peak, now)

                    def later(stream=stream, now=now):
                        time.sleep(0.04)
                        with self.lock:
                            self.inflight -= 1
                            s.sendall(
                                frame(
                                    0x13,
                                    stream,
                                    status_body(429 if self.max_streams and now > self.max_streams else 200),
                                )
                            )

                    threading.Thread(target=later, daemon=True).start()
                elif mode == "close":
                    s.shutdown(socket.SHUT_RDWR)
                    return
                elif mode == "busy_twice":
                    # 503 busy (spec server-limits.md section 8): not carried out, then served.
                    if self.requests <= 2:
                        s.sendall(frame(0x14, stream, status_body(503, True, "busy")))
                    else:
                        s.sendall(frame(0x13, stream, status_body(200)))
                elif mode == "busy_always":
                    s.sendall(frame(0x14, stream, status_body(503, True, "busy")))
                elif mode == "busy_non_retryable":
                    s.sendall(frame(0x14, stream, status_body(503, False, "busy")))
                elif mode == "refuse503_open":
                    s.sendall(frame(0x14, stream, status_body(503, False)))
                elif mode == "refuse503retry_open":
                    # The same refusal, on a connection that stays up: the client must not wait for it to end.
                    s.sendall(frame(0x14, stream, status_body(503, True)))
                elif mode in ("refuse503", "refuse503retry"):
                    # A refusal by the server (nothing was applied), then the connection ends.
                    s.sendall(frame(0x14, stream, status_body(503, mode == "refuse503retry")))
                    s.shutdown(socket.SHUT_RDWR)
                    return
        except OSError:
            pass

    def drop_connections(self):
        for s in self.socks:
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)
            s.close()
        self.socks.clear()

    def close(self):
        self.drop_connections()
        self.l.close()


def connect(srv):
    return NativeClient.connect_tcp("127.0.0.1", srv.port, "token", "k").keepalive(None)


class NativeTest(unittest.TestCase):
    def serve(self, mode, **limits):
        srv = NativeServer(mode if callable(mode) else (lambda _n, m=mode: m), **limits)
        self.addCleanup(srv.close)
        return srv

    def test_a_json_frame_with_an_error_status_and_an_error_frame_are_the_same_error(self):
        for mode, cls in [("json409", ConflictError), ("error404", NotFoundError)]:
            srv = self.serve(mode)
            c = connect(srv)
            self.addCleanup(c.close)
            for call in (lambda c=c: c.write("POST", "Shelf/x", {}), lambda c=c: c.txn({})):
                with self.assertRaises(cls) as e:
                    call()
                self.assertEqual((e.exception.index, e.exception.limit), ("by_name", 50))

    def test_close_wakes_a_waiting_next_of_a_change_stream(self):
        # OliviaDB/oliviadb#110: the usual shutdown pattern, a consumer thread iterating while
        # another thread closes the stream. The server never sends a record, so the consumer
        # waits for one; closing must end the wait (StopIteration), not leave the thread blocked.
        srv = self.serve("silent")
        c = connect(srv)
        self.addCleanup(c.close)
        ch = c.changes(["Shelf"], "now")
        out = []

        def consume():
            try:
                out.append(("record", next(ch)))
            except StopIteration:
                out.append("stopped")

        t = threading.Thread(target=consume, daemon=True)
        t.start()
        time.sleep(0.3)
        self.assertTrue(t.is_alive(), "the consumer waits for a record")
        ch.close()
        t.join(timeout=5)
        self.assertFalse(t.is_alive(), "close() must wake the waiting next()")
        self.assertEqual(out, ["stopped"])
        with self.assertRaises(StopIteration):  # and so does every later one
            next(ch)
        ch.close()  # twice is fine

    def test_a_request_larger_than_max_frame_is_refused_locally_and_the_connection_goes_on(self):
        # Issue 175: the client sent it, the server closed the connection, and the caller was
        # told "outcome unknown" (and every other thread lost its connection).
        srv = self.serve("ok", max_frame=4096)
        c = connect(srv)
        self.addCleanup(c.close)
        with self.assertRaises(OliviaDbError) as e:
            c.write("POST", "Shelf/x", {"memo": "x" * 10_000})
        self.assertEqual(e.exception.status, 413)
        self.assertNotIsInstance(e.exception, OutcomeUnknownError)
        self.assertEqual(srv.requests, 0, "nothing was sent")
        self.assertFalse(c.closed)
        self.assertEqual(c.write("POST", "Shelf/x", {}), (200, {"ok": True}))

    def test_requests_in_flight_stay_within_the_max_streams_of_ready(self):
        # Issue 176: 64 threads on a connection with max_streams 8 got 429s.
        srv = self.serve("slow", max_streams=2)
        c = connect(srv)
        self.addCleanup(c.close)
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda _: c.write("POST", "Shelf/x", {}), range(8)))
        self.assertEqual({r[0] for r in results}, {200})
        self.assertLessEqual(srv.peak, 2)
        self.assertEqual(srv.requests, 8)

    def test_a_503_busy_is_sent_again_for_a_write_too(self):
        # Issue 296: seeding processes died on the first 503 busy (retryable, not carried out).
        srv = self.serve("busy_twice")
        c = connect(srv)
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        self.assertEqual(srv.requests, 3)

    def test_the_busy_pauses_are_drawn_from_their_upper_half(self):
        # So that callers refused together do not come back together (issue 262).
        srv = self.serve("busy_twice")
        c = connect(srv)
        self.addCleanup(c.close)
        with mock.patch("random.uniform", side_effect=lambda low, high: low) as drawn:
            self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        self.assertEqual([x.args for x in drawn.call_args_list], [(0.025, 0.05), (0.05, 0.1)])

    def test_a_503_busy_is_sent_again_only_for_busy_retry_seconds(self):
        srv = self.serve("busy_always")
        c = connect(srv).busy_retry(0.5)
        self.addCleanup(c.close)
        t0 = time.monotonic()
        with self.assertRaises(UnavailableError) as e:
            c.write("POST", "Shelf/x", {})
        self.assertEqual(e.exception.status, 503)
        self.assertGreater(srv.requests, 2)
        self.assertLess(time.monotonic() - t0, 3.0)
        n = srv.requests
        c.busy_retry(0)
        with self.assertRaises(UnavailableError):
            c.write("POST", "Shelf/x", {})
        self.assertEqual(srv.requests, n + 1, "no retry at 0")

    def test_non_retryable_503_is_not_retried(self):
        # Issue 296: a 503 with retryable: false (even with type busy) is raised at once.
        for mode in ("busy_non_retryable", "refuse503_open"):
            srv = self.serve(mode)
            c = connect(srv)
            self.addCleanup(c.close)
            with self.assertRaises(UnavailableError) as e:
                c.write("POST", "Shelf/x", {})
            self.assertEqual(e.exception.status, 503)
            self.assertFalse(e.exception.retryable)
            self.assertEqual(srv.requests, 1, f"{mode} must not be retried")

    def test_a_request_waiting_for_a_stream_slot_ends_at_the_timeout(self):
        # Issue 296: the wait for a max_streams slot had no limit.
        srv = self.serve("ok", max_streams=1)
        c = connect(srv).timeout(0.3)
        self.addCleanup(c.close)
        c._streams[1001] = queue.Queue()  # the one slot is taken by a request that never ends
        out = []

        def run():
            t0 = time.monotonic()
            try:
                c.write("POST", "Shelf/x", {})
            except UnavailableError as e:
                out.append((e, time.monotonic() - t0))

        th = threading.Thread(target=run, daemon=True)
        th.start()
        th.join(5)
        self.assertFalse(th.is_alive(), "the wait for a slot has no timeout")
        self.assertIn("no free stream within 0.3 s", str(out[0][0]))
        self.assertLess(out[0][1], 3.0)
        self.assertEqual(srv.requests, 0, "nothing was sent")
        self.assertFalse(c.closed)

    def test_streams_slots_go_to_the_requests_in_the_order_they_waited(self):
        # Issue 296: one of 64 threads waited 29.997 s: freed slots went to threads that came later.
        srv = self.serve("slow", max_streams=1)
        c = connect(srv).timeout(None)
        self.addCleanup(c.close)
        c._streams[1001] = queue.Queue()
        done = []
        threads = []
        for i in range(6):
            th = threading.Thread(target=lambda i=i: (c.write("POST", "Shelf/x", {}), done.append(i)), daemon=True)
            th.start()
            threads.append(th)
            deadline = time.monotonic() + 5
            while len(c._link.waiting) < i + 1 and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertEqual(len(c._link.waiting), i + 1)
        c._done(1001)
        for th in threads:
            th.join(10)
        self.assertEqual(done, list(range(6)))

    def test_many_threads_on_small_stream_limit_do_not_starve(self):
        # Issue 296: many threads sharing a small max_streams limit make fair progress; no waiter
        # stalls for a large fraction of the run.
        srv = self.serve("ok", max_streams=4)
        c = connect(srv)
        self.addCleanup(c.close)
        run_for = 1.5
        stop = time.monotonic() + run_for
        worker_max: list[float] = []
        worker_counts: list[int] = []
        lock = threading.Lock()

        def worker():
            local_max = 0.0
            local_n = 0
            while time.monotonic() < stop:
                t0 = time.monotonic()
                st, _ = c.write("POST", "Shelf/x", {})
                self.assertEqual(st, 200)
                dt = time.monotonic() - t0
                if dt > local_max:
                    local_max = dt
                local_n += 1
            with lock:
                worker_max.append(local_max)
                worker_counts.append(local_n)

        with concurrent.futures.ThreadPoolExecutor(32) as pool:
            futs = [pool.submit(worker) for _ in range(32)]
            for f in futs:
                f.result()
        self.assertEqual(len(worker_counts), 32)
        self.assertGreater(min(worker_counts), 0)
        self.assertLess(max(worker_max), 0.5, f"max request wait {max(worker_max):.3f} s in {run_for} s run")

    def test_a_request_that_gets_no_answer_ends_at_the_timeout(self):
        srv = self.serve(lambda _n: "silent")
        c = connect(srv).timeout(0.3)
        self.addCleanup(c.close)
        t0 = time.monotonic()
        with self.assertRaisesRegex(OutcomeUnknownError, "no answer within 0.3 s"):
            c.write("POST", "Shelf/x", {})
        self.assertLess(time.monotonic() - t0, 5.0)
        self.assertEqual(srv.requests, 1, "sent once")
        with self.assertRaises(UnavailableError):
            c.get("Shelf/x")
        self.assertFalse(c.closed)

    def test_a_write_whose_connection_ended_is_outcome_unknown_and_a_request_on_an_ended_one_is_unavailable(self):
        srv = self.serve("close")
        c = connect(srv)
        with self.assertRaises(OutcomeUnknownError):
            c.write("POST", "Shelf/x", {})
        with self.assertRaises(UnavailableError):
            c.write("POST", "Shelf/x", {})

    def test_a_reconnecting_client_replaces_a_connection_that_ended(self):
        srv = self.serve("ok")
        c = ReconnectingNativeClient(lambda: connect(srv))
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        srv.drop_connections()  # a restart
        time.sleep(0.3)
        self.assertEqual(c.write("POST", "Shelf/y", {})[0], 200)
        self.assertEqual((srv.connections, srv.requests), (2, 2))
        c.close()
        with self.assertRaises(UnavailableError):
            c.write("POST", "Shelf/z", {})

    def test_a_read_is_sent_again_and_a_write_that_was_sent_never_is(self):
        r = self.serve(lambda n: "close" if n == 0 else "error404")
        rc = ReconnectingNativeClient(lambda: connect(r))
        self.addCleanup(rc.close)
        with self.assertRaises(NotFoundError):
            rc.get("Shelf/x")
        self.assertEqual((r.connections, r.requests), (2, 2))
        w = self.serve(lambda n: "close" if n == 0 else "ok")
        wc = ReconnectingNativeClient(lambda: connect(w))
        self.addCleanup(wc.close)
        with self.assertRaises(OutcomeUnknownError):
            wc.write("POST", "Shelf/x", {})
        self.assertEqual(w.requests, 1)
        self.assertEqual(wc.write("POST", "Shelf/y", {})[0], 200)
        self.assertEqual((w.connections, w.requests), (2, 2))

    def test_a_write_the_server_refused_is_not_sent_again_unless_it_says_it_may_be(self):
        # The server answers 503 retryable:false and ends the connection: the client must not
        # take the ended connection for a request that never left (it was answered).
        for _ in range(20):
            r = self.serve(lambda n: "refuse503" if n == 0 else "ok")
            rc = ReconnectingNativeClient(lambda r=r: connect(r))
            self.addCleanup(rc.close)
            with self.assertRaises(UnavailableError):
                rc.write("POST", "Shelf/x", {})
            time.sleep(0.05)
            self.assertEqual(r.requests, 1, "the refused write was sent again")
        # A refusal marked retryable is sent again, on a new connection.
        r = self.serve(lambda n: "refuse503retry" if n == 0 else "ok")
        rc = ReconnectingNativeClient(lambda: connect(r))
        self.addCleanup(rc.close)
        self.assertEqual(rc.write("POST", "Shelf/x", {})[0], 200)
        self.assertEqual((r.connections, r.requests), (2, 2))

    def test_a_retryable_refusal_is_sent_again_whether_or_not_the_client_has_seen_the_connection_end(self):
        # The flake of the test above (1 run in 8): the refusal and the end of the connection arrive
        # together, and the client decided on whether its reader had seen the end yet. Here the
        # connection never ends, so the old code raised every time.
        r = self.serve(lambda n: "refuse503retry_open" if n == 0 else "ok")
        rc = ReconnectingNativeClient(lambda: connect(r))
        self.addCleanup(rc.close)
        self.assertEqual(rc.write("POST", "Shelf/x", {})[0], 200)
        self.assertEqual((r.connections, r.requests), (2, 2))

    def test_nodes_are_tried_in_order_and_no_node_is_a_failure_of_the_clients_kind(self):
        up = self.serve("ok")
        dead = int(dead_url().rsplit(":", 1)[1])
        c = ReconnectingNativeClient.tcp([f"127.0.0.1:{dead}", f"127.0.0.1:{up.port}"], "token", "k")
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        self.assertEqual(up.connections, 1)
        none = ReconnectingNativeClient.tcp([f"127.0.0.1:{dead}"], "token", "k")
        with self.assertRaises(UnavailableError):
            none.write("POST", "Shelf/x", {})

    def test_a_node_that_never_answers_the_handshake_is_given_up_at_the_connect_timeout(self):
        # Issues 159 and 106: socket.create_connection had no timeout and the handshake read none, so a
        # node that accepts and says nothing held the client for ever and the second node was never tried.
        mute = socket.socket()
        mute.bind(("127.0.0.1", 0))
        mute.listen(8)
        self.addCleanup(mute.close)
        held: list[socket.socket] = []

        def accept():
            while True:
                try:
                    held.append(mute.accept()[0])
                except OSError:
                    return

        threading.Thread(target=accept, daemon=True).start()
        mute_port = mute.getsockname()[1]
        t0 = time.monotonic()
        with self.assertRaises(ConnectionError):
            NativeClient.connect_tcp("127.0.0.1", mute_port, "token", "k", timeout=0.4)
        # The same failure is an OliviaDbError (not done: sending again is safe), for a TLS handshake too.
        for connect_failing in (
            lambda: NativeClient.connect_tcp("127.0.0.1", mute_port, "token", "k", timeout=0.4),
            lambda: NativeClient.connect_tls(
                "127.0.0.1", mute_port, "token", "k", context=ssl.create_default_context(), timeout=0.4
            ),
        ):
            with self.assertRaises(OliviaDbError) as cm:
                connect_failing()
            self.assertIsInstance(cm.exception, ConnectionError)
            self.assertIsInstance(cm.exception, UnavailableError)
            self.assertEqual(cm.exception.status, 503)
        self.assertLess(time.monotonic() - t0, 5.0)
        live = self.serve("ok")
        t0 = time.monotonic()
        c = ReconnectingNativeClient.tcp(
            [f"127.0.0.1:{mute_port}", f"127.0.0.1:{live.port}"], "token", "k", timeout=0.4
        )
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        self.assertLess(time.monotonic() - t0, 5.0)
        # The connection made keeps no handshake limit: it outlives the timeout idle.
        time.sleep(0.6)
        self.assertEqual(c.write("POST", "Shelf/y", {})[0], 200)
        self.assertEqual(live.connections, 1)

    def test_a_slow_reconnect_does_not_hold_the_lock_other_callers_need(self):
        # OliviaDB/oliviadb#106, part 2: the connector runs without the client's lock.
        srv = self.serve("ok")
        calls = []

        def connector():
            calls.append(1)
            if len(calls) > 1:
                time.sleep(1.5)
            return connect(srv)

        c = ReconnectingNativeClient(connector)
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        srv.drop_connections()
        time.sleep(0.3)
        t = threading.Thread(target=lambda: c.write("POST", "Shelf/y", {}), daemon=True)
        t.start()
        time.sleep(0.3)  # the reconnect is under way
        t0 = time.monotonic()
        c.observe(None, None)  # needs the client's lock
        self.assertLess(time.monotonic() - t0, 0.5)
        t.join(5)
        self.assertEqual(len(calls), 2)

    def test_failed_reconnects_back_off(self):
        srv = self.serve("ok")
        calls = []

        def connector():
            calls.append(1)
            if len(calls) > 1:
                raise ConnectionRefusedError("down")
            return connect(srv)

        c = ReconnectingNativeClient(connector)
        self.addCleanup(c.close)
        self.assertEqual(c.write("POST", "Shelf/x", {})[0], 200)
        srv.drop_connections()
        time.sleep(0.3)
        t0 = time.monotonic()
        for _ in range(3):
            with self.assertRaises(UnavailableError):
                c.write("POST", "Shelf/y", {})
        # no wait before the first failed connect, then 50 ms, then 100 ms
        self.assertGreaterEqual(time.monotonic() - t0, 0.145)

    def test_a_reconnecting_tls_client_gives_a_mute_node_up_at_the_connect_timeout(self):
        mute = socket.socket()
        mute.bind(("127.0.0.1", 0))
        mute.listen(8)
        self.addCleanup(mute.close)
        held = []
        threading.Thread(target=lambda: [held.append(mute.accept()[0]) for _ in range(4)], daemon=True).start()
        c = ReconnectingNativeClient.tls(
            [f"127.0.0.1:{mute.getsockname()[1]}"],
            "token",
            "k",
            context=ssl.create_default_context(),
            timeout=0.3,
            retry_for=0,  # one attempt: what one connect may take is measured
            retries=0,
        )
        t0 = time.monotonic()
        with self.assertRaises(UnavailableError):
            c.write("POST", "Shelf/x", {})
        self.assertLess(time.monotonic() - t0, 5.0)


if __name__ == "__main__":
    unittest.main()
